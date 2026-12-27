"""Phase 12 preparation for a public deployment."""

from __future__ import annotations

import base64
import os
import stat
import subprocess
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parent.parent


def test_public_compose_services_and_persistence() -> None:
    text = (ROOT / "docker-compose.yml").read_text()
    services = text[text.index(chr(10) + "services:" + chr(10)) : text.index(chr(10) + "volumes:" + chr(10))]
    blocks = {}
    current = None
    for line in services.splitlines():
        if line.startswith("  ") and not line.startswith("   ") and line.endswith(":"):
            current = line.strip()[:-1]
            blocks[current] = ""
        elif current:
            blocks[current] += line + chr(10)

    for name in ("eval-runner", "agent"):
        block = blocks[name]
        assert "restart: unless-stopped" in block
        assert "GATEWAY_URL: http://gateway:8080" in block
        assert "DATABASE_URL:" in block and "REDIS_URL:" in block
        assert "_API_KEY" not in block
    for name, block in blocks.items():
        assert "logging: *default-logging" in block, name
        if name != "caddy":
            assert "    ports:" not in block, name
    assert '"--appendonly", "yes"' in blocks["redis"]
    assert "redisdata:/data" in blocks["redis"]
    assert "postgresql://tomato:tomato@" not in text
    assert "TOMATO_ADMIN_TOKEN:" in blocks["control"]
    assert "TOMATO_JUDGE_TOKEN:" in blocks["gateway"]


def test_init_vm_env_creates_private_secrets_without_overwriting(tmp_path: Path) -> None:
    output = tmp_path / ".env"
    command = [
        os.sys.executable,
        str(ROOT / "scripts" / "init_vm_env.py"),
        "--public-ip",
        "8.8.8.8",
        "--output",
        str(output),
    ]
    result = subprocess.run(command, capture_output=True, text=True, check=True)
    content = output.read_text()
    values = dict(
        line.split("=", 1)
        for line in content.splitlines()
        if line and not line.startswith("#") and "=" in line
    )
    secrets = [values[name] for name in ("POSTGRES_PASSWORD", "TOMATO_ADMIN_TOKEN", "TOMATO_JUDGE_TOKEN")]
    assert len(set(secrets)) == 3
    assert all(len(value) == 64 for value in secrets)
    assert all(value not in result.stdout for value in secrets)
    assert stat.S_IMODE(output.stat().st_mode) == 0o600
    again = subprocess.run(command, capture_output=True, text=True)
    assert again.returncode != 0
    assert output.read_text() == content


@pytest.fixture()
def control(monkeypatch: pytest.MonkeyPatch) -> TestClient:
    from control.app import app

    monkeypatch.setenv("TOMATO_ADMIN_TOKEN", "admin-secret")
    monkeypatch.setenv("TOMATO_JUDGE_TOKEN", "judge-secret")
    monkeypatch.setenv("TOMATO_EVAL_HOOKS", "1")
    return TestClient(app)


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/admin"),
        ("POST", "/admin/teams"),
        ("GET", "/dashboard"),
        ("POST", "/api/prompts"),
        ("GET", "/api/prompts/example"),
        ("POST", "/api/eval/datasets"),
        ("POST", "/api/eval/runs"),
        ("GET", "/api/eval/runs/example"),
    ],
)
def test_control_requires_credentials(control: TestClient, method: str, path: str) -> None:
    response = control.request(method, path)
    assert response.status_code == 401
    assert control.request(method, path, headers={"X-Tomato-Admin-Token": "wrong"}).status_code == 401


def test_control_accepts_admin_and_limits_judge_access(control: TestClient) -> None:
    basic = base64.b64encode(b"admin:admin-secret").decode()
    assert control.get("/api/eval/runs/not-a-uuid", headers={"Authorization": f"Basic {basic}"}).status_code == 400
    assert control.get("/api/eval/runs/not-a-uuid", headers={"X-Tomato-Admin-Token": "admin-secret"}).status_code == 400
    assert control.get("/api/eval/runs/not-a-uuid", headers={"X-Tomato-Judge-Token": "judge-secret"}).status_code == 400
    assert control.get("/admin", headers={"X-Tomato-Judge-Token": "judge-secret"}).status_code == 401
    assert control.get("/healthz").status_code == 200
    assert control.get("/api/eval/providers").status_code == 200
    cross = control.post(
        "/api/prompts",
        json={},
        headers={"Authorization": f"Basic {basic}", "Origin": "https://attacker.example"},
    )
    assert cross.status_code == 403


def test_public_vm_fails_closed_without_admin_token(
    control: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("TOMATO_ADMIN_TOKEN")
    monkeypatch.setenv("VM_PUBLIC_IP", "8.8.8.8")
    assert control.get("/dashboard").status_code == 503


def test_team_creation_is_rate_limited(control: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    if not os.environ.get("REDIS_URL"):
        pytest.skip("REDIS_URL is required")
    import time
    from redis import Redis

    from control import hooks

    redis = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
    now = int(time.time())
    keys = [f"control:create-team:minute:{now // 60}", f"control:create-team:day:{now // 86400}"]
    redis.delete(*keys)

    async def no_snapshot(*args: object) -> None:
        return None

    monkeypatch.setattr(hooks, "_insert_team", lambda body: ("tomato_test", {}))
    monkeypatch.setattr(hooks, "write_snapshot", no_snapshot)
    monkeypatch.setenv("TOMATO_TEAM_CREATE_PER_MINUTE", "2")
    monkeypatch.setenv("TOMATO_TEAM_CREATE_PER_DAY", "10")
    try:
        assert control.post("/api/eval/team", json={}).status_code == 200
        assert control.post("/api/eval/team", json={}).status_code == 200
        limited = control.post(
            "/api/eval/team", json={}, headers={"X-Forwarded-For": "203.0.113.9"}
        )
        assert limited.status_code == 429
        assert int(limited.headers["Retry-After"]) > 0
        assert control.post(
            "/api/eval/team", json={}, headers={"X-Tomato-Admin-Token": "admin-secret"}
        ).status_code == 200
    finally:
        redis.delete(*keys)
        redis.close()


def test_gateway_judge_mode_is_authenticated_and_labeled(monkeypatch: pytest.MonkeyPatch) -> None:
    from fastapi import FastAPI

    from gateway.judge import JudgeMode
    from shared.providers import load_providers

    monkeypatch.setenv("TOMATO_JUDGE_TOKEN", "judge-secret")
    monkeypatch.setenv("TOMATO_JUDGE_MOCK_URL", "http://judge-mock:8092/v1")
    for name in ("XAI", "GROQ", "SARVAM", "OPENAI"):
        monkeypatch.setenv(f"{name}_API_KEY", "live-groq" if name == "GROQ" else "")

    app = FastAPI()

    @app.get("/")
    async def providers() -> dict[str, object]:
        return {"providers": [[p.name, p.api_key, p.base_url] for p in load_providers()]}

    app.add_middleware(JudgeMode)
    client = TestClient(app)
    normal = client.get("/")
    assert "X-Tomato-Provider-Mode" not in normal.headers
    assert [p[1] for p in normal.json()["providers"]] == ["", "live-groq", "", ""]

    mocked = client.get("/", headers={"X-Tomato-Judge-Token": "judge-secret"})
    assert mocked.headers["X-Tomato-Provider-Mode"] == "mock"
    assert all(p[1:] == ["judge-mock", "http://judge-mock:8092/v1"] for p in mocked.json()["providers"])
    assert client.get("/", headers={"X-Tomato-Judge-Token": "wrong"}).status_code == 401
    assert load_providers()[1].api_key == "live-groq"


def test_backup_script_encrypts_and_retains_backups(tmp_path: Path) -> None:
    binary = tmp_path / "bin"
    binary.mkdir()
    docker = binary / "docker"
    docker.write_text(
        """#!/bin/sh
case "$*" in
  *"postgres sh"*) printf 'postgres-data' ;;
  *"redis redis-cli"*) exit 0 ;;
  *"redis cat"*) printf 'redis-data' ;;
  *"redis rm"*) exit 0 ;;
  *) exit 1 ;;
esac
"""
    )
    docker.chmod(0o755)
    key = tmp_path / "key"
    key.write_text("test-backup-key" + chr(10))
    dest = tmp_path / "backups"
    env = os.environ.copy()
    env.update(
        {
            "PATH": str(binary) + os.pathsep + env["PATH"],
            "TOMATO_BACKUP_DIR": str(dest),
            "TOMATO_BACKUP_KEEP": "2",
            "TOMATO_BACKUP_KEY_FILE": str(key),
            "TOMATO_BACKUP_BUCKET": "",
        }
    )
    for _ in range(3):
        subprocess.run(
            ["bash", str(ROOT / "deploy" / "backup.sh")],
            env=env,
            check=True,
            capture_output=True,
            text=True,
        )
    files = list(dest.glob("tomato-*.tar.enc"))
    assert len(files) == 2
    assert all(stat.S_IMODE(f.stat().st_mode) == 0o600 for f in files)
    restored = subprocess.run(
        [
            "openssl", "enc", "-d", "-aes-256-cbc", "-pbkdf2", "-iter", "200000",
            "-in", str(files[0]), "-pass", f"file:{key}",
        ],
        check=True,
        capture_output=True,
    ).stdout
    import io
    import tarfile

    with tarfile.open(fileobj=io.BytesIO(restored)) as archive:
        assert archive.extractfile("postgres.dump").read() == b"postgres-data"
        assert archive.extractfile("redis.rdb").read() == b"redis-data"


def test_failed_backup_preserves_existing_backups(tmp_path: Path) -> None:
    binary = tmp_path / "bin"
    binary.mkdir()
    docker = binary / "docker"
    docker.write_text(chr(10).join(["#!/bin/sh", "exit 1", ""]))
    docker.chmod(0o755)
    dest = tmp_path / "backups"
    dest.mkdir()
    existing = dest / "tomato-existing.tar"
    existing.write_bytes(b"existing")
    env = os.environ.copy()
    env.update(
        {
            "PATH": str(binary) + os.pathsep + env["PATH"],
            "TOMATO_BACKUP_DIR": str(dest),
            "TOMATO_BACKUP_KEY_FILE": "",
            "TOMATO_BACKUP_BUCKET": "",
        }
    )
    result = subprocess.run(["bash", str(ROOT / "deploy" / "backup.sh")], env=env, capture_output=True)
    assert result.returncode != 0
    assert existing.read_bytes() == b"existing"
    assert not list(dest.glob(".partial-*"))


def test_redis_append_only_data_survives_restart(tmp_path: Path) -> None:
    import shutil
    import socket
    import time

    from redis import Redis

    server = shutil.which("redis-server") or "/tmp/redis-7.4.6/src/redis-server"
    if not Path(server).exists():
        pytest.skip("redis-server is required")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]

    def start() -> subprocess.Popen:
        process = subprocess.Popen(
            [server, "--bind", "127.0.0.1", "--port", str(port),
             "--appendonly", "yes", "--dir", str(tmp_path)],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        client = Redis(host="127.0.0.1", port=port, socket_timeout=1)
        try:
            for _ in range(100):
                try:
                    if client.ping():
                        return process
                except Exception:
                    time.sleep(0.05)
            process.kill()
            process.wait()
            raise RuntimeError("test Redis did not start")
        finally:
            client.close()

    process = start()
    client = Redis(host="127.0.0.1", port=port, decode_responses=True)
    try:
        client.set("budget:test", "42")
        client.xadd("traces:test", {"event": "pending"})
        process.terminate()
        process.wait(timeout=10)
        process = start()
        assert client.get("budget:test") == "42"
        assert client.xrange("traces:test")[0][1] == {"event": "pending"}
    finally:
        client.close()
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=10)
