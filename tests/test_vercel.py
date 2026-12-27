"""Phase 11: the Vercel front door rewrites public paths to the VM."""

from __future__ import annotations

import json
import os
import re
import shutil
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

import httpx
import pytest

from scripts.vercel_config import build_config

ROOT = Path(__file__).resolve().parent.parent
VM = "https://192.0.2.10"

GATEWAY_PATHS = ["/healthz", "/v1/chat/completions"]
CONTROL_PATHS = [
    "/api/eval/team",
    "/api/eval/providers",
    "/api/prompts",
    "/api/prompts/example/promote",
    "/admin",
    "/admin/teams/123",
    "/dashboard",
    "/dashboard/details",
]
UNMAPPED = ["/", "/readyz", "/metrics", "/admin-other", "/v10/chat", "/api/private"]


def resolve(config: dict, path: str) -> str | None:
    """Resolve a path against the generated rewrite rules.

    Used by: the tests in this file.
    Changing this: changes the local simulation of Vercel rewrites.
    Test: uv run pytest tests/test_vercel.py.
    """
    for rule in config["rewrites"]:
        source = rule["source"]
        if source.endswith("/:path*"):
            prefix = source[: -len(":path*")]
            if path.startswith(prefix):
                return rule["destination"][: -len(":path*")] + path[len(prefix) :]
        elif path == source:
            return rule["destination"]
    return None


@pytest.mark.parametrize("path", GATEWAY_PATHS + CONTROL_PATHS)
def test_rewrites_preserve_public_paths(path: str) -> None:
    """Assert every public path is rewritten to the same path on the VM.

    Used by: pytest.
    Changing this: lets a public route disappear or change its upstream path.
    Test: uv run pytest tests/test_vercel.py.
    """
    assert resolve(build_config(VM), path) == VM + path


def test_unlisted_paths_are_not_rewritten() -> None:
    """Assert the front door exposes only the configured routes and no functions.

    Used by: pytest.
    Changing this: exposes additional VM paths through Vercel.
    Test: uv run pytest tests/test_vercel.py.
    """
    config = build_config(VM)
    for path in UNMAPPED:
        assert resolve(config, path) is None
    assert "functions" not in config
    assert "redirects" not in config
    assert config["framework"] is None
    text = json.dumps(config)
    assert "API_KEY" not in text
    assert "DATABASE_URL" not in text
    assert "REDIS_URL" not in text
    headers = config["headers"][0]["headers"]
    assert {"key": "x-vercel-enable-rewrite-caching", "value": "0"} in headers


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("https://192.0.2.10/", "https://192.0.2.10"),
        ("https://vm.example.test:443", "https://vm.example.test"),
        ("https://[2001:db8::1]", "https://[2001:db8::1]"),
    ],
)
def test_origin_is_normalized(value: str, expected: str) -> None:
    """Assert supported origins are normalized.

    Used by: pytest.
    Changing this: produces malformed rewrite destinations.
    Test: uv run pytest tests/test_vercel.py.
    """
    assert build_config(value)["rewrites"][0]["destination"] == expected + "/healthz"


@pytest.mark.parametrize(
    "value",
    [
        "",
        "192.0.2.10",
        "ftp://192.0.2.10",
        "http://user:password@192.0.2.10",
        "http://192.0.2.10/path",
        "http://192.0.2.10?x=1",
        "http://192.0.2.10#fragment",
        "http://192.0.2.10:8080",
        "http://localhost",
        "http://127.0.0.1",
        "http://0.0.0.0",
        "https://example.vercel.app",
        "http://<VM-public-IP>",
        "http://192.0.2.10:bad",
        "http://192.0.2.10",
        "http://vm.example.test",
        "http://[2001:db8::1]",
        "HTTP://192.0.2.10",
        "https://192.0.2.10:80",
    ],
)
def test_invalid_origin_does_not_overwrite_config(tmp_path: Path, value: str) -> None:
    """Assert an invalid origin fails without replacing an existing configuration.

    Used by: pytest.
    Changing this: lets a bad or missing VM address replace a working front door.
    Test: uv run pytest tests/test_vercel.py.
    """
    output = tmp_path / "vercel.json"
    output.write_text("original", encoding="utf-8")
    env = os.environ.copy()
    env["VM_ORIGIN"] = value
    result = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "vercel_config.py"), "--output", str(output)],
        env=env,
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode != 0
    assert output.read_text(encoding="utf-8") == "original"


def test_cli_writes_config_from_environment(tmp_path: Path) -> None:
    """Assert the command reads VM_ORIGIN and writes the rewrite configuration.

    Used by: pytest.
    Changing this: breaks the documented generation command.
    Test: uv run pytest tests/test_vercel.py.
    """
    output = tmp_path / "vercel.json"
    env = os.environ.copy()
    env["VM_ORIGIN"] = VM
    subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "vercel_config.py"), "--output", str(output)],
        env=env,
        capture_output=True,
        text=True,
        timeout=10,
        check=True,
    )
    assert json.loads(output.read_text(encoding="utf-8")) == build_config(VM)


def test_vercel_directory_contains_only_the_front_door() -> None:
    """Assert the Vercel root has no backend services and ignores local secrets.

    Used by: pytest.
    Changing this: uploads secrets or backend code to Vercel.
    Test: uv run pytest tests/test_vercel.py.
    """
    front = ROOT / "deploy" / "vercel"
    config = json.loads((front / "vercel.json").read_text(encoding="utf-8"))
    assert config["framework"] is None
    assert config["outputDirectory"] == "public"
    assert (front / "public" / "index.html").is_file()
    assert not (front / "api").exists()
    assert not list(front.glob("*.py"))
    ignored = (front / ".vercelignore").read_text(encoding="utf-8").splitlines()
    assert ".env" in ignored and ".env.*" in ignored
    if not config.get("rewrites"):
        assert "process.exit(1)" in config["buildCommand"]


def _port() -> int:
    """Return an unused local TCP port.

    Used by: caddy_origin.
    Changing this: changes how the local Caddy test chooses a port.
    Test: uv run pytest tests/test_vercel.py.
    """
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _backend(name: str) -> ThreadingHTTPServer:
    """Start a local backend that echoes the request it received.

    Used by: caddy_origin.
    Changing this: changes what the routing test observes.
    Test: uv run pytest tests/test_vercel.py.
    """

    class Handler(BaseHTTPRequestHandler):
        """Echo one request as JSON, or return an SSE stream."""

        def handle_request(self) -> None:
            """Return the received method, path, authorization header, and body."""
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length).decode("utf-8")
            if self.path == "/v1/stream":
                data = b'data: {"ok":true}\n\ndata: [DONE]\n\n'
                media = "text/event-stream"
            else:
                data = json.dumps(
                    {
                        "service": name,
                        "method": self.command,
                        "path": self.path,
                        "authorization": self.headers.get("Authorization"),
                        "chaos": self.headers.get("X-Tomato-Chaos"),
                        "body": body,
                    }
                ).encode()
                media = "application/json"
            self.send_response(200)
            self.send_header("Content-Type", media)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = handle_request
        do_POST = handle_request

        def log_message(self, format: str, *args: object) -> None:
            """Suppress local test server logs."""
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


@pytest.fixture()
def caddy_origin(tmp_path: Path) -> Iterator[str]:
    """Run the repository Caddyfile on local ports with two echo backends.

    Used by: test_local_front_door_through_caddy.
    Changing this: tests a different proxy configuration.
    Test: uv run pytest tests/test_vercel.py.
    """
    binary = os.environ.get("CADDY_BIN") or shutil.which("caddy")
    if binary is None and Path("/tmp/caddy-bin/caddy").is_file():
        binary = "/tmp/caddy-bin/caddy"
    if binary is None:
        pytest.skip("caddy is not installed")
    gateway = _backend("gateway")
    control = _backend("control")
    proc = None
    try:
        port = _port()
        source = (ROOT / "deploy" / "Caddyfile").read_text(encoding="utf-8")
        # Keep the repository's routing snippet and serve it on a loopback HTTP port.
        snippet = re.search(r"\(tomato\) \{.*?\n\}\n", source, re.DOTALL)
        assert snippet is not None
        config = tmp_path / "Caddyfile"
        config.write_text(
            "{\n admin off\n auto_https off\n}\n"
            + snippet.group(0)
            + f"\nhttp://127.0.0.1:{port} {{\n import tomato\n}}\n",
            encoding="utf-8",
        )
        env = os.environ.copy()
        env.update(
            {
                "GATEWAY_HOST": "127.0.0.1",
                "GATEWAY_PORT": str(gateway.server_address[1]),
                "CONTROL_HOST": "127.0.0.1",
                "CONTROL_PORT": str(control.server_address[1]),
                "XDG_DATA_HOME": str(tmp_path / "data"),
                "XDG_CONFIG_HOME": str(tmp_path / "config"),
            }
        )
        proc = subprocess.Popen(
            [binary, "run", "--config", str(config), "--adapter", "caddyfile"],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                pytest.fail("local Caddy exited before listening")
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            pytest.fail("local Caddy did not start")
        yield f"http://127.0.0.1:{port}"
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        for server in (gateway, control):
            server.shutdown()
            server.server_close()


def test_local_front_door_through_caddy(caddy_origin: str) -> None:
    """Assert generated rewrites reach the correct service through the repository Caddyfile.

    Used by: pytest. This simulates the rewrite locally; it does not call Vercel.
    Changing this: stops checking the combined Vercel and Caddy routing.
    Test: uv run pytest tests/test_vercel.py.
    """
    config = build_config(VM)

    def target(path: str) -> str:
        """Map the generated destination onto the local Caddy server."""
        destination = resolve(config, path)
        assert destination is not None
        return caddy_origin + urlsplit(destination).path

    with httpx.Client(trust_env=False, timeout=10) as client:
        for path in GATEWAY_PATHS + CONTROL_PATHS:
            response = client.post(
                target(path) + "?check=1",
                content=b'{"message":"hello"}',
                headers={
                    "Authorization": "Bearer test-team-key",
                    "X-Tomato-Chaos": "fail-provider=xai",
                    "Content-Type": "application/json",
                },
            )
            assert response.status_code == 200
            assert response.json() == {
                "service": "gateway" if path in GATEWAY_PATHS else "control",
                "method": "POST",
                "path": path + "?check=1",
                "authorization": "Bearer test-team-key",
                "chaos": "fail-provider=xai",
                "body": '{"message":"hello"}',
            }
        health = client.get(target("/healthz"))
        assert health.status_code == 200
        assert health.json()["service"] == "gateway"
        stream = client.post(target("/v1/stream"))
        assert stream.headers["content-type"].startswith("text/event-stream")
        assert "data: [DONE]" in stream.text
        assert client.get(caddy_origin + "/readyz").status_code == 404
