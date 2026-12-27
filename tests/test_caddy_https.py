"""VM ingress uses publicly trusted HTTPS; local development keeps its HTTP ingress."""

from __future__ import annotations

import http.client
import json
import os
import re
import shutil
import socket
import ssl
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent


def caddy_binary() -> str:
    """Find Caddy for configuration and local runtime tests."""
    binary = os.environ.get("CADDY_BIN") or shutil.which("caddy")
    if binary is None and Path("/tmp/caddy-bin/caddy").is_file():
        binary = "/tmp/caddy-bin/caddy"
    if binary is None:
        pytest.skip("caddy is not installed")
    return binary


def free_port() -> int:
    """Return an unused local TCP port."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def environment(tmp_path: Path, ip: str = "8.8.8.8") -> dict[str, str]:
    """Build an isolated environment for Caddy."""
    env = os.environ.copy()
    env.update(
        {
            "VM_PUBLIC_IP": ip,
            "VM_TLS_HOST": f"[{ip}]" if ":" in ip else ip,
            "HTTP_PORT": "80",
            "HTTPS_PORT": "443",
            "XDG_DATA_HOME": str(tmp_path / "data"),
            "XDG_CONFIG_HOME": str(tmp_path / "config"),
        }
    )
    return env


def adapt(name: str, env: dict[str, str]) -> dict:
    """Adapt one repository Caddyfile without starting a server."""
    result = subprocess.run(
        [
            caddy_binary(),
            "adapt",
            "--config",
            str(ROOT / "deploy" / name),
            "--adapter",
            "caddyfile",
        ],
        env=env,
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    return json.loads(result.stdout)


@pytest.mark.parametrize("ip", ["8.8.8.8", "2606:4700:4700::1111"])
def test_vm_uses_public_ip_certificate_and_acme(tmp_path: Path, ip: str) -> None:
    """Assert the VM requests a Let's Encrypt short-lived certificate for its IP."""
    config = adapt("Caddyfile.vm", environment(tmp_path, ip))
    policies = config["apps"]["tls"]["automation"]["policies"]
    assert len(policies) == 1
    assert policies[0]["subjects"] == [ip]
    issuer = policies[0]["issuers"][0]
    assert issuer["module"] == "acme"
    assert issuer["ca"] == "https://acme-v02.api.letsencrypt.org/directory"
    assert issuer["profile"] == "shortlived"
    challenges = issuer.get("challenges", {})
    assert not challenges.get("http", {}).get("disabled", False)
    assert not challenges.get("tls-alpn", {}).get("disabled", False)
    servers = config["apps"]["http"]["servers"]
    assert {listen for server in servers.values() for listen in server["listen"]} == {":80", ":443"}
    https = next(server for server in servers.values() if ":443" in server["listen"])
    assert any(policy.get("default_sni") == ip for policy in https["tls_connection_policies"])
    http_server = next(server for server in servers.values() if ":80" in server["listen"])
    assert "reverse_proxy" not in json.dumps(http_server)
    assert "reverse_proxy" in json.dumps(https)


def test_local_and_vm_routes_match(tmp_path: Path) -> None:
    """Assert local development retains HTTP and both modes expose the same routes."""
    local_text = (ROOT / "deploy" / "Caddyfile").read_text()
    vm_text = (ROOT / "deploy" / "Caddyfile.vm").read_text()
    pattern = r"\(tomato\) \{.*?\n\}\n"
    local_routes = re.search(pattern, local_text, re.S)
    vm_routes = re.search(pattern, vm_text, re.S)
    assert local_routes is not None and vm_routes is not None
    assert local_routes.group(0) == vm_routes.group(0)
    local = adapt("Caddyfile", environment(tmp_path))
    servers = local["apps"]["http"]["servers"].values()
    http_server = next(server for server in servers if ":80" in server["listen"])
    assert "reverse_proxy" in json.dumps(http_server)
    policies = local["apps"]["tls"]["automation"]["policies"]
    assert policies[0]["subjects"] == ["localhost"]
    assert policies[0]["issuers"][0]["module"] == "internal"


def test_compose_selects_vm_https_and_persists_certificates() -> None:
    """Assert Compose passes the VM address to Caddy and keeps its certificates."""
    compose = (ROOT / "docker-compose.yml").read_text()
    caddy = compose[compose.index("\n  caddy:\n") : compose.index("\nvolumes:\n")]
    assert compose.count("\n    ports:\n") == 1
    assert '"${HTTP_PORT:-80}:80"' in caddy and '"${HTTPS_PORT:-443}:443"' in caddy
    version = re.search(r"image: caddy:(\d+)\.(\d+)\.(\d+)(?:-alpine)?", caddy)
    assert version is not None
    assert tuple(map(int, version.groups())) >= (2, 11, 3)
    assert 'command: ["/bin/sh", "/etc/caddy/caddy-start.sh"]' in caddy
    assert "VM_PUBLIC_IP: ${VM_PUBLIC_IP:-}" in caddy
    assert "PUBLIC_ORIGIN: ${PUBLIC_ORIGIN:-http://localhost}" in caddy
    for volume in (
        "./deploy/Caddyfile:/etc/caddy/Caddyfile:ro",
        "./deploy/Caddyfile.vm:/etc/caddy/Caddyfile.vm:ro",
        "./deploy/caddy-start.sh:/etc/caddy/caddy-start.sh:ro",
        "caddy-data:/data",
    ):
        assert volume in caddy
    assert "VM_PUBLIC_IP=" in (ROOT / ".env.example").read_text().splitlines()


@pytest.mark.parametrize(
    ("ip", "origin", "expected", "host"),
    [
        ("", "http://localhost", "/etc/caddy/Caddyfile", ""),
        ("8.8.8.8", "https://example.vercel.app", "/etc/caddy/Caddyfile.vm", "8.8.8.8"),
        (
            "2606:4700:4700::1111",
            "https://example.vercel.app",
            "/etc/caddy/Caddyfile.vm",
            "[2606:4700:4700::1111]",
        ),
        ("", "https://example.vercel.app", None, ""),
        ("https://8.8.8.8", "http://localhost", None, ""),
        ("example.com", "http://localhost", None, ""),
        ("[2606:4700:4700::1111]", "http://localhost", None, ""),
    ],
)
def test_startup_selects_configuration(
    tmp_path: Path, ip: str, origin: str, expected: str | None, host: str
) -> None:
    """Assert startup chooses local or VM mode and refuses unsafe public fallback."""
    fake = tmp_path / "caddy"
    fake.write_text('#!/bin/sh\nprintf "%s\\n" "$@" "${VM_TLS_HOST:-}"\n')
    fake.chmod(0o755)
    env = os.environ.copy()
    env.update(
        {
            "PATH": str(tmp_path) + os.pathsep + env.get("PATH", ""),
            "VM_PUBLIC_IP": ip,
            "PUBLIC_ORIGIN": origin,
            "VM_TLS_HOST": "",
            "TOMATO_ADMIN_TOKEN": "test-admin-token",
        }
    )
    result = subprocess.run(
        ["/bin/sh", str(ROOT / "deploy" / "caddy-start.sh")],
        env=env,
        capture_output=True,
        text=True,
        timeout=10,
    )
    if expected is None:
        assert result.returncode != 0
        assert "VM_PUBLIC_IP" in result.stderr
        assert result.stdout == ""
    else:
        assert result.returncode == 0, result.stderr
        lines = result.stdout.splitlines()
        assert lines[lines.index("--config") + 1] == expected
        assert lines[-1] == host


@pytest.mark.parametrize("mode", ["vm", "local"])
def test_runtime_https_and_http(tmp_path: Path, mode: str) -> None:
    """Run both ingress modes locally, substituting a test certificate for public ACME."""
    binary = caddy_binary()

    class Backend(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            body = json.dumps({"path": self.path, "method": "GET"}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:
            data = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            body = json.dumps(
                {
                    "path": self.path,
                    "method": "POST",
                    "body": data.decode(),
                    "authorization": self.headers.get("Authorization"),
                }
            ).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:
            return

    backend = ThreadingHTTPServer(("127.0.0.1", 0), Backend)
    threading.Thread(target=backend.serve_forever, daemon=True).start()
    proc = None
    try:
        http_port = free_port()
        https_port = free_port()
        while https_port == http_port:
            https_port = free_port()
        env = environment(tmp_path, "127.0.0.1")
        env.update(
            {
                "HTTP_PORT": str(http_port),
                "HTTPS_PORT": str(https_port),
                "GATEWAY_HOST": "127.0.0.1",
                "GATEWAY_PORT": str(backend.server_address[1]),
                "CONTROL_HOST": "127.0.0.1",
                "CONTROL_PORT": str(backend.server_address[1]),
            }
        )
        config = adapt("Caddyfile.vm" if mode == "vm" else "Caddyfile", env)
        for policy in config["apps"]["tls"]["automation"]["policies"]:
            policy["issuers"] = [{"module": "internal"}]
        config["apps"]["pki"] = {"certificate_authorities": {"local": {"install_trust": False}}}
        for server in config["apps"]["http"]["servers"].values():
            server["listen"] = ["127.0.0.1" + listen for listen in server["listen"]]
        path = tmp_path / "caddy.json"
        path.write_text(json.dumps(config))
        with (tmp_path / "caddy.log").open("w+") as log:
            proc = subprocess.Popen(
                [binary, "run", "--config", str(path)], env=env, stdout=log, stderr=log
            )
            root_cert = tmp_path / "data" / "caddy" / "pki" / "authorities" / "local" / "root.crt"

            def secure(method: str, route: str, body: bytes | None = None) -> tuple[int, bytes]:
                context = ssl.create_default_context(cafile=str(root_cert))
                with socket.create_connection(("127.0.0.1", https_port), timeout=3) as raw:
                    # IP connections omit SNI, as they do when Vercel connects to the VM.
                    server_name = "127.0.0.1" if mode == "vm" else "localhost"
                    with context.wrap_socket(raw, server_hostname=server_name) as tls:
                        payload = body or b""
                        request = (
                            f"{method} {route} HTTP/1.1\r\nHost: {server_name}\r\n"
                            f"Authorization: Bearer test-key\r\nContent-Length: {len(payload)}\r\n"
                            "Connection: close\r\n\r\n"
                        ).encode() + payload
                        tls.sendall(request)
                        response = http.client.HTTPResponse(tls)
                        response.begin()
                        return response.status, response.read()

            deadline = time.monotonic() + 15
            while True:
                if proc.poll() is not None:
                    log.seek(0)
                    pytest.fail("Caddy exited: " + log.read())
                try:
                    status, data = secure("GET", "/healthz")
                    break
                except (OSError, http.client.HTTPException):
                    if time.monotonic() > deadline:
                        log.seek(0)
                        pytest.fail("Caddy did not serve HTTPS: " + log.read())
                    time.sleep(0.1)

            assert status == 200
            assert json.loads(data)["path"] == "/healthz"
            for route in ("/v1/chat/completions", "/api/eval/team"):
                status, data = secure("POST", route + "?x=1", b'{"hello":"world"}')
                assert status == 200
                assert json.loads(data) == {
                    "path": route + "?x=1",
                    "method": "POST",
                    "body": '{"hello":"world"}',
                    "authorization": "Bearer test-key",
                }

            for method, route in (("GET", "/healthz?x=1"), ("POST", "/v1/chat/completions")):
                connection = http.client.HTTPConnection("127.0.0.1", http_port, timeout=3)
                try:
                    connection.request(
                        method,
                        route,
                        body=b"{}" if method == "POST" else None,
                        headers={"Host": "untrusted.example"},
                    )
                    response = connection.getresponse()
                    response.read()
                    if mode == "vm":
                        assert response.status == 308
                        assert response.getheader("Location") == "https://127.0.0.1" + route
                    else:
                        assert response.status == 200
                finally:
                    connection.close()
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        backend.shutdown()
        backend.server_close()
