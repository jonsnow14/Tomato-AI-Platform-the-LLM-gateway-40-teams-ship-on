"""Generate the Vercel front-door configuration for the VM. This does not deploy anything."""

from __future__ import annotations

import argparse
import ipaddress
import json
import os
import re
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUTPUT = ROOT / "deploy" / "vercel" / "vercel.json"

EXACT_PATHS = ("/healthz", "/api/prompts", "/admin", "/dashboard", "/api/agent/refund", "/mcp")
PREFIX_PATHS = ("/v1", "/api/eval", "/api/prompts", "/admin", "/dashboard")


def validate_origin(value: str) -> str:
    """Return a normalized VM origin or raise ValueError.

    Used by: build_config.
    Changing this: allows a rewrite to send requests somewhere other than the VM origin.
    Test: uv run pytest tests/test_vercel.py.
    """
    value = value.strip()
    if not value:
        raise ValueError("VM_ORIGIN is required, for example https://<VM-public-IP>")
    if any(ch.isspace() or ord(ch) < 32 for ch in value) or "\\" in value:
        raise ValueError("VM_ORIGIN must be an HTTP or HTTPS origin")
    try:
        parts = urlsplit(value)
        port = parts.port
        host = parts.hostname
    except ValueError as exc:
        raise ValueError("VM_ORIGIN must be an HTTP or HTTPS origin") from exc
    if (
        parts.scheme not in {"http", "https"}
        or not host
        or parts.username is not None
        or parts.password is not None
        or parts.path not in {"", "/"}
        or "?" in value
        or "#" in value
    ):
        raise ValueError(
            "VM_ORIGIN must be an HTTP or HTTPS origin without credentials, path, query, or fragment"
        )
    if parts.scheme != "https":
        raise ValueError(
            "VM_ORIGIN must use HTTPS; Vercel cannot forward credentials over public HTTP"
        )
    if port is not None and port != 443:
        raise ValueError("VM_ORIGIN must use Caddy's HTTPS port 443")
    host = host.lower()
    loopback = host == "localhost" or host.endswith(".localhost")
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        address = None
        labels = host.split(".")
        if len(host) > 253 or any(
            not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label) for label in labels
        ):
            raise ValueError("VM_ORIGIN has an invalid host")
    if address is not None:
        loopback = loopback or address.is_loopback
        if address.is_unspecified or address.is_multicast:
            raise ValueError("VM_ORIGIN must name a reachable VM")
    if loopback:
        raise ValueError("VM_ORIGIN cannot be a loopback address; Vercel cannot reach this laptop")
    if host == "vercel.app" or host.endswith(".vercel.app"):
        raise ValueError("VM_ORIGIN must be the VM, not another Vercel URL")
    if port is not None and port not in {80, 443}:
        raise ValueError("VM_ORIGIN must use Caddy's port 80 or 443")
    rendered = f"[{host}]" if address is not None and address.version == 6 else host
    default = 80 if parts.scheme == "http" else 443
    suffix = f":{port}" if port is not None and port != default else ""
    return f"{parts.scheme}://{rendered}{suffix}"


def build_config(origin: str) -> dict[str, object]:
    """Build a static Vercel project whose rewrites preserve each public path.

    Used by: main and tests.
    Changing this: changes which public paths reach the VM.
    Test: uv run pytest tests/test_vercel.py.
    """
    upstream = validate_origin(origin)
    rewrites: list[dict[str, str]] = []
    for path in EXACT_PATHS:
        rewrites.append({"source": path, "destination": upstream + path})
    for prefix in PREFIX_PATHS:
        rewrites.append(
            {"source": f"{prefix}/:path*", "destination": f"{upstream}{prefix}/:path*"}
        )
    return {
        "$schema": "https://openapi.vercel.sh/vercel.json",
        "framework": None,
        "outputDirectory": "public",
        "rewrites": rewrites,
        "headers": [
            {
                "source": "/(.*)",
                "headers": [
                    {"key": "x-vercel-enable-rewrite-caching", "value": "0"},
                    {"key": "CDN-Cache-Control", "value": "no-store"},
                ],
            }
        ],
    }


def main() -> None:
    """Write the generated configuration. Refuse to guess the VM address.

    Used by: python3 scripts/vercel_config.py.
    Changing this: writes the front-door configuration to another location.
    Test: uv run pytest tests/test_vercel.py.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--origin", default=os.environ.get("VM_ORIGIN", ""), help="VM origin; defaults to VM_ORIGIN"
    )
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help="output vercel.json path")
    args = parser.parse_args()
    try:
        config = build_config(args.origin)
    except ValueError as exc:
        parser.error(str(exc))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {args.output}")


if __name__ == "__main__":
    main()
