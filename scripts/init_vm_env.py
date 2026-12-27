"""Create a VM .env with generated secrets. Never overwrite an existing file."""

from __future__ import annotations

import argparse
import os
import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def create(path: Path, public_ip: str) -> None:
    """Write a private environment file for a new VM deployment."""
    values = {
        "POSTGRES_PASSWORD": secrets.token_hex(32),
        "TOMATO_ADMIN_TOKEN": secrets.token_hex(32),
        "TOMATO_JUDGE_TOKEN": secrets.token_hex(32),
        "TOMATO_REQUIRE_ADMIN": "1",
        "TOMATO_EVAL_HOOKS": "1",
        "VM_PUBLIC_IP": public_ip,
    }
    lines = []
    seen = set()
    for line in (ROOT / ".env.example").read_text().splitlines():
        name = line.split("=", 1)[0]
        if "=" in line and not line.startswith("#") and name in values:
            line = f"{name}={values[name]}"
            seen.add(name)
        lines.append(line)
    if seen != set(values):
        raise RuntimeError(".env.example is missing required settings")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write("\n".join(lines) + "\n")


def main() -> None:
    import ipaddress

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--public-ip", required=True, type=lambda v: str(ipaddress.ip_address(v)))
    parser.add_argument("--output", type=Path, default=ROOT / ".env")
    args = parser.parse_args()
    try:
        create(args.output, args.public_ip)
    except FileExistsError:
        parser.error(f"{args.output} already exists; it was not changed")
    print(f"Created {args.output} with mode 600. Add GROQ_API_KEY before starting Compose.")


if __name__ == "__main__":
    main()
