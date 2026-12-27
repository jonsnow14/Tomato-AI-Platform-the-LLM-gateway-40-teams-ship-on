"""Create a private local .env with independently generated secrets."""

from __future__ import annotations

import argparse
import os
import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / ".env")
    parser.add_argument("--http-port", type=int, default=80)
    parser.add_argument("--https-port", type=int, default=443)
    args = parser.parse_args()
    for port in (args.http_port, args.https_port):
        if not 1 <= port <= 65535:
            parser.error("ports must be between 1 and 65535")
    if args.http_port == args.https_port:
        parser.error("HTTP and HTTPS ports must differ")

    origin = "http://localhost" if args.http_port == 80 else f"http://localhost:{args.http_port}"
    values = {
        "POSTGRES_PASSWORD": secrets.token_hex(32),
        "TOMATO_ADMIN_TOKEN": secrets.token_hex(32),
        "TOMATO_JUDGE_TOKEN": secrets.token_hex(32),
        "TOMATO_JUDGE_VIEW_PASSWORD": "tomato-public-judge-view",
        "TOMATO_REQUIRE_ADMIN": "1",
        "TOMATO_EVAL_HOOKS": "1",
        "TOMATO_PUBLIC_DEMO": "1",
        "VM_PUBLIC_IP": "",
        "PUBLIC_ORIGIN": origin,
        "HTTP_PORT": str(args.http_port),
        "HTTPS_PORT": str(args.https_port),
    }
    lines = []
    for line in (ROOT / ".env.example").read_text(encoding="utf-8").splitlines():
        name, sep, _ = line.partition("=")
        if sep and not line.startswith("#") and name in values:
            line = f"{name}={values[name]}"
        lines.append(line)
    try:
        fd = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        parser.error(f"{args.output} already exists; it was not overwritten")
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write("\n".join(lines) + "\n")
    print(f"Created {args.output} with mode 600. Admin and judge tokens were generated. Read-only judge login is enabled (username: judge).")


if __name__ == "__main__":
    main()
