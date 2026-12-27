"""Run Tomato locally without Docker, using private Postgres and Redis processes."""

from __future__ import annotations

import argparse
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def find_pg(name: str) -> str:
    found = shutil.which(name)
    if found:
        return found
    candidates = sorted(Path("/usr/lib/postgresql").glob(f"*/bin/{name}"), reverse=True)
    candidates += [Path("/opt/homebrew/opt/postgresql@16/bin") / name,
                   Path("/usr/local/opt/postgresql@16/bin") / name]
    for candidate in candidates:
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
    raise RuntimeError(f"{name} was not found. Install PostgreSQL server with the pgvector extension.")


def read_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for number, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        name, sep, value = line.partition("=")
        if not sep or not name.strip().replace("_", "").isalnum():
            raise RuntimeError(f"Invalid configuration at {path}:{number}")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        values[name.strip()] = value
    return values


def check_port(port: int) -> None:
    with socket.socket() as sock:
        try:
            sock.bind(("127.0.0.1", port))
        except OSError as exc:
            raise RuntimeError(f"Port {port} is already in use") from exc


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--postgres-port", type=int, default=55432)
    parser.add_argument("--redis-port", type=int, default=56379)
    parser.add_argument("--databases-only", action="store_true",
                        help="start only Postgres and Redis, for running the test suite")
    args = parser.parse_args()

    env_path = ROOT / ".env"
    if not env_path.is_file():
        parser.error("Create .env first with: python3 scripts/init_local_env.py")
    if os.name == "nt":
        parser.error("The native launcher supports Linux and macOS. On Windows, use Docker or WSL.")
    if os.geteuid() == 0:
        parser.error("Run the native launcher as a non-root user; PostgreSQL cannot run as root.")

    state = ROOT / ".local-tomato"
    state.mkdir(mode=0o700, exist_ok=True)
    os.chmod(state, 0o700)
    lock = state / "launcher.lock"
    import fcntl

    lock_file = lock.open("w")
    try:
        fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        parser.error("The native launcher is already running for this checkout.")

    processes: list[subprocess.Popen[bytes]] = []
    pg_started = False
    env = os.environ.copy()
    pg_ctl = ""

    def stop(signum: int, frame: object) -> None:
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    try:
        values = read_env(env_path)
        env.update(values)
        if "TOMATO_JUDGE_VIEW_PASSWORD" not in values:
            # Enable the local read-only view for checkouts configured before this feature.
            env.setdefault("TOMATO_JUDGE_VIEW_PASSWORD", "tomato-public-judge-view")
        ports = [args.port, args.postgres_port, args.redis_port]
        if args.databases_only:
            ports = [args.postgres_port, args.redis_port]
        elif env.get("TOMATO_JUDGE_TOKEN") or env.get("TOMATO_PUBLIC_DEMO", "").lower() in {"1", "true", "yes", "on"}:
            ports.append(8092)
        if len(set(ports)) != len(ports):
            raise RuntimeError("Application, database, Redis, and mock ports must be different.")
        for port in ports:
            check_port(port)

        initdb = find_pg("initdb")
        pg_ctl = find_pg("pg_ctl")
        redis = shutil.which("redis-server")
        if not redis:
            raise RuntimeError("redis-server was not found. Install Redis 7 or later.")
        password = env.get("POSTGRES_PASSWORD", "")
        if not password:
            raise RuntimeError("POSTGRES_PASSWORD is missing from .env.")

        data = state / "postgres"
        if not (data / "PG_VERSION").exists():
            pwfile = state / "postgres-password"
            fd = os.open(pwfile, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            with os.fdopen(fd, "w") as handle:
                handle.write(password + "\n")
            try:
                subprocess.run(
                    [initdb, "-D", str(data), "-U", "tomato", "--auth-local=trust",
                     "--auth-host=scram-sha-256", f"--pwfile={pwfile}", "--encoding=UTF8", "--locale=C"],
                    env=env, check=True, stdout=subprocess.DEVNULL,
                )
            finally:
                pwfile.unlink(missing_ok=True)

        # Disable the Unix socket to avoid long or conflicting socket paths.
        options = (
            f"-h 127.0.0.1 -p {args.postgres_port} "
            "-c unix_socket_directories=''"
        )
        subprocess.run(
            [pg_ctl, "-D", str(data), "-l", str(state / "postgres.log"), "-o", options, "-w", "start"],
            env=env, check=True, stdout=subprocess.DEVNULL,
        )
        pg_started = True

        redis_dir = state / "redis"
        redis_dir.mkdir(exist_ok=True)
        with (state / "redis.log").open("ab") as log:
            redis_process = subprocess.Popen(
                [redis, "--bind", "127.0.0.1", "--port", str(args.redis_port),
                 "--dir", str(redis_dir), "--appendonly", "yes"],
                env=env, stdout=log, stderr=subprocess.STDOUT,
            )
        processes.append(redis_process)
        for _ in range(100):
            if redis_process.poll() is not None:
                raise RuntimeError(f"Redis stopped; see {state / 'redis.log'}")
            try:
                with socket.create_connection(("127.0.0.1", args.redis_port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.1)
        else:
            raise RuntimeError("Redis did not start.")

        from urllib.parse import quote

        env.update({
            "DATABASE_URL": f"postgresql://tomato:{quote(password, safe='')}@127.0.0.1:{args.postgres_port}/postgres",
            "REDIS_URL": f"redis://127.0.0.1:{args.redis_port}/0",
            "PORT": str(args.port),
            "PUBLIC_ORIGIN": f"http://localhost:{args.port}",
            "VM_PUBLIC_IP": "",
            "TOMATO_REQUIRE_ADMIN": "1",
            "PYTHONPATH": str(ROOT),
        })
        if args.databases_only:
            print("Postgres and Redis are running. Press Ctrl+C to stop.", flush=True)
            while True:
                if redis_process.poll() is not None:
                    raise RuntimeError(f"Redis stopped; see {state / 'redis.log'}")
                time.sleep(0.5)

        app = subprocess.Popen([sys.executable, "-m", "scripts.render_app"], cwd=ROOT, env=env)
        processes.append(app)
        print(f"Tomato is starting at http://localhost:{args.port}. Press Ctrl+C to stop.", flush=True)
        while True:
            if app.poll() is not None:
                raise RuntimeError(f"Application stopped with exit code {app.returncode}.")
            if redis_process.poll() is not None:
                raise RuntimeError(f"Redis stopped; see {state / 'redis.log'}")
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nStopping Tomato...", flush=True)
    except (RuntimeError, subprocess.CalledProcessError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return_code = 1
        raise SystemExit(return_code)
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=25)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
        if pg_started:
            subprocess.run([pg_ctl, "-D", str(state / "postgres"), "-m", "fast", "-w", "stop"],
                           env=env, stdout=subprocess.DEVNULL)
        lock_file.close()


if __name__ == "__main__":
    main()
