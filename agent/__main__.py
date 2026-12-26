from shared.runtime import serve


def main() -> None:
    """Apply migrations and serve the refund agent on port 8090.

    Used by: python -m agent. Compose does not start this process. The process calls the
    gateway and does not read a vendor key. Mock orders are in Postgres.
    Changing this: exits before it listens, or binds a port Caddy does not use. This
    process is not one of the six Compose services.
    Test: `uv run pytest tests/test_agent.py`.
    """
    serve("agent.app:app", 8090)


if __name__ == "__main__":
    main()
