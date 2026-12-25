from shared.runtime import serve


def main() -> None:
    """Start the gateway process: migrate, then serve gateway.app:app on port 8080.

    Used by: python -m gateway, the image command, and the gateway service in docker-compose.yml.
    Changing this: changes the module path or the port Compose and Caddy expect. Caddy reaches this
    process on the Docker network, not on a published port.
    Test: `uv run pytest tests/test_health.py::test_gateway_healthz tests/test_compose.py`.
    """
    serve("gateway.app:app", 8080)


if __name__ == "__main__":
    main()
