from shared.runtime import serve


def main() -> None:
    """Start the control process: migrate, then serve control.app:app on port 8081.

    Used by: python -m control and the control service in docker-compose.yml.
    Changing this: changes the port or the app Caddy uses for /api/eval/*, /admin, and /dashboard.
    Those paths are not on the gateway.
    Test: `uv run pytest tests/test_health.py::test_control_healthz tests/test_compose.py::test_caddy_routes_healthz_to_gateway`.
    """
    serve("control.app:app", 8081)


if __name__ == "__main__":
    main()
