from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent


def test_only_caddy_publishes_ports() -> None:
    """Assert docker-compose.yml publishes only 80 and 443, and does not publish 8080,
    8081, 5432, or 6379.

    Used by: pytest. Production code does not call it.
    Changing this: lets a second ports block expose the gateway, Postgres, or Redis on the host.
    Test: `uv run pytest tests/test_compose.py::test_only_caddy_publishes_ports`.
    """
    text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert text.count("\n    ports:\n") == 1
    assert '"${HTTP_PORT:-80}:80"' in text
    assert '"${HTTPS_PORT:-443}:443"' in text
    assert "8080:8080" not in text
    assert "8081:8081" not in text
    assert "5432:5432" not in text
    assert "6379:6379" not in text


def test_every_service_restarts() -> None:
    """Assert each of the nine always-on Compose services sets restart: unless-stopped.

    Used by: pytest. Production code does not call it.
    Changing this: lets a service stay down after a crash. The count is postgres, redis, gateway,
    control, worker, and caddy.
    Test: `uv run pytest tests/test_compose.py::test_every_service_restarts`.
    """
    text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert text.count("restart: unless-stopped") == 9


def test_caddy_routes_healthz_to_gateway() -> None:
    """Assert the Caddyfile routes /healthz and /v1/* to the gateway and /api/eval/*,
    /admin, and /dashboard to control, using GATEWAY_HOST and CONTROL_HOST.

    Used by: pytest. Production code does not call it.
    Changing this: lets the public routes point at the wrong process. The test reads deploy/Caddyfile
    as text.
    Test: `uv run pytest tests/test_compose.py::test_caddy_routes_healthz_to_gateway`.
    """
    text = (ROOT / "deploy" / "Caddyfile").read_text(encoding="utf-8")
    assert "handle /healthz" in text
    assert "handle /v1/*" in text
    assert "handle /api/eval/*" in text
    assert "/admin" in text
    assert "/dashboard" in text
    assert "GATEWAY_HOST" in text
    assert "CONTROL_HOST" in text


def test_loadtest_profile_is_not_a_public_listener() -> None:
    """Assert the loadtest mock is a profile service with no restart line and no ports.

    Used by: pytest. Production code does not call it.
    Changing this: lets the mock publish a host port or become a seventh always-on service.
    The six restart lines stay on postgres, redis, gateway, control, worker, and caddy.
    Test: `uv run pytest tests/test_compose.py::test_loadtest_profile_is_not_a_public_listener`.
    """
    text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    start = text.index("  mock:\n")
    block = text[start : text.index("  caddy:\n")]
    assert 'profiles: ["loadtest"]' in block
    assert "restart:" not in block
    assert "ports:" not in block
    assert '"8091"' in block


def test_env_example_lists_required_names() -> None:
    """Assert .env.example names the four vendor keys, USD_INR, DATABASE_URL, REDIS_URL,
    TOMATO_EVAL_HOOKS, and PUBLIC_ORIGIN.

    Used by: pytest. Production code does not call it.
    Changing this: lets a required setting disappear from the example. The test checks names, not
    secret values.
    Test: `uv run pytest tests/test_compose.py::test_env_example_lists_required_names`.
    """
    text = (ROOT / ".env.example").read_text(encoding="utf-8")
    for name in (
        "XAI_API_KEY",
        "GROQ_API_KEY",
        "SARVAM_API_KEY",
        "OPENAI_API_KEY",
        "USD_INR",
        "DATABASE_URL",
        "REDIS_URL",
        "TOMATO_EVAL_HOOKS",
        "PUBLIC_ORIGIN",
    ):
        assert name in text
