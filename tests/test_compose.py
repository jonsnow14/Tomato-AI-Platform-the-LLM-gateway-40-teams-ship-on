from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent


def test_only_caddy_publishes_ports() -> None:
    text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert text.count("\n    ports:\n") == 1
    assert '"80:80"' in text
    assert '"443:443"' in text
    assert "8080:8080" not in text
    assert "8081:8081" not in text
    assert "5432:5432" not in text
    assert "6379:6379" not in text


def test_every_service_restarts() -> None:
    text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert text.count("restart: unless-stopped") == 6


def test_caddy_routes_healthz_to_gateway() -> None:
    text = (ROOT / "deploy" / "Caddyfile").read_text(encoding="utf-8")
    assert "handle /healthz" in text
    assert "handle /v1/*" in text
    assert "handle /api/eval/*" in text
    assert "/admin" in text
    assert "/dashboard" in text
    assert "GATEWAY_HOST" in text
    assert "CONTROL_HOST" in text


def test_env_example_lists_required_names() -> None:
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
