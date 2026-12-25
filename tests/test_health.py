from fastapi.testclient import TestClient

from control.app import app as control_app
from gateway.app import app as gateway_app


def test_gateway_healthz() -> None:
    """Assert the gateway GET /healthz returns 200 and {status: ok, service: gateway}
    without talking to Redis.

    Used by: pytest. Production code does not call it.
    Changing this: lets a liveness change on the gateway ship. This is the phase 0 check for the
    gateway process.
    Test: `uv run pytest tests/test_health.py::test_gateway_healthz`.
    """
    response = TestClient(gateway_app).get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "gateway"}


def test_control_healthz() -> None:
    """Assert the control GET /healthz returns 200 and {status: ok, service: control}
    without talking to Postgres.

    Used by: pytest. Production code does not call it.
    Changing this: lets a liveness change on the control process ship.
    Test: `uv run pytest tests/test_health.py::test_control_healthz`.
    """
    response = TestClient(control_app).get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "control"}


def test_gateway_readyz_fails_without_redis(monkeypatch) -> None:
    """Assert gateway GET /readyz is 503 unavailable when REDIS_URL is unset.

    Used by: pytest. Production code does not call it.
    Changing this: lets the gateway look ready with no Redis.
    Test: `uv run pytest tests/test_health.py::test_gateway_readyz_fails_without_redis`.
    """
    monkeypatch.delenv("REDIS_URL", raising=False)
    response = TestClient(gateway_app).get("/readyz")
    assert response.status_code == 503
    assert response.json() == {"status": "unavailable", "service": "gateway"}


def test_control_readyz_fails_without_postgres(monkeypatch) -> None:
    """Assert control GET /readyz is 503 unavailable when DATABASE_URL is unset.

    Used by: pytest. Production code does not call it.
    Changing this: lets the control plane look ready with no Postgres.
    Test: `uv run pytest tests/test_health.py::test_control_readyz_fails_without_postgres`.
    """
    monkeypatch.delenv("DATABASE_URL", raising=False)
    response = TestClient(control_app).get("/readyz")
    assert response.status_code == 503
    assert response.json() == {"status": "unavailable", "service": "control"}


def test_gateway_readyz_ok(monkeypatch) -> None:
    """Assert gateway GET /readyz is 200 when ping_redis is replaced with a probe that
    succeeds.

    Used by: pytest. Production code does not call it.
    Changing this: stops proving that a successful Redis probe marks the gateway ready. The patch
    target is gateway.app.ping_redis.
    Test: `uv run pytest tests/test_health.py::test_gateway_readyz_ok`.
    """
    async def ok() -> None:
        """Stand-in Redis probe that returns without doing I/O.

        Used by: test_gateway_readyz_ok, which patches it onto gateway.app.ping_redis.
        Changing this: makes this test hit a real Redis or fail the 200 assertion.
        Test: `uv run pytest tests/test_health.py::test_gateway_readyz_ok`.
        """
        return None

    monkeypatch.setattr("gateway.app.ping_redis", ok)
    response = TestClient(gateway_app).get("/readyz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "gateway"}


def test_control_readyz_ok(monkeypatch) -> None:
    """Assert control GET /readyz is 200 when ping_postgres is replaced with a probe that
    succeeds.

    Used by: pytest. Production code does not call it.
    Changing this: stops proving that a successful Postgres probe marks control ready. The patch target
    is control.app.ping_postgres.
    Test: `uv run pytest tests/test_health.py::test_control_readyz_ok`.
    """
    async def ok() -> None:
        """Stand-in Postgres probe that returns without doing I/O.

        Used by: test_control_readyz_ok, which patches it onto control.app.ping_postgres.
        Changing this: makes this test hit a real Postgres or fail the 200 assertion.
        Test: `uv run pytest tests/test_health.py::test_control_readyz_ok`.
        """
        return None

    monkeypatch.setattr("control.app.ping_postgres", ok)
    response = TestClient(control_app).get("/readyz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "control"}
