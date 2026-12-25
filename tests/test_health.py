from fastapi.testclient import TestClient

from control.app import app as control_app
from gateway.app import app as gateway_app


def test_gateway_healthz() -> None:
    response = TestClient(gateway_app).get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "gateway"}


def test_control_healthz() -> None:
    response = TestClient(control_app).get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "control"}


def test_gateway_readyz_fails_without_redis(monkeypatch) -> None:
    monkeypatch.delenv("REDIS_URL", raising=False)
    response = TestClient(gateway_app).get("/readyz")
    assert response.status_code == 503
    assert response.json() == {"status": "unavailable", "service": "gateway"}


def test_control_readyz_fails_without_postgres(monkeypatch) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)
    response = TestClient(control_app).get("/readyz")
    assert response.status_code == 503
    assert response.json() == {"status": "unavailable", "service": "control"}


def test_gateway_readyz_ok(monkeypatch) -> None:
    async def ok() -> None:
        return None

    monkeypatch.setattr("gateway.app.ping_redis", ok)
    response = TestClient(gateway_app).get("/readyz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "gateway"}


def test_control_readyz_ok(monkeypatch) -> None:
    async def ok() -> None:
        return None

    monkeypatch.setattr("control.app.ping_postgres", ok)
    response = TestClient(control_app).get("/readyz")
    assert response.status_code == 200
    assert response.json() == {"status": "ok", "service": "control"}
