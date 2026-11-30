import httpx
import pytest

from backend.api import create_app

pytestmark = pytest.mark.integration


@pytest.fixture
async def client(engine):
    app = create_app(engine.settings)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            yield client


async def test_health_and_dashboard(client):
    assert (await client.get("/health/ready")).json() == {"status": "ready"}
    response = await client.get("/")
    assert response.status_code == 200
    assert "ChronosFlow" in response.text
    assert "frame-ancestors 'none'" in response.headers["content-security-policy"]
    assert (await client.get("/assets/app.js")).status_code == 200


async def test_submission_idempotency_http_contract(client):
    body = {"tasks": [{"name": "one"}]}
    response = await client.post("/api/workflows", json=body)
    assert response.status_code == 422
    first = await client.post("/api/workflows", json=body, headers={"Idempotency-Key": "api-key"})
    again = await client.post("/api/workflows", json=body, headers={"Idempotency-Key": "api-key"})
    assert first.status_code == 201 and again.status_code == 200
    assert first.json()["id"] == again.json()["id"]
    changed = await client.post(
        "/api/workflows",
        json={"tasks": [{"name": "different"}]},
        headers={"Idempotency-Key": "api-key"},
    )
    assert changed.status_code == 409
    detail = await client.get(f"/api/workflows/{first.json()['id']}")
    assert detail.json()["tasks"][0]["status"] == "queued"


async def test_cycle_rejected_and_missing_resources(client):
    response = await client.post(
        "/api/workflows",
        json={"tasks": [{"name": "a", "depends_on": ["a"]}]},
        headers={"Idempotency-Key": "cycle"},
    )
    assert response.status_code == 422
    assert (await client.get("/api/workflows/missing")).status_code == 404
    assert (await client.post("/api/dlq/missing/retry")).status_code == 404
    assert (await client.post("/api/chaos/kill-worker/missing")).status_code == 404


async def test_bearer_auth_and_chaos_default_off(engine):
    settings = engine.settings.model_copy(
        update={"api_token": "test-secret", "enable_chaos": False}
    )
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as c:
            assert (await c.get("/health/ready")).status_code == 200
            assert (await c.get("/api/snapshot")).status_code == 401
            assert (await c.get("/api/events")).status_code == 401
            c.headers["Authorization"] = "Bearer test-secret"
            assert (await c.get("/api/snapshot")).status_code == 200
            assert (await c.post("/api/chaos/kill-worker/x")).status_code == 403


async def test_request_size_and_cross_origin_limits(client):
    response = await client.post("/api/workflows", content=b"x" * (2 * 1024 * 1024 + 1))
    assert response.status_code == 413
    response = await client.post("/api/demo", headers={"Origin": "https://untrusted.example"})
    assert response.status_code == 403


async def test_demo_and_telemetry_schema(client):
    demo = await client.post("/api/demo")
    assert demo.status_code == 201
    workflow = (await client.get(f"/api/workflows/{demo.json()['id']}")).json()
    assert len(workflow["tasks"]) == 4
    frame = (await client.get("/api/snapshot")).json()
    assert set(frame["metrics"]["latency"]) == {"p50", "p95", "p99", "window_seconds", "samples"}
    assert (await client.get("/api/dlq?limit=201")).status_code == 422
