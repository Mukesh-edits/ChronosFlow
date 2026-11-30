import asyncio
from uuid import uuid4

import httpx
import pytest
from redis.asyncio import Redis
from redis.exceptions import AuthenticationError
from sqlalchemy import func, select, text, update

from backend.api import create_app
from backend.models import Outbox, Task
from backend.schemas import TaskSpec, WorkflowSpec
from tests.conftest import eventually
from tests.test_engine import register, submit_task

pytestmark = pytest.mark.integration


async def test_clock_domains_are_translated_to_relative_delays(engine):
    # A source clock years ahead of Redis must not strand immediately due work.
    await engine.broker.enqueue({"clock-skew-regression": 9_000_000_000}, 9_000_000_000)
    assert await engine.broker.pop() == "clock-skew-regression"


async def test_outbox_rolls_back_on_real_redis_auth_failure(engine):
    task = await submit_task(engine)
    healthy = engine.broker.redis
    unavailable = Redis.from_url(
        engine.settings.redis_url,
        username=f"missing_{uuid4().hex}",
        password=str(uuid4()),
        decode_responses=True,
    )
    engine.broker.redis = unavailable
    try:
        with pytest.raises(AuthenticationError):
            await engine.dispatch_outbox()
    finally:
        engine.broker.redis = healthy
        await unavailable.aclose()
    async with engine.db.session() as session:
        assert await session.get(Outbox, task["id"])
    await engine.dispatch_outbox()
    assert await engine.broker.pop() == task["id"]


async def test_multiple_coordinators_recover_one_lease(engine):
    worker = await register(engine)
    task = await submit_task(engine)
    await engine.claim(task["id"], *worker)
    async with engine.db.session.begin() as session:
        await session.execute(
            update(Task)
            .where(Task.id == task["id"])
            .values(lease_until=func.now() - text("interval '1 second'"))
        )
    assert sum(await asyncio.gather(engine.recover(), engine.recover(), engine.recover())) == 1


async def test_heartbeat_skips_locked_tasks_without_extending_a_stale_lease(engine):
    worker = await register(engine)
    task = await submit_task(engine)
    await engine.claim(task["id"], *worker)
    async with engine.db.session.begin() as session:
        await session.execute(
            update(Task)
            .where(Task.id == task["id"])
            .values(lease_until=func.clock_timestamp() + text("interval '0.2 second'"))
        )
    async with engine.db.session.begin() as locker:
        await locker.scalar(select(Task).where(Task.id == task["id"]).with_for_update())
        async with asyncio.timeout(1):
            assert await engine.heartbeat(*worker)
        await asyncio.sleep(0.25)
    assert await engine.recover() == 1


async def test_batch_status_is_bounded_and_reports_effects(engine):
    app = create_app(engine.settings)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as c:
            demo = await c.post("/api/demo")
            response = await c.post("/api/workflow-status", json={"ids": [demo.json()["id"]]})
            assert response.status_code == 200
            row = response.json()[0]
            assert row["task_count"] == 4 and row["committed_effects"] == 0
            assert (await c.post("/api/workflow-status", json={"ids": []})).status_code == 422
            assert (await c.post("/api/workflow-status", json={"ids": ["bad"]})).status_code == 422


async def test_real_worker_retries_transient_handler_failure(engine, worker_factory):
    worker_factory("retry-worker")
    app = create_app(engine.settings)
    async with app.router.lifespan_context(app):
        workflow_id, _ = await engine.submit(
            WorkflowSpec(tasks=[TaskSpec(name="transient", duration_ms=20, fail_until_attempt=2)]),
            str(uuid4()),
        )

        async def complete():
            workflow = await engine.workflow(workflow_id)
            return workflow if workflow["status"] == "succeeded" else None

        result = await eventually(complete)
        assert result["tasks"][0]["attempt"] == 3
        async with engine.db.session() as session:
            assert (
                await session.scalar(select(Task.fence).where(Task.workflow_id == workflow_id)) == 3
            )
