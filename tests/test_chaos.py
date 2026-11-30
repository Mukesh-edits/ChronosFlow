import asyncio
import time
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import func, select

from backend.api import create_app
from backend.models import Effect, Event, Worker
from backend.schemas import TaskSpec, WorkflowSpec
from tests.conftest import eventually

pytestmark = [pytest.mark.integration, pytest.mark.chaos]


@pytest.mark.parametrize("kill_method", ["process_kill", "chaos_endpoint"])
async def test_hard_crash_recovers_on_another_process_once(engine, worker_factory, kill_method):
    victim = worker_factory("victim")
    app = create_app(engine.settings)

    async def worker_ready():
        async with engine.db.session() as session:
            return await session.get(Worker, "victim")

    await eventually(worker_ready)
    async with app.router.lifespan_context(app):
        workflow_id, _ = await engine.submit(
            WorkflowSpec(tasks=[TaskSpec(name="charge", handler="charge_card", duration_ms=1600)]),
            str(uuid4()),
        )

        async def running():
            data = await engine.workflow(workflow_id)
            task = data["tasks"][0]
            return task if task["status"] == "running" else None

        first = await eventually(running)
        assert first["worker_id"] == "victim"
        started = time.perf_counter()
        if kill_method == "process_kill":
            victim.kill()
        else:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.post("/api/chaos/kill-worker/victim")
                assert response.status_code == 202

        async def killed():
            return victim.poll() is not None

        await eventually(killed, timeout=5)
        survivor = worker_factory("survivor")

        async def complete():
            data = await engine.workflow(workflow_id)
            return data if data["status"] == "succeeded" else None

        final = await eventually(complete, timeout=20)
        assert survivor.poll() is None
        task = final["tasks"][0]
        assert task["worker_id"] == "survivor"
        assert task["attempt"] == 2 and task["fence"] == 2
        async with engine.db.session() as session:
            effects = await session.scalar(
                select(func.count()).select_from(Effect).where(Effect.task_id == task["id"])
            )
            successes = await session.scalar(
                select(func.count())
                .select_from(Event)
                .where(Event.task_id == task["id"], Event.kind == "task.succeeded")
            )
            recoveries = await session.scalar(
                select(func.count())
                .select_from(Event)
                .where(Event.task_id == task["id"], Event.kind == "task.recovered")
            )
        assert effects == successes == recoveries == 1
        assert time.perf_counter() - started < 20
        # Observe beyond another lease interval so a duplicate dispatch cannot silently commit.
        await asyncio.sleep(engine.settings.lease_seconds + 0.1)
        assert (await engine.workflow(workflow_id))["tasks"][0]["attempt"] == 2
