import asyncio
from uuid import uuid4

import pytest
from sqlalchemy import func, select, text, update

from backend.engine import IdempotencyConflict, StateConflict
from backend.models import Effect, Event, Outbox, Task, Workflow
from backend.schemas import TaskSpec, WorkflowSpec

pytestmark = pytest.mark.integration


def single(**kwargs):
    return WorkflowSpec(tasks=[TaskSpec(name="a", duration_ms=0, **kwargs)])


async def register(engine, name="test-worker"):
    session = str(uuid4())
    await engine.register_worker(name, session)
    return name, session


async def submit_task(engine, spec=None):
    workflow_id, _ = await engine.submit(spec or single(), str(uuid4()))
    return (await engine.workflow(workflow_id))["tasks"][0]


async def effect_count(engine, task_id):
    async with engine.db.session() as session:
        return await session.scalar(
            select(func.count()).select_from(Effect).where(Effect.task_id == task_id)
        )


async def test_concurrent_submission_deduplicates(engine):
    results = await asyncio.gather(*(engine.submit(single(), "shared-key") for _ in range(20)))
    assert len({item[0] for item in results}) == 1
    assert sum(item[1] for item in results) == 1
    async with engine.db.session() as session:
        assert await session.scalar(select(func.count()).select_from(Workflow)) == 1
        assert await session.scalar(select(func.count()).select_from(Task)) == 1


async def test_same_key_different_payload_conflicts(engine):
    await engine.submit(single(), "same")
    with pytest.raises(IdempotencyConflict):
        await engine.submit(single(payload={"different": True}), "same")


async def test_concurrent_claims_and_completions_commit_once(engine):
    worker = await register(engine)
    task = await submit_task(engine)
    claims = await asyncio.gather(*(engine.claim(task["id"], *worker) for _ in range(20)))
    accepted = [claim for claim in claims if claim]
    assert len(accepted) == 1
    completed = await asyncio.gather(
        *(engine.finish(accepted[0], {"charge": 12900}) for _ in range(8))
    )
    assert sum(completed) == 1
    assert await effect_count(engine, task["id"]) == 1


async def test_unregistered_worker_cannot_claim(engine):
    task = await submit_task(engine)
    assert await engine.claim(task["id"], "unknown", str(uuid4())) is None


async def test_outbox_is_durable_before_dispatch(engine):
    task = await submit_task(engine)
    assert await engine.broker.redis.zcard(engine.broker.key) == 0
    async with engine.db.session() as session:
        assert await session.get(Outbox, task["id"])
    assert await engine.dispatch_outbox() == 1
    assert await engine.broker.pop() == task["id"]


async def test_pop_before_claim_crash_is_reconciled(engine):
    task = await submit_task(engine)
    await engine.dispatch_outbox()
    assert await engine.broker.pop() == task["id"]
    assert await engine.broker.pop() is None
    await engine.reconcile()
    await engine.dispatch_outbox()
    assert await engine.broker.pop() == task["id"]


async def test_redis_queue_loss_is_reconstructed(engine):
    tasks = [await submit_task(engine) for _ in range(5)]
    await engine.dispatch_outbox()
    await engine.broker.redis.delete(engine.broker.key)
    assert await engine.reconcile() == 5
    await engine.dispatch_outbox()
    assert {await engine.broker.pop() for _ in range(5)} == {t["id"] for t in tasks}


async def test_redis_atomic_pop_has_one_winner(engine):
    task = await submit_task(engine)
    await engine.dispatch_outbox()
    outcomes = await asyncio.gather(*(engine.broker.pop() for _ in range(20)))
    assert outcomes.count(task["id"]) == 1


async def test_dag_parallel_branches_and_join(engine):
    worker = await register(engine)
    spec = WorkflowSpec(
        tasks=[
            TaskSpec(name="a"),
            TaskSpec(name="b", depends_on=["a"]),
            TaskSpec(name="c", depends_on=["a"]),
            TaskSpec(name="d", depends_on=["b", "c"]),
        ]
    )
    workflow_id, _ = await engine.submit(spec, "dag")
    tasks = {t["name"]: t for t in (await engine.workflow(workflow_id))["tasks"]}
    assert await engine.claim(tasks["b"]["id"], *worker) is None
    a = await engine.claim(tasks["a"]["id"], *worker)
    assert await engine.finish(a, {})
    b, c = await asyncio.gather(*(engine.claim(tasks[n]["id"], *worker) for n in ["b", "c"]))
    assert b and c
    await engine.finish(b, {})
    assert await engine.claim(tasks["d"]["id"], *worker) is None
    await engine.finish(c, {})
    d = await engine.claim(tasks["d"]["id"], *worker)
    assert d
    await engine.finish(d, {})
    assert (await engine.workflow(workflow_id))["status"] == "succeeded"


async def test_expired_lease_fences_old_worker(engine):
    old, new = await register(engine, "old"), await register(engine, "new")
    task = await submit_task(engine)
    claim = await engine.claim(task["id"], *old)
    async with engine.db.session.begin() as session:
        await session.execute(
            update(Task)
            .where(Task.id == task["id"])
            .values(lease_until=func.now() - text("interval '1 second'"))
        )
    assert await engine.finish(claim, {"stale": True}) is False
    assert await engine.recover() == 1
    await asyncio.sleep(0.05)
    replacement = await engine.claim(task["id"], *new)
    assert replacement and replacement.fence > claim.fence
    assert await engine.finish(replacement, {"current": True})
    assert await engine.finish(claim, {"stale": True}) is False
    assert await effect_count(engine, task["id"]) == 1


async def test_heartbeat_cannot_resurrect_expired_lease(engine):
    worker = await register(engine)
    task = await submit_task(engine)
    await engine.claim(task["id"], *worker)
    async with engine.db.session.begin() as session:
        await session.execute(
            update(Task)
            .where(Task.id == task["id"])
            .values(lease_until=func.now() - text("interval '1 second'"))
        )
    await engine.heartbeat(*worker)
    assert await engine.recover() == 1


async def test_restarted_identity_cannot_renew_old_attempt(engine):
    old = await register(engine, "same-id")
    task = await submit_task(engine)
    await engine.claim(task["id"], *old)
    await register(engine, "same-id")
    assert await engine.heartbeat(*old) is False


async def test_retry_budget_dlq_and_replay_unblocks_descendants(engine):
    worker = await register(engine)
    spec = WorkflowSpec(
        tasks=[
            TaskSpec(name="a", max_attempts=2),
            TaskSpec(name="b", depends_on=["a"]),
            TaskSpec(name="c", depends_on=["b"]),
        ]
    )
    workflow_id, _ = await engine.submit(spec, "dlq")
    a = (await engine.workflow(workflow_id))["tasks"][0]
    first = await engine.claim(a["id"], *worker)
    await engine.finish(first, error="provider temporarily unavailable")
    assert await engine.claim(a["id"], *worker) is None
    await asyncio.sleep(0.05)
    second = await engine.claim(a["id"], *worker)
    await engine.finish(second, error="provider unavailable")
    data = await engine.workflow(workflow_id)
    assert data["status"] == "failed"
    assert sorted(t["status"] for t in data["tasks"]) == ["cancelled", "cancelled", "dead"]
    await engine.retry_dead(a["id"])
    replay = await engine.claim(a["id"], *worker)
    assert replay.attempt == 3 and replay.fence == 3
    await engine.finish(replay, {})
    for name in ("b", "c"):
        data = await engine.workflow(workflow_id)
        task = next(t for t in data["tasks"] if t["name"] == name)
        await engine.finish(await engine.claim(task["id"], *worker), {})
    assert (await engine.workflow(workflow_id))["status"] == "succeeded"
    assert await effect_count(engine, a["id"]) == 1
    with pytest.raises(StateConflict):
        await engine.retry_dead(a["id"])


async def test_crashes_exhaust_retry_budget(engine):
    worker = await register(engine)
    task = await submit_task(engine, single(max_attempts=1))
    await engine.claim(task["id"], *worker)
    async with engine.db.session.begin() as session:
        await session.execute(
            update(Task)
            .where(Task.id == task["id"])
            .values(lease_until=func.now() - text("interval '1 second'"))
        )
    await engine.recover()
    data = await engine.workflow(task["workflow_id"])
    assert data["tasks"][0]["status"] == "dead"
    async with engine.db.session() as session:
        assert (
            await session.scalar(
                select(func.count()).select_from(Event).where(Event.kind == "task.recovered")
            )
            == 1
        )
