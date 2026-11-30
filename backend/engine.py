import hashlib
import logging
from dataclasses import dataclass
from datetime import timedelta
from uuid import uuid4

from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert

from backend.broker import Broker
from backend.config import Settings
from backend.db import Database
from backend.models import Effect, Event, Outbox, Task, Worker, Workflow
from backend.schemas import WorkflowSpec

log = logging.getLogger(__name__)
TERMINAL = {"succeeded", "dead", "cancelled"}


class IdempotencyConflict(ValueError):
    pass


class StateConflict(ValueError):
    pass


@dataclass(frozen=True)
class Claim:
    task_id: str
    workflow_id: str
    worker_session: str
    fence: int
    attempt: int
    handler: str
    spec: dict


def retry_delay(attempt: int, base: float, cap: float, task_id: str = "") -> float:
    # Stable jitter makes retries reproducible while spreading a failed batch.
    sample = int(hashlib.sha256(f"{task_id}:{attempt}".encode()).hexdigest()[:8], 16)
    jitter = 0.8 + sample / 0xFFFFFFFF * 0.4
    return min(cap, base * 2 ** min(max(attempt - 1, 0), 30) * jitter)


class Engine:
    def __init__(self, settings: Settings, db: Database, broker: Broker):
        self.settings, self.db, self.broker = settings, db, broker

    @staticmethod
    def event(db_session, kind, task=None, workflow_id=None, **detail):
        db_session.add(
            Event(
                kind=kind,
                task_id=task.id if task else None,
                workflow_id=task.workflow_id if task else workflow_id,
                detail={"task_name": task.name, **detail} if task else detail,
            )
        )

    async def submit(self, spec: WorkflowSpec, key: str) -> tuple[str, bool]:
        if not key or len(key) > 200:
            raise ValueError("idempotency key must contain 1 to 200 characters")
        async with self.db.session.begin() as session:
            workflow_id = str(uuid4())
            inserted = await session.scalar(
                insert(Workflow)
                .values(
                    id=workflow_id,
                    idempotency_key=key,
                    fingerprint=spec.fingerprint(),
                    name=spec.name,
                )
                .on_conflict_do_nothing(index_elements=[Workflow.idempotency_key])
                .returning(Workflow.id)
            )
            if not inserted:
                existing = (
                    await session.scalars(select(Workflow).where(Workflow.idempotency_key == key))
                ).one()
                if existing.fingerprint != spec.fingerprint():
                    raise IdempotencyConflict("key already used for a different workflow")
                return existing.id, False
            now = await session.scalar(select(func.clock_timestamp()))
            tasks = [
                Task(
                    id=str(uuid4()),
                    workflow_id=workflow_id,
                    name=t.name,
                    handler=t.handler,
                    spec=t.model_dump(),
                    depends_on=t.depends_on,
                    status="blocked" if t.depends_on else "queued",
                    max_attempts=t.max_attempts,
                    available_at=now,
                )
                for t in spec.tasks
            ]
            session.add_all(tasks)
            await session.flush()
            session.add_all(
                [Outbox(task_id=t.id, available_at=now) for t in tasks if t.status == "queued"]
            )
            self.event(
                session,
                "workflow.submitted",
                workflow_id=workflow_id,
                name=spec.name,
                task_count=len(tasks),
            )
            return workflow_id, True

    async def register_worker(self, worker_id: str, worker_session: str):
        async with self.db.session.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            values = dict(
                id=worker_id,
                session=worker_session,
                heartbeat_at=now,
                started_at=now,
                concurrency=self.settings.worker_concurrency,
                status="online",
            )
            await session.execute(
                insert(Worker)
                .values(**values)
                .on_conflict_do_update(
                    index_elements=[Worker.id], set_={k: v for k, v in values.items() if k != "id"}
                )
            )
            self.event(session, "worker.online", worker_id=worker_id, session=worker_session)

    async def heartbeat(self, worker_id: str, worker_session: str) -> bool:
        async with self.db.session.begin() as session:
            now = await session.scalar(select(func.clock_timestamp()))
            live = await session.scalar(
                update(Worker)
                .where(
                    Worker.id == worker_id,
                    Worker.session == worker_session,
                    Worker.status == "online",
                )
                .values(heartbeat_at=now)
                .returning(Worker.id)
            )
            if not live:
                return False
            tasks = list(
                await session.scalars(
                    select(Task)
                    .where(
                        Task.status == "running",
                        Task.worker_id == worker_id,
                        Task.worker_session == worker_session,
                    )
                    .with_for_update(skip_locked=True)
                )
            )
            # Re-read time after acquiring locks; a delayed heartbeat never resurrects a lease.
            renewed_at = await session.scalar(select(func.clock_timestamp()))
            for task in tasks:
                if task.lease_until > renewed_at:
                    task.lease_until = renewed_at + timedelta(seconds=self.settings.lease_seconds)
            return True

    async def unregister_worker(self, worker_id: str, worker_session: str):
        async with self.db.session.begin() as session:
            await session.execute(
                update(Worker)
                .where(Worker.id == worker_id, Worker.session == worker_session)
                .values(status="stopped")
            )

    async def claim(self, task_id: str, worker_id: str, worker_session: str) -> Claim | None:
        async with self.db.session.begin() as session:
            task = await session.scalar(
                select(Task).where(Task.id == task_id).with_for_update(skip_locked=True)
            )
            now = await session.scalar(select(func.clock_timestamp()))
            if not task or task.status not in {"queued", "retrying"} or task.available_at > now:
                return None
            live = await session.scalar(
                select(Worker.id).where(
                    Worker.id == worker_id,
                    Worker.session == worker_session,
                    Worker.status == "online",
                    Worker.heartbeat_at > now - timedelta(seconds=self.settings.lease_seconds),
                )
            )
            if not live:
                return None
            task.status, task.worker_id, task.worker_session = "running", worker_id, worker_session
            task.attempt += 1
            task.fence += 1
            task.lease_until = now + timedelta(seconds=self.settings.lease_seconds)
            task.started_at, task.finished_at, task.error = now, None, None
            self.event(
                session,
                "task.running",
                task,
                worker_id=worker_id,
                attempt=task.attempt,
                fence=task.fence,
            )
            return Claim(
                task.id,
                task.workflow_id,
                worker_session,
                task.fence,
                task.attempt,
                task.handler,
                task.spec,
            )

    async def _enqueue(self, session, task):
        await session.execute(
            insert(Outbox)
            .values(task_id=task.id, available_at=task.available_at)
            .on_conflict_do_update(
                index_elements=[Outbox.task_id], set_={"available_at": task.available_at}
            )
        )

    async def _advance(self, session, workflow, now):
        await session.flush()
        tasks = list(await session.scalars(select(Task).where(Task.workflow_id == workflow.id)))
        by_name = {t.name: t for t in tasks}
        changed = True
        while changed:
            changed = False
            for task in tasks:
                if task.status != "blocked":
                    continue
                parents = [by_name[name] for name in task.depends_on]
                if any(p.status in {"dead", "cancelled"} for p in parents):
                    task.status, task.finished_at = "cancelled", now
                    self.event(session, "task.cancelled", task, reason="dependency failed")
                    changed = True
                elif all(p.status == "succeeded" for p in parents):
                    task.status, task.available_at = "queued", now
                    await self._enqueue(session, task)
                    self.event(session, "task.queued", task)
                    changed = True
        if all(t.status in TERMINAL for t in tasks):
            workflow.status = (
                "succeeded" if all(t.status == "succeeded" for t in tasks) else "failed"
            )
            workflow.finished_at = now
            self.event(session, f"workflow.{workflow.status}", workflow_id=workflow.id)

    async def _fail(self, session, task, now, error: str):
        task.error, task.lease_until = error[:2000], None
        if task.attempt >= task.max_attempts:
            task.status, task.finished_at = "dead", now
            self.event(session, "task.dead", task, error=task.error, attempt=task.attempt)
        else:
            delay = retry_delay(
                task.attempt,
                self.settings.retry_base_seconds,
                self.settings.retry_cap_seconds,
                task.id,
            )
            task.status, task.available_at = "retrying", now + timedelta(seconds=delay)
            await self._enqueue(session, task)
            self.event(
                session,
                "task.retrying",
                task,
                delay_ms=round(delay * 1000, 2),
                error=task.error,
                attempt=task.attempt,
            )

    async def finish(
        self, claim: Claim, result: dict | None = None, error: str | None = None
    ) -> bool:
        async with self.db.session.begin() as session:
            workflow = await session.scalar(
                select(Workflow).where(Workflow.id == claim.workflow_id).with_for_update()
            )
            task = await session.scalar(
                select(Task).where(Task.id == claim.task_id).with_for_update()
            )
            now = await session.scalar(select(func.clock_timestamp()))
            if (
                not task
                or task.status != "running"
                or task.fence != claim.fence
                or task.worker_session != claim.worker_session
                or task.lease_until <= now
            ):
                log.warning(
                    "fenced completion rejected task=%s fence=%s", claim.task_id, claim.fence
                )
                return False
            if error is not None:
                await self._fail(session, task, now, error)
            else:
                # The unique ledger entry and task transition share this transaction.
                session.add(Effect(task_id=task.id, kind=task.handler, value=result or {}))
                task.result, task.status, task.finished_at = result or {}, "succeeded", now
                task.lease_until = None
                task.duration_ms = (now - task.started_at).total_seconds() * 1000
                self.event(
                    session,
                    "task.succeeded",
                    task,
                    worker_id=task.worker_id,
                    attempt=task.attempt,
                    fence=task.fence,
                    duration_ms=task.duration_ms,
                )
            await self._advance(session, workflow, now)
            return True

    async def recover(self) -> int:
        async with self.db.session() as session:
            victims = list(
                (
                    await session.execute(
                        select(Task.id, Task.workflow_id)
                        .where(Task.status == "running", Task.lease_until < func.clock_timestamp())
                        .limit(200)
                    )
                ).all()
            )
        count = 0
        for task_id, workflow_id in victims:
            async with self.db.session.begin() as session:
                workflow = await session.scalar(
                    select(Workflow).where(Workflow.id == workflow_id).with_for_update()
                )
                task = await session.scalar(
                    select(Task).where(Task.id == task_id).with_for_update()
                )
                now = await session.scalar(select(func.clock_timestamp()))
                if task.status != "running" or task.lease_until > now:
                    continue
                self.event(
                    session,
                    "task.recovered",
                    task,
                    previous_worker=task.worker_id,
                    fence=task.fence,
                    overdue_ms=(now - task.lease_until).total_seconds() * 1000,
                )
                await self._fail(session, task, now, "worker lease expired")
                await self._advance(session, workflow, now)
                count += 1
        return count

    async def dispatch_outbox(self) -> int:
        async with self.db.session.begin() as session:
            rows = list(
                await session.scalars(
                    select(Outbox)
                    .order_by(Outbox.available_at)
                    .limit(500)
                    .with_for_update(skip_locked=True)
                )
            )
            now = await session.scalar(select(func.clock_timestamp()))
            await self.broker.enqueue(
                {r.task_id: r.available_at.timestamp() for r in rows}, now.timestamp()
            )
            if rows:
                await session.execute(
                    delete(Outbox).where(Outbox.task_id.in_([r.task_id for r in rows]))
                )
            return len(rows)

    async def reconcile(self) -> int:
        # Repair loss after Redis pop/before SQL claim, and after Redis data loss.
        async with self.db.session.begin() as session:
            rows = list(
                (
                    await session.execute(
                        select(Task.id, Task.available_at)
                        .where(Task.status.in_(["queued", "retrying"]))
                        .order_by(Task.available_at)
                        .limit(5000)
                    )
                ).all()
            )
            if rows:
                await session.execute(
                    insert(Outbox)
                    .values([{"task_id": row.id, "available_at": row.available_at} for row in rows])
                    .on_conflict_do_nothing(index_elements=[Outbox.task_id])
                )
            return len(rows)

    async def retry_dead(self, task_id: str) -> str:
        async with self.db.session.begin() as session:
            workflow_id = await session.scalar(select(Task.workflow_id).where(Task.id == task_id))
            if not workflow_id:
                raise KeyError(task_id)
            workflow = await session.scalar(
                select(Workflow).where(Workflow.id == workflow_id).with_for_update()
            )
            task = await session.scalar(select(Task).where(Task.id == task_id).with_for_update())
            if task.status != "dead":
                raise StateConflict("only dead-letter tasks can be retried")
            now = await session.scalar(select(func.clock_timestamp()))
            task.status, task.available_at, task.finished_at = "queued", now, None
            task.max_attempts = task.attempt + task.spec["max_attempts"]
            task.error = None
            workflow.status, workflow.finished_at = "running", None
            await session.execute(
                update(Task)
                .where(Task.workflow_id == workflow_id, Task.status == "cancelled")
                .values(status="blocked", finished_at=None)
            )
            await self._enqueue(session, task)
            self.event(session, "task.replayed", task, new_max_attempts=task.max_attempts)
            await self._advance(session, workflow, now)
            return workflow_id

    async def workflow(self, workflow_id: str) -> dict | None:
        async with self.db.session() as session:
            workflow = await session.get(Workflow, workflow_id)
            if not workflow:
                return None
            tasks = list(await session.scalars(select(Task).where(Task.workflow_id == workflow_id)))
            return {
                "id": workflow.id,
                "name": workflow.name,
                "status": workflow.status,
                "created_at": workflow.created_at,
                "finished_at": workflow.finished_at,
                "tasks": [task_view(t) for t in tasks],
            }


def task_view(task: Task) -> dict:
    return {
        "id": task.id,
        "workflow_id": task.workflow_id,
        "name": task.name,
        "handler": task.handler,
        "status": task.status,
        "depends_on": task.depends_on,
        "attempt": task.attempt,
        "max_attempts": task.max_attempts,
        "fence": task.fence,
        "worker_id": task.worker_id,
        "lease_until": task.lease_until,
        "available_at": task.available_at,
        "started_at": task.started_at,
        "finished_at": task.finished_at,
        "duration_ms": task.duration_ms,
        "result": task.result,
        "error": task.error,
    }
