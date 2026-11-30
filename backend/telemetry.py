import asyncio
import logging
from datetime import timedelta

from sqlalchemy import func, select

from backend.engine import Engine, task_view
from backend.models import Event, Task, Worker, Workflow

log = logging.getLogger(__name__)


async def snapshot(engine: Engine) -> dict:
    async with engine.db.session() as session:
        now = await session.scalar(select(func.clock_timestamp()))
        counts = dict(
            (await session.execute(select(Task.status, func.count()).group_by(Task.status))).all()
        )
        samples = (
            await session.execute(
                select(
                    func.count(),
                    func.percentile_cont(0.50).within_group(Task.duration_ms),
                    func.percentile_cont(0.95).within_group(Task.duration_ms),
                    func.percentile_cont(0.99).within_group(Task.duration_ms),
                ).where(Task.status == "succeeded", Task.finished_at > now - timedelta(minutes=5))
            )
        ).one()
        recent = await session.scalar(
            select(func.count())
            .select_from(Task)
            .where(Task.status == "succeeded", Task.finished_at > now - timedelta(seconds=60))
        )
        recoveries = await session.scalar(
            select(func.count()).select_from(Event).where(Event.kind == "task.recovered")
        )
        busy = dict(
            (
                await session.execute(
                    select(Task.worker_id, func.count())
                    .where(Task.status == "running")
                    .group_by(Task.worker_id)
                )
            ).all()
        )
        workers = list(await session.scalars(select(Worker).order_by(Worker.id).limit(100)))
        workflows = list(
            await session.scalars(select(Workflow).order_by(Workflow.created_at.desc()).limit(30))
        )
        events = list(await session.scalars(select(Event).order_by(Event.id.desc()).limit(60)))
        dead = list(
            await session.scalars(
                select(Task)
                .where(Task.status == "dead")
                .order_by(Task.finished_at.desc())
                .limit(50)
            )
        )
        return {
            "at": now,
            "chaos_enabled": engine.settings.enable_chaos,
            "metrics": {
                "counts": counts,
                "total": sum(counts.values()),
                "queue_depth": counts.get("queued", 0) + counts.get("retrying", 0),
                "redis_queue_depth": await engine.broker.redis.zcard(engine.broker.key),
                "throughput_per_second": round(recent / 60, 2),
                "recoveries": recoveries,
                "latency": {
                    "window_seconds": 300,
                    "samples": samples[0],
                    "p50": samples[1],
                    "p95": samples[2],
                    "p99": samples[3],
                },
            },
            "workers": [
                {
                    "id": w.id,
                    "session": w.session,
                    "heartbeat_at": w.heartbeat_at,
                    "heartbeat_age_ms": max(0, (now - w.heartbeat_at).total_seconds() * 1000),
                    "status": w.status
                    if (now - w.heartbeat_at).total_seconds() < engine.settings.lease_seconds
                    else "offline",
                    "active_tasks": busy.get(w.id, 0),
                    "concurrency": w.concurrency,
                }
                for w in workers
            ],
            "workflows": [
                {"id": w.id, "name": w.name, "status": w.status, "created_at": w.created_at}
                for w in workflows
            ],
            "events": [
                {
                    "id": e.id,
                    "at": e.at,
                    "kind": e.kind,
                    "workflow_id": e.workflow_id,
                    "task_id": e.task_id,
                    "detail": e.detail,
                }
                for e in events
            ],
            "dlq": [task_view(t) for t in dead],
        }


async def refresh_telemetry(app, engine: Engine):
    while True:
        try:
            app.state.snapshot = await snapshot(engine)
            app.state.telemetry_error = False
        except Exception:
            app.state.telemetry_error = True
            log.exception("telemetry refresh failed")
        await asyncio.sleep(0.75)
