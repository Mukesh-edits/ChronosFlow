import asyncio
import hmac
import json
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated
from uuid import uuid4

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from sqlalchemy import func, select, text

from backend.broker import Broker
from backend.config import Settings
from backend.coordinator import coordinate
from backend.db import Database
from backend.engine import Engine, IdempotencyConflict, StateConflict, task_view
from backend.models import Effect, Event, Task, Worker, Workflow
from backend.schemas import WorkflowBatch, WorkflowSpec, demo_workflow
from backend.telemetry import refresh_telemetry, snapshot


class BodyLimitMiddleware:
    def __init__(self, app, limit=2 * 1024 * 1024):
        self.app, self.limit = app, limit

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["method"] not in {"POST", "PUT", "PATCH"}:
            return await self.app(scope, receive, send)
        chunks, size = [], 0
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            size += len(message.get("body", b""))
            if size > self.limit:
                await send(
                    {
                        "type": "http.response.start",
                        "status": 413,
                        "headers": [(b"content-type", b"application/json")],
                    }
                )
                await send({"type": "http.response.body", "body": b'{"detail":"body too large"}'})
                return
            chunks.append(message.get("body", b""))
            if not message.get("more_body", False):
                break
        consumed = False

        async def replay():
            nonlocal consumed
            if not consumed:
                consumed = True
                return {"type": "http.request", "body": b"".join(chunks), "more_body": False}
            return await receive()

        await self.app(scope, replay, send)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(app):
        db, broker = Database(settings), Broker(settings)
        await db.migrate()
        engine = Engine(settings, db, broker)
        app.state.engine = engine
        app.state.snapshot = await snapshot(engine)
        app.state.telemetry_error = False
        tasks = [
            asyncio.create_task(coordinate(engine)),
            asyncio.create_task(refresh_telemetry(app, engine)),
        ]
        try:
            yield
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await broker.close()
            await db.close()

    app = FastAPI(
        title="ChronosFlow",
        version="1.0.0",
        lifespan=lifespan,
        description="Durable DAGs, fenced task leases, and live recovery telemetry.",
    )
    app.add_middleware(BodyLimitMiddleware)

    async def authorize(request: Request, authorization: Annotated[str | None, Header()] = None):
        if settings.api_token and not hmac.compare_digest(
            authorization or "", f"Bearer {settings.api_token}"
        ):
            raise HTTPException(
                401, "valid bearer token required", headers={"WWW-Authenticate": "Bearer"}
            )
        if request.method == "POST" and request.headers.get("origin"):
            from urllib.parse import urlsplit

            if urlsplit(request.headers["origin"]).netloc != request.headers.get("host"):
                raise HTTPException(403, "cross-origin mutations are disabled")

    auth = [Depends(authorize)]

    @app.get("/health/live")
    async def live():
        return {"status": "alive"}

    @app.get("/health/ready")
    async def ready(request: Request):
        engine = request.app.state.engine
        try:
            async with engine.db.session() as session:
                await session.execute(text("SELECT 1"))
            await engine.broker.redis.ping()
        except Exception as exc:
            raise HTTPException(503, "database or broker unavailable") from exc
        return {"status": "ready"}

    @app.post("/api/workflows", dependencies=auth)
    async def submit(
        spec: WorkflowSpec,
        request: Request,
        response: Response,
        idempotency_key: Annotated[str, Header(min_length=1, max_length=200)],
    ):
        try:
            workflow_id, created = await request.app.state.engine.submit(spec, idempotency_key)
        except IdempotencyConflict as exc:
            raise HTTPException(409, str(exc)) from exc
        response.status_code = 201 if created else 200
        return {"id": workflow_id, "created": created}

    @app.post("/api/demo", dependencies=auth, status_code=201)
    async def demo(request: Request, failing: bool = False):
        workflow_id, _ = await request.app.state.engine.submit(demo_workflow(failing), str(uuid4()))
        return {"id": workflow_id}

    @app.get("/api/workflows/{workflow_id}", dependencies=auth)
    async def workflow(workflow_id: str, request: Request):
        data = await request.app.state.engine.workflow(workflow_id)
        if not data:
            raise HTTPException(404, "workflow not found")
        return data

    @app.get("/api/snapshot", dependencies=auth)
    async def current_snapshot(request: Request):
        if request.app.state.telemetry_error:
            raise HTTPException(503, "telemetry is temporarily unavailable")
        return request.app.state.snapshot

    @app.post("/api/workflow-status", dependencies=auth)
    async def workflow_status(batch: WorkflowBatch, request: Request):
        async with request.app.state.engine.db.session() as session:
            rows = await session.execute(
                select(
                    Workflow.id,
                    Workflow.status,
                    Workflow.created_at,
                    Workflow.finished_at,
                    func.count(Task.id).label("task_count"),
                    func.count(Effect.task_id).label("committed_effects"),
                    func.sum(Task.duration_ms).label("sum_task_execution_ms"),
                    func.max(Task.attempt).label("max_attempt"),
                )
                .outerjoin(Task, Task.workflow_id == Workflow.id)
                .outerjoin(Effect, Effect.task_id == Task.id)
                .where(Workflow.id.in_([str(item) for item in batch.ids]))
                .group_by(Workflow.id)
            )
            return [dict(row) for row in rows.mappings()]

    @app.get("/api/events", dependencies=auth)
    async def events(request: Request):
        async def stream():
            while not await request.is_disconnected():
                if request.app.state.telemetry_error:
                    yield 'event: degraded\ndata: {"status":"telemetry unavailable"}\n\n'
                else:
                    data = json.dumps(
                        jsonable_encoder(request.app.state.snapshot), separators=(",", ":")
                    )
                    yield f"event: snapshot\ndata: {data}\n\n"
                await asyncio.sleep(1)

        return StreamingResponse(
            stream(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )

    @app.get("/api/dlq", dependencies=auth)
    async def dlq(
        request: Request, limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0)
    ):
        async with request.app.state.engine.db.session() as session:
            tasks = await session.scalars(
                select(Task)
                .where(Task.status == "dead")
                .order_by(Task.finished_at, Task.id)
                .offset(offset)
                .limit(limit)
            )
            return [task_view(t) for t in tasks]

    @app.post("/api/dlq/{task_id}/retry", dependencies=auth)
    async def retry(task_id: str, request: Request):
        try:
            workflow_id = await request.app.state.engine.retry_dead(task_id)
        except KeyError as exc:
            raise HTTPException(404, "task not found") from exc
        except StateConflict as exc:
            raise HTTPException(409, str(exc)) from exc
        return {"workflow_id": workflow_id, "status": "queued"}

    @app.post("/api/chaos/kill-worker/{worker_id}", dependencies=auth, status_code=202)
    async def crash(worker_id: str, request: Request):
        if not settings.enable_chaos:
            raise HTTPException(403, "chaos is disabled; set CF_ENABLE_CHAOS=true for a demo")
        engine = request.app.state.engine
        async with engine.db.session.begin() as session:
            worker = await session.get(Worker, worker_id)
            now = await session.scalar(select(func.clock_timestamp()))
            if (
                not worker
                or worker.status != "online"
                or (now - worker.heartbeat_at).total_seconds() >= settings.lease_seconds
            ):
                raise HTTPException(404, "live worker not found")
            await engine.broker.redis.set(
                engine.broker.crash_key(worker.id, worker.session), "kill", ex=30
            )
            session.add(
                Event(
                    kind="worker.crash_requested",
                    detail={"worker_id": worker_id, "session": worker.session},
                )
            )
            return {"worker_id": worker_id, "session": worker.session, "status": "crash_requested"}

    dashboard = Path(__file__).resolve().parent.parent / "dashboard"
    app.mount("/assets", StaticFiles(directory=dashboard), name="assets")

    @app.get("/", include_in_schema=False)
    async def index():
        return FileResponse(
            dashboard / "index.html",
            headers={
                "Content-Security-Policy": (
                    "default-src 'self'; style-src 'self'; script-src 'self'; "
                    "connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'"
                ),
                "X-Content-Type-Options": "nosniff",
                "Referrer-Policy": "no-referrer",
            },
        )

    return app


app = create_app()
