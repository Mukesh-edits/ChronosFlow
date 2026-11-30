import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from backend.broker import Broker
from backend.config import Settings
from backend.db import Database
from backend.engine import Engine

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
async def engine():
    url = os.environ.get("CF_TEST_DATABASE_URL")
    redis_url = os.environ.get("CF_TEST_REDIS_URL")
    if not url or not redis_url:
        pytest.fail(
            "Integration tests require CF_TEST_DATABASE_URL and CF_TEST_REDIS_URL. "
            "Use docker compose --profile test run --build --rm tests."
        )
    schema = f"test_{uuid4().hex}"
    admin = create_async_engine(url)
    async with admin.begin() as connection:
        await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    settings = Settings(
        database_url=url,
        redis_url=redis_url,
        database_schema=schema,
        namespace=schema,
        lease_seconds=1.2,
        heartbeat_seconds=0.2,
        retry_base_seconds=0.03,
        retry_cap_seconds=0.1,
        reconcile_seconds=0.3,
        coordinator_seconds=0.03,
        worker_concurrency=2,
        enable_chaos=True,
        api_token="",
        _env_file=None,
    )
    db, broker = Database(settings), Broker(settings)
    await db.migrate()
    await broker.redis.ping()
    instance = Engine(settings, db, broker)
    try:
        yield instance
    finally:
        async for key in broker.redis.scan_iter(match=f"{schema}:*"):
            await broker.redis.delete(key)
        await broker.close()
        await db.close()
        async with admin.begin() as connection:
            await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        await admin.dispose()


@pytest.fixture
def worker_factory(engine, tmp_path):
    processes, logs = [], []

    def launch(worker_id):
        env = os.environ.copy()
        env.update(
            {f"CF_{key.upper()}": str(value) for key, value in engine.settings.model_dump().items()}
        )
        env.update(CF_WORKER_ID=worker_id, PYTHONPATH=str(ROOT))
        log = (tmp_path / f"{worker_id}.log").open("w", encoding="utf-8")
        logs.append(log)
        process = subprocess.Popen(
            [sys.executable, "-m", "backend.worker"],
            cwd=ROOT,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        processes.append(process)
        return process

    yield launch
    for process in processes:
        if process.poll() is None:
            process.terminate()
    for process in processes:
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
    for log in logs:
        log.close()


async def eventually(predicate, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = await predicate()
        if result:
            return result
        await asyncio.sleep(0.03)
    raise AssertionError(f"condition did not become true within {timeout}s")
