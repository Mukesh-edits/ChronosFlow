import asyncio
import logging
import os
import signal
from uuid import uuid4

from backend.broker import Broker
from backend.config import Settings
from backend.db import Database
from backend.engine import Engine
from backend.handlers import execute
from backend.logging_config import configure_logging

log = logging.getLogger(__name__)


class WorkerRuntime:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.db, self.broker = Database(settings), Broker(settings)
        self.engine = Engine(settings, self.db, self.broker)
        self.session = str(uuid4())
        self.stopping = asyncio.Event()

    async def heartbeat_loop(self):
        while not self.stopping.is_set():
            try:
                if self.settings.enable_chaos and await self.broker.redis.get(
                    self.broker.crash_key(self.settings.worker_id, self.session)
                ):
                    log.critical(
                        "chaos hard exit worker=%s session=%s",
                        self.settings.worker_id,
                        self.session,
                    )
                    os._exit(137)
                if not await self.engine.heartbeat(self.settings.worker_id, self.session):
                    log.error("worker identity superseded; stopping")
                    self.stopping.set()
                    return
            except Exception:
                log.exception("heartbeat failed; expired leases cannot be renewed")
            await asyncio.sleep(self.settings.heartbeat_seconds)

    async def slot(self):
        while not self.stopping.is_set():
            try:
                task_id = await self.broker.pop()
                if not task_id:
                    await asyncio.sleep(0.05)
                    continue
                claim = await self.engine.claim(task_id, self.settings.worker_id, self.session)
                if not claim:
                    continue
                try:
                    result = await asyncio.wait_for(execute(claim), timeout=65)
                except Exception as exc:
                    await self.engine.finish(claim, error=f"{type(exc).__name__}: {exc}")
                else:
                    await self.engine.finish(claim, result=result)
            except Exception:
                log.exception("worker slot failed; lease/reconciliation will recover task")
                await asyncio.sleep(0.25)

    async def run(self):
        await self.db.migrate()
        await self.engine.register_worker(self.settings.worker_id, self.session)
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, self.stopping.set)
            except NotImplementedError:
                signal.signal(sig, lambda *_: loop.call_soon_threadsafe(self.stopping.set))
        tasks = [asyncio.create_task(self.heartbeat_loop())]
        tasks += [asyncio.create_task(self.slot()) for _ in range(self.settings.worker_concurrency)]
        log.info(
            "worker ready id=%s session=%s slots=%s",
            self.settings.worker_id,
            self.session,
            self.settings.worker_concurrency,
        )
        try:
            await self.stopping.wait()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            try:
                await self.engine.unregister_worker(self.settings.worker_id, self.session)
            finally:
                await self.broker.close()
                await self.db.close()


if __name__ == "__main__":
    configure_logging()
    asyncio.run(WorkerRuntime(Settings()).run())
