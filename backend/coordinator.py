import asyncio
import logging
import time

from backend.engine import Engine

log = logging.getLogger(__name__)


async def coordinate(engine: Engine):
    reconciled_at = 0.0
    while True:
        try:
            await engine.recover()
            if time.monotonic() - reconciled_at >= engine.settings.reconcile_seconds:
                await engine.reconcile()
                reconciled_at = time.monotonic()
            await engine.dispatch_outbox()
        except Exception:
            log.exception("coordinator tick failed; durable state will be retried")
        await asyncio.sleep(engine.settings.coordinator_seconds)
