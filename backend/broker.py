from redis.asyncio import Redis

from backend.config import Settings

POP_DUE = """
local now = redis.call('TIME')
local stamp = tonumber(now[1]) + tonumber(now[2]) / 1000000
local items = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', stamp, 'LIMIT', 0, 1)
if #items == 0 then return nil end
redis.call('ZREM', KEYS[1], items[1])
return items[1]
"""


class Broker:
    def __init__(self, settings: Settings):
        self.redis = Redis.from_url(
            settings.redis_url, decode_responses=True, socket_connect_timeout=2, socket_timeout=3
        )
        self.key = f"{settings.namespace}:ready"
        self.prefix = settings.namespace

    async def pop(self) -> str | None:
        return await self.redis.eval(POP_DUE, 1, self.key)

    async def enqueue(self, tasks: dict[str, float], database_now: float):
        if tasks:
            seconds, micros = await self.redis.time()
            redis_now = seconds + micros / 1_000_000
            # Translate relative delays, never compare clocks from different machines.
            scores = {task: redis_now + max(0, due - database_now) for task, due in tasks.items()}
            await self.redis.zadd(self.key, scores)

    def crash_key(self, worker_id: str, session: str) -> str:
        return f"{self.prefix}:crash:{worker_id}:{session}"

    async def close(self):
        await self.redis.aclose()
