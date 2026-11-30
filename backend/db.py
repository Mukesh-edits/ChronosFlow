from pathlib import Path

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from backend.config import Settings


class Database:
    def __init__(self, settings: Settings):
        self.engine = create_async_engine(
            settings.database_url,
            pool_size=6,
            max_overflow=4,
            pool_pre_ping=True,
            connect_args={
                "command_timeout": 15,
                "server_settings": {
                    "application_name": "chronosflow",
                    "search_path": settings.database_schema,
                },
            },
        )
        self.session = async_sessionmaker(self.engine, expire_on_commit=False)

    async def migrate(self):
        async with self.engine.begin() as conn:
            await conn.execute(text("SELECT pg_advisory_xact_lock(684920117)"))
            await conn.execute(
                text(
                    "CREATE TABLE IF NOT EXISTS schema_versions "
                    "(version varchar(80) PRIMARY KEY, applied_at timestamptz DEFAULT now())"
                )
            )
            for path in sorted((Path(__file__).parent / "migrations").glob("*.sql")):
                exists = await conn.scalar(
                    text("SELECT 1 FROM schema_versions WHERE version=:v"), {"v": path.name}
                )
                if not exists:
                    for statement in path.read_text(encoding="utf-8").split(";"):
                        if statement.strip():
                            await conn.execute(text(statement))
                    await conn.execute(
                        text("INSERT INTO schema_versions(version) VALUES (:v)"), {"v": path.name}
                    )

    async def close(self):
        await self.engine.dispose()
