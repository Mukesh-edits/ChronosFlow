from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="CF_", env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://chronos:chronos@127.0.0.1:5432/chronos"
    redis_url: str = "redis://127.0.0.1:6379/0"
    namespace: str = "chronos"
    database_schema: str = Field(default="public", pattern=r"^[a-z][a-z0-9_]{0,62}$")
    worker_id: str = "worker-local"
    worker_concurrency: int = Field(default=4, ge=1, le=32)
    lease_seconds: float = Field(default=5, ge=0.5, le=300)
    heartbeat_seconds: float = Field(default=1, ge=0.1)
    coordinator_seconds: float = Field(default=0.2, ge=0.02)
    reconcile_seconds: float = Field(default=5, ge=0.1)
    retry_base_seconds: float = Field(default=0.5, ge=0.01)
    retry_cap_seconds: float = Field(default=30, ge=0.01)
    enable_chaos: bool = False
    api_token: str = ""

    @model_validator(mode="after")
    def lease_safety(self):
        if self.heartbeat_seconds * 2 >= self.lease_seconds:
            raise ValueError("lease_seconds must exceed twice heartbeat_seconds")
        if not self.database_url.startswith("postgresql+asyncpg://"):
            raise ValueError("ChronosFlow requires PostgreSQL through asyncpg")
        return self
