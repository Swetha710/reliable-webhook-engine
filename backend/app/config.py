from typing import Annotated

from pydantic import Field, PostgresDsn, RedisDsn, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(hide_input_in_errors=True)

    database_url: PostgresDsn
    redis_url: RedisDsn
    health_timeout_seconds: Annotated[float, Field(gt=0, le=10)] = 2

    @field_validator("database_url")
    @classmethod
    def require_asyncpg(cls, url: PostgresDsn) -> PostgresDsn:
        if url.scheme != "postgresql+asyncpg" or len(url.hosts()) != 1:
            raise ValueError("DATABASE_URL must target one PostgreSQL host using asyncpg")
        return url
