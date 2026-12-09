import re
from typing import Annotated

from pydantic import Field, PostgresDsn, RedisDsn, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# Numeric loopback suppresses DNS entirely. Exact literal URLs also prevent path,
# query, userinfo, port and scheme substitutions at dispatch.
DEMO_URL = re.compile(r"http://127\.0\.0\.1:([1-9][0-9]{3,4})(/[a-zA-Z0-9_-]+)+")


def valid_demo_url(url: str) -> bool:
    match = DEMO_URL.fullmatch(url)
    return match is not None and 1024 <= int(match[1]) <= 65535


class Settings(BaseSettings):
    model_config = SettingsConfigDict(hide_input_in_errors=True, env_ignore_empty=True)

    database_url: PostgresDsn
    redis_url: RedisDsn
    health_timeout_seconds: Annotated[float, Field(gt=0, le=10)] = 2

    admin_api_key: SecretStr | None = None
    environment: str = "production"
    development_endpoint_hosts: set[str] = Field(default_factory=set)

    signing_master_key: SecretStr | None = None
    delivery_demo_mode: bool = False
    delivery_demo_urls: set[str] = Field(default_factory=set)

    @model_validator(mode="after")
    def validate_security_settings(self) -> "Settings":
        if self.admin_api_key and len(self.admin_api_key.get_secret_value()) < 32:
            raise ValueError("ADMIN_API_KEY must contain at least 32 characters")
        if self.development_endpoint_hosts and self.environment not in {"development", "test"}:
            raise ValueError("Local endpoint exceptions require a development or test environment")
        self.development_endpoint_hosts = {host.lower() for host in self.development_endpoint_hosts}
        if self.delivery_demo_mode or self.delivery_demo_urls:
            if self.environment not in {"development", "test"} or not self.delivery_demo_mode:
                raise ValueError("Demo delivery requires explicit development or test mode")
            if not self.delivery_demo_urls or not all(map(valid_demo_url, self.delivery_demo_urls)):
                raise ValueError("Configure exact demo URLs on 127.0.0.1 using high ports")
        return self

    @field_validator("database_url")
    @classmethod
    def require_asyncpg(cls, url: PostgresDsn) -> PostgresDsn:
        if url.scheme != "postgresql+asyncpg" or len(url.hosts()) != 1:
            raise ValueError("DATABASE_URL must target one PostgreSQL host using asyncpg")
        return url
