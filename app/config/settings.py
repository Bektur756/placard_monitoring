from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")

    app_name: str = "Placard Monitoring"
    app_version: str = "0.1.0"
    debug: bool = False

    database_url: str = Field(
        default="postgresql+psycopg://postgres:postgres@localhost:8432/postgres",
        alias="DATABASE_URL",
    )

    kafka_bootstrap_servers: str = Field(default="localhost:29092", alias="KAFKA_BOOTSTRAP_SERVERS")
    kafka_topic: str = Field(default="ticket.purchases", alias="KAFKA_TOPIC")


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
