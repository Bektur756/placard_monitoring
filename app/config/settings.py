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
    kafka_consumer_group_id: str = Field(default="placard-monitoring", alias="KAFKA_CONSUMER_GROUP_ID")
    kafka_consumer_max_records: int = Field(default=10, alias="KAFKA_CONSUMER_MAX_RECORDS")
    kafka_consumer_batch_timeout_ms: int = Field(default=500, alias="KAFKA_CONSUMER_BATCH_TIMEOUT_MS")


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
