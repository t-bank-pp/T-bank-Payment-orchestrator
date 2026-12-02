from functools import lru_cache
from typing import Any, Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError

from payment.routing import ChannelId, ChannelPolicy, Strategy, default_channels


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="PAYMENT_", env_file=".env", extra="ignore")

    database_url: SecretStr
    app_name: str = "Payment service"
    fixed_channel_id: Literal["A", "B", "C"] | None = None
    routing_strategy: Strategy = "cheapest"
    channels: dict[ChannelId, ChannelPolicy] = Field(default_factory=default_channels)
    panel_channel_urls: dict[str, str] = Field(
        default_factory=lambda: {
            "A": "http://127.0.0.1:18080",
            "B": "http://127.0.0.1:18081",
            "C": "http://127.0.0.1:18082",
        }
    )
    recovery_interval: float = Field(default=30, gt=0, le=3600)
    recovery_poll_interval: float = Field(default=1, gt=0, le=60)
    database_connect_timeout: float = Field(default=3, gt=0, le=30)
    kafka_bootstrap_servers: str = Field(default="127.0.0.1:19092", min_length=1)
    publisher_send_timeout: float = Field(default=5, gt=0, le=60)
    publisher_poll_interval: float = Field(default=0.5, gt=0, le=60)
    publisher_retry_interval: float = Field(default=1, gt=0, le=60)
    publisher_shutdown_timeout: float = Field(default=5, gt=0, le=60)
    consumer_group: str = Field(default="payment-results-v1", min_length=1)
    consumer_request_timeout: float = Field(default=5, ge=1, le=60)
    consumer_processing_timeout: float = Field(default=10, gt=0, le=60)
    consumer_poll_interval: float = Field(default=1, gt=0, le=5)
    consumer_retry_interval: float = Field(default=1, gt=0, le=60)
    consumer_shutdown_timeout: float = Field(default=5, gt=0, le=60)

    @field_validator("fixed_channel_id", mode="before")
    @classmethod
    def optional_fixed_channel(cls, value: Any) -> Any:
        return None if value == "" else value

    @field_validator("channels", mode="before")
    @classmethod
    def default_channel_policies(cls, value: Any) -> Any:
        return default_channels() if value is None else value

    @field_validator("channels")
    @classmethod
    def complete_channels(
        cls, value: dict[ChannelId, ChannelPolicy]
    ) -> dict[ChannelId, ChannelPolicy]:
        if set(value) != {"A", "B", "C"}:
            raise ValueError("Configure exactly channels A, B and C")
        return value

    @field_validator("database_url")
    @classmethod
    def validate_database_url(cls, value: SecretStr) -> SecretStr:
        try:
            url = make_url(value.get_secret_value())
        except ArgumentError:
            raise ValueError("Expected a postgresql+asyncpg database URL") from None
        if url.drivername != "postgresql+asyncpg" or not url.host or not url.database:
            raise ValueError("Expected postgresql+asyncpg://user:password@host:port/database")
        return value


@lru_cache
def get_settings() -> Settings:
    return Settings()
