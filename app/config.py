"""Application configuration loaded from environment variables.

All settings are centralised here. No secrets are hard-coded; values are
read from the environment (or a local ``.env`` file during development).
"""

from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


# Accepted log levels (uppercase). Enforced via Pydantic ``Literal``.
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


class Settings(BaseSettings):
    """Runtime settings for the TRL Twitch Bot service."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # --- General ---------------------------------------------------------
    app_name: str = Field(default="trl-twitch-bot", description="Service name.")
    environment: Literal["development", "staging", "production"] = Field(
        default="development",
        description="Deployment environment.",
    )
    debug: bool = Field(default=False, description="Enable debug behaviour.")

    # --- HTTP server -----------------------------------------------------
    host: str = Field(default="0.0.0.0", description="Bind address for Uvicorn.")
    port: int = Field(
        default=8000,
        ge=1,
        le=65535,
        description="Bind port for Uvicorn. Must be between 1 and 65535.",
    )

    # --- Logging ---------------------------------------------------------
    log_level: LogLevel = Field(
        default="INFO",
        description="Root log level. One of: DEBUG, INFO, WARNING, ERROR, CRITICAL.",
    )

    # --- Twitch (non-secret) ---------------------------------------------
    twitch_channel: str = Field(
        default="trlteam",
        description="Twitch channel login name the bot is intended for.",
    )

    # --- Twitch integration (Phase 1) ------------------------------------
    twitch_enabled: bool = Field(
        default=False,
        description=(
            "Enable the TwitchIO bot integration. Must remain False until "
            "OAuth is implemented in Phase 2."
        ),
    )
    twitch_client_id: str | None = Field(
        default=None,
        description="Twitch application Client ID.",
    )
    twitch_client_secret: SecretStr | None = Field(
        default=None,
        description="Twitch application Client Secret. Masked in logs and repr.",
    )
    twitch_bot_id: str | None = Field(
        default=None,
        description="Twitch User ID of the bot account.",
    )
    twitch_owner_id: str | None = Field(
        default=None,
        description="Twitch User ID of the bot owner.",
    )

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalize_log_level(cls, value: object) -> object:
        """Normalise the log level to uppercase before ``Literal`` validation."""
        if isinstance(value, str):
            return value.upper()
        return value

    @property
    def is_production(self) -> bool:
        return self.environment == "production"

    @property
    def is_development(self) -> bool:
        return self.environment == "development"


@lru_cache
def get_settings() -> Settings:
    """Return a cached Settings instance."""
    return Settings()
