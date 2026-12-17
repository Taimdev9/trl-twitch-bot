"""Application configuration loaded from environment variables."""

from functools import lru_cache
from typing import Literal

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # --- General ---------------------------------------------------------
    app_name: str = Field(default="trl-twitch-bot")
    environment: Literal["development", "staging", "production"] = Field(default="development")
    debug: bool = Field(default=False)

    # --- HTTP server -----------------------------------------------------
    host: str = Field(default="0.0.0.0")
    port: int = Field(default=8000, ge=1, le=65535)

    # --- Logging ---------------------------------------------------------
    log_level: LogLevel = Field(default="INFO")

    # --- Twitch (non-secret) ---------------------------------------------
    twitch_channel: str = Field(default="trlteam")

    # --- Twitch integration (Phase 1) ------------------------------------
    twitch_enabled: bool = Field(default=False)
    twitch_client_id: str | None = Field(default=None)
    twitch_client_secret: SecretStr | None = Field(default=None)
    twitch_bot_id: str | None = Field(default=None)
    twitch_owner_id: str | None = Field(default=None)

    # --- Phase 2: database and OAuth -------------------------------------
    database_url: str = Field(default="sqlite+aiosqlite:///./trl_twitch_bot.db")
    token_encryption_key: SecretStr | None = Field(default=None)
    twitch_redirect_uri: str = Field(default="http://localhost:8000/oauth/callback")
    expected_broadcaster_id: str | None = Field(default=None)
    owner_auth_username: str = Field(default="owner")
    owner_auth_password: SecretStr | None = Field(default=None)
    oauth_cookie_name: str = Field(default="oauth_browser_token")
    oauth_state_ttl_seconds: int = Field(default=600, ge=60, le=3600)

    # --- Phase 3: Twitch chat runtime ------------------------------------
    twitch_startup_timeout_seconds: float = Field(default=60.0, ge=1.0, le=600.0)
    twitch_close_timeout_seconds: float = Field(default=5.0, ge=0.5, le=60.0)
    twitch_restart_max_attempts: int = Field(default=5, ge=0, le=20)
    twitch_restart_backoff_seconds: str = Field(default="5,15,60,300")

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalize_log_level(cls, value: object) -> object:
        if isinstance(value, str):
            return value.upper()
        return value

    @property
    def is_production(self) -> bool:
        return self.environment == "production"

    @property
    def is_development(self) -> bool:
        return self.environment == "development"

    @property
    def oauth_configured(self) -> bool:
        return bool(
            self.twitch_client_id
            and self.twitch_client_secret
            and self.token_encryption_key
            and self.expected_broadcaster_id
            and self.owner_auth_username
            and self.owner_auth_password
        )

    @property
    def twitch_restart_backoff_list(self) -> list[float]:
        values: list[float] = []
        for part in self.twitch_restart_backoff_seconds.split(","):
            part = part.strip()
            if not part:
                continue
            try:
                values.append(max(float(part), 0.0))
            except ValueError:
                continue
        return values or [5.0]

    @property
    def twitch_account_ids_match(self) -> bool:
        """Model-specific check for the Installed Chatbot account model.

        Twitch itself does not require bot_id == broadcaster_id. For this
        single-broadcaster Installed Chatbot, the broadcaster owns and operates
        the bot, so the IDs must match for ``as_bot=True`` to select the
        correct token unambiguously.
        """
        return bool(
            self.twitch_bot_id
            and self.expected_broadcaster_id
            and self.twitch_bot_id == self.expected_broadcaster_id
        )


@lru_cache
def get_settings() -> Settings:
    return Settings()
