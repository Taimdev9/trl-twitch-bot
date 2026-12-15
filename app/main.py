"""FastAPI entrypoint for TRL Twitch Bot.

Phase 1 scope:
- Application startup/shutdown lifecycle via ``lifespan``.
- Structured logging configured from settings.
- A ``/health`` endpoint for Render health checks.
- Optional TwitchIO bot integration, prepared but NOT started.

The Twitch bot is only constructed in this phase. ``bot.start()`` is never
called and no connection is made; a real connection requires the OAuth flow
implemented in Phase 2.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncIterator

from fastapi import FastAPI

from app import __version__
from app.config import Settings, get_settings
from app.logging_config import configure_logging
from app.twitch_bot import TRLBot, create_bot

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Manage application startup and shutdown.

    Startup:
        - Configure structured logging.
        - Store settings on ``app.state``.
        - Prepare the Twitch bot if integration is enabled and configured.
        - Do NOT start the bot: ``bot.start()`` is deferred until OAuth is
          implemented in Phase 2.

    Shutdown:
        - Log a clean shutdown message. No Twitch connection exists to close.
    """
    settings: Settings = get_settings()
    configure_logging(settings.log_level)

    app.state.settings = settings
    app.state.bot = None
    app.state.bot_started = False
    app.state.bot_connected = False

    logger.info(
        "Application starting",
        extra={
            "event": "startup",
            "version": __version__,
            "environment": settings.environment,
            "debug": settings.debug,
            "twitch_enabled": settings.twitch_enabled,
        },
    )

    if settings.twitch_enabled:
        bot: TRLBot | None = create_bot(settings)
        if bot is None:
            logger.warning(
                "Twitch integration is enabled but the bot could not be created; "
                "the service will continue without a Twitch bot instance."
            )
        else:
            app.state.bot = bot
            logger.info(
                "Twitch integration is prepared but not started. "
                "Connection is deferred until OAuth is implemented in Phase 2.",
                extra={
                    "event": "bot_prepared",
                    "twitch_channel": settings.twitch_channel,
                    "bot_started": False,
                    "bot_connected": False,
                },
            )
    else:
        logger.info("Twitch integration is disabled; no bot instance created.")

    try:
        yield
    finally:
        if app.state.bot is not None:
            logger.info(
                "Twitch bot was never started in Phase 1; no connection to close."
            )
        logger.info("Application shutting down", extra={"event": "shutdown"})


def create_app() -> FastAPI:
    """Application factory."""
    settings = get_settings()

    application = FastAPI(
        title="TRL Twitch Bot",
        version=__version__,
        description="Bot and control service for the trlteam Twitch channel.",
        lifespan=lifespan,
        debug=settings.debug,
    )

    @application.get("/health", tags=["ops"])
    async def health() -> dict[str, object]:
        """Liveness probe used by Render and by local verification.

        Returns only information that is always available in Phase 1.
        It intentionally does *not* report Twitch connection state,
        because the bot is not connected yet.
        """
        current: Settings = application.state.settings
        return {
            "status": "ok",
            "service": current.app_name,
            "version": __version__,
            "environment": current.environment,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    return application


app = create_app()
