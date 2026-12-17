"""FastAPI entrypoint for TRL Twitch Bot."""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncIterator

import httpx
from fastapi import FastAPI

from app import __version__
from app.config import Settings, get_settings
from app.db import create_all, dispose_engine, get_session_factory, init_engine
from app.logging_config import configure_logging
from app.oauth import RateLimiter, router as oauth_router
from app.oauth_state import OAuthStateStore
from app.periodic_validator import PeriodicValidator, STATUS_NOT_CONFIGURED
from app.token_store import TokenStore, TokenStoreError
from app.twitch_bot import TRLBot, create_bot
from app.twitch_runtime import CONNECTED, TwitchRuntime

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings: Settings = get_settings()
    configure_logging(settings.log_level)

    app.state.settings = settings
    app.state.bot = None
    app.state.bot_started = False
    app.state.bot_connected = False
    app.state.validator = None
    app.state.twitch_runtime = None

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

    init_engine(settings.database_url)
    await create_all()
    session_factory = get_session_factory()
    app.state.session_factory = session_factory
    app.state.oauth_state_store = OAuthStateStore(session_factory)

    token_store: TokenStore | None = None
    if settings.token_encryption_key is not None:
        try:
            token_store = TokenStore(
                session_factory,
                settings.token_encryption_key.get_secret_value(),
            )
        except TokenStoreError:
            logger.exception("Invalid TOKEN_ENCRYPTION_KEY; OAuth is disabled.")
    app.state.token_store = token_store

    app.state.rate_limiter = RateLimiter()

    http_client_factory = getattr(app.state, "http_client_factory", None)
    if http_client_factory is None:
        http_client_factory = httpx.AsyncClient
    http_client: httpx.AsyncClient = http_client_factory()
    app.state.http_client = http_client

    # Phase 1/2 compatibility: prepare a bot instance for inspection.
    if settings.twitch_enabled:
        prepared = create_bot(settings, token_store=token_store)
        if prepared is not None:
            app.state.bot = prepared
            logger.info(
                "Twitch bot instance prepared",
                extra={"event": "bot_prepared", "twitch_channel": settings.twitch_channel},
            )
        else:
            logger.warning("Twitch integration enabled but bot could not be created.")

    validator: PeriodicValidator | None = None
    if token_store is not None and settings.oauth_configured:
        validator = PeriodicValidator(
            token_store=token_store,
            expected_broadcaster_id=settings.expected_broadcaster_id or "",
            client_id=settings.twitch_client_id or "",
            http_client=http_client,
        )
        app.state.validator = validator

    runtime = TwitchRuntime(
        settings=settings,
        token_store=token_store,
        bot_factory=lambda: TRLBot(settings, token_store=token_store, runtime=runtime),
        validator=validator,
    )
    app.state.twitch_runtime = runtime

    if validator is not None and settings.twitch_enabled and token_store is not None:
        try:
            existing = await token_store.load_primary()
        except Exception:  # noqa: BLE001
            existing = None
        if existing is not None:
            validator.set_enabled(False)

    await runtime.start()

    validator_task: asyncio.Task[None] | None = None
    stop_event = asyncio.Event()
    if validator is not None:
        validator_task = asyncio.create_task(
            validator.run(stop_event), name="oauth-periodic-validator"
        )
    else:
        logger.info("OAuth periodic validator not started (OAuth not configured).")

    try:
        yield
    finally:
        stop_event.set()
        if validator is not None:
            validator.set_enabled(False)
        if validator_task is not None:
            try:
                await asyncio.wait_for(validator_task, timeout=5)
            except asyncio.TimeoutError:
                validator_task.cancel()
                try:
                    await validator_task
                except asyncio.CancelledError:
                    pass
        await runtime.stop()
        if validator is not None:
            validator.set_enabled(False)
        await http_client.aclose()
        await dispose_engine()
        logger.info("Application shutting down", extra={"event": "shutdown"})


def create_app() -> FastAPI:
    settings = get_settings()
    application = FastAPI(
        title="TRL Twitch Bot",
        version=__version__,
        description="Bot and control service for the trlteam Twitch channel.",
        lifespan=lifespan,
        debug=settings.debug,
    )
    application.include_router(oauth_router)

    @application.get("/health", tags=["ops"])
    async def health() -> dict[str, object]:
        current: Settings = application.state.settings
        validator = getattr(application.state, "validator", None)
        oauth_status = validator.status if validator is not None else STATUS_NOT_CONFIGURED
        runtime = getattr(application.state, "twitch_runtime", None)
        twitch_status = runtime.state if runtime is not None else "disabled"
        return {
            "status": "ok",
            "service": current.app_name,
            "version": __version__,
            "environment": current.environment,
            "oauth_status": oauth_status,
            "twitch_status": twitch_status,
            "twitch_connected": twitch_status == CONNECTED,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    return application


app = create_app()
