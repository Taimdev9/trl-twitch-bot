"""Tests for Phase 1 — TwitchIO foundation.

No real Twitch credentials are used. No network connection is attempted.
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient
from twitchio.ext import commands

from app.config import Settings, get_settings
from app.main import create_app
from app.twitch_bot import TRLBot, create_bot


@pytest.fixture(autouse=True)
def _clear_settings_cache():
    """Isolate each test from cached settings and real environment variables.

    ``get_settings`` is decorated with ``lru_cache``, so a previous test (or a
    previous import) could otherwise pin ``Settings`` for the whole process.
    """
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


def test_trlbot_importable() -> None:
    """TRLBot is importable and is a subclass of commands.Bot."""
    assert issubclass(TRLBot, commands.Bot)


def test_create_bot_returns_none_when_disabled() -> None:
    """When twitch_enabled is False, create_bot returns None."""
    settings = Settings(twitch_enabled=False)
    assert create_bot(settings) is None


def test_create_bot_returns_none_when_identifiers_missing() -> None:
    """When twitch_enabled is True but identifiers are missing, create_bot returns None."""
    settings = Settings(
        twitch_enabled=True,
        twitch_client_id=None,
        twitch_bot_id=None,
    )
    assert create_bot(settings) is None


def test_create_bot_with_valid_settings_does_not_connect() -> None:
    """create_bot returns a TRLBot instance without attempting a Twitch connection."""
    settings = Settings(
        twitch_enabled=True,
        twitch_client_id="test-client-id",
        twitch_client_secret="test-client-secret",
        twitch_bot_id="123456",
        twitch_owner_id="789012",
    )

    bot = create_bot(settings)

    assert bot is not None
    assert isinstance(bot, TRLBot)


def test_health_endpoint_still_works() -> None:
    """GET /health returns 200 with the expected payload."""
    app = create_app()

    with TestClient(app) as client:
        response = client.get("/health")
        assert response.status_code == 200
        payload = response.json()
        assert payload["status"] == "ok"
        assert payload["service"] == "trl-twitch-bot"
        assert payload["version"] == "0.1.0"


def test_app_startup_with_twitch_enabled_does_not_start_bot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Starting FastAPI with TWITCH_ENABLED=true must not call bot.start().

    No network connection is attempted, no real credentials are used, and
    /health must continue to work.
    """
    monkeypatch.setenv("TWITCH_ENABLED", "true")
    monkeypatch.setenv("TWITCH_CLIENT_ID", "test-client-id")
    monkeypatch.setenv("TWITCH_CLIENT_SECRET", "test-client-secret")
    monkeypatch.setenv("TWITCH_BOT_ID", "123456")
    monkeypatch.setenv("TWITCH_OWNER_ID", "789012")

    # Ensure the Settings object is rebuilt with the test environment above.
    get_settings.cache_clear()

    start_called = {"value": False}

    async def _forbidden_start(self, *args, **kwargs):
        start_called["value"] = True

    monkeypatch.setattr(TRLBot, "start", _forbidden_start)

    app = create_app()

    with TestClient(app) as client:
        # The bot instance may exist, but it must not be started or connected.
        assert start_called["value"] is False
        assert app.state.bot is not None
        assert isinstance(app.state.bot, TRLBot)
        assert app.state.bot_started is False
        assert app.state.bot_connected is False

        response = client.get("/health")
        assert response.status_code == 200
        assert response.json()["status"] == "ok"

    # Guard against a background task that starts after the request.
    assert start_called["value"] is False
