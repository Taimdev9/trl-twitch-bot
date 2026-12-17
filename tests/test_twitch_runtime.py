"""Phase 3 tests — mocked TwitchRuntime and TRLBot hooks.

No real Twitch connection and no real credentials are used.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest

from app.config import Settings
from app.oauth import OAUTH_SCOPES
from app.twitch_bot import MissingChatScopeError, TokenPersistError, TRLBot
from app.twitch_runtime import (
    ACCOUNT_SUSPENDED,
    CHAT_ACCESS_DENIED,
    CHAT_USER_BANNED,
    CONFIGURATION_ERROR,
    CONNECTED,
    DISABLED,
    NO_TOKEN,
    REAUTH_REQUIRED,
    STARTUP_FAILED,
    STARTUP_TIMEOUT,
    STOPPED,
    SUBSCRIPTION_ERROR,
    TOKEN_PERSIST_FAILED,
    TwitchRuntime,
)


class FakeToken:
    def __init__(self, user_id: str = "123456", access: str = "access", refresh: str = "refresh"):
        self.user_id = user_id
        self.access_token = access
        self.refresh_token = refresh


class FakeTokenStore:
    def __init__(self, token: FakeToken | None = None) -> None:
        self.token = token
        self.saved: list[tuple[str, str, str, str, int]] = []

    async def load_primary(self) -> FakeToken | None:
        return self.token

    async def save(self, user_id: str, access_token: str, refresh_token: str, scopes: str, expires_in: int) -> None:
        self.saved.append((user_id, access_token, refresh_token, scopes, expires_in))
        self.token = FakeToken(user_id, access_token, refresh_token)


class FakeValidator:
    def __init__(self) -> None:
        self.enabled = True
        self.calls: list[bool] = []

    def set_enabled(self, enabled: bool) -> None:
        self.enabled = enabled
        self.calls.append(enabled)


class FakeBot:
    def __init__(self, runtime: TwitchRuntime, behaviour: str = "ready") -> None:
        self.runtime = runtime
        self.behaviour = behaviour
        self.attempt_id: int | None = None
        self.start_calls: list[dict[str, Any]] = []
        self.close_calls = 0
        self._close_event = asyncio.Event()

    async def start(self, **kwargs: Any) -> None:
        self.start_calls.append(kwargs)
        if self.behaviour == "raise_401":
            raise FakeHttpError(401)
        if self.behaviour == "raise_403_ban":
            raise FakeHttpError(403, "user is banned")
        if self.behaviour == "raise_403_suspend":
            raise FakeHttpError(403, "account suspended")
        if self.behaviour == "raise_403_unclear":
            raise FakeHttpError(403, "forbidden")
        if self.behaviour == "hang":
            await self._close_event.wait()
            return

        self.runtime.on_websocket_welcome(self.attempt_id)
        self.runtime.on_subscription_active(self.attempt_id)
        self.runtime.on_ready(self.attempt_id)
        await self._close_event.wait()

    async def close(self) -> None:
        self.close_calls += 1
        self._close_event.set()


class FakeHttpError(Exception):
    def __init__(self, status: int, message: str = "") -> None:
        super().__init__(message)
        self.status = status
        self.extra = {"message": message}


def make_settings(**overrides: Any) -> Settings:
    defaults = dict(
        twitch_enabled=True,
        twitch_client_id="test-client-id",
        twitch_client_secret="test-client-secret",
        twitch_bot_id="123456",
        twitch_owner_id="123456",
        expected_broadcaster_id="123456",
        twitch_startup_timeout_seconds=0.2,
        twitch_close_timeout_seconds=0.2,
        twitch_restart_max_attempts=2,
        twitch_restart_backoff_seconds="0.01,0.02",
    )
    defaults.update(overrides)
    return Settings(**defaults)


def make_runtime(settings: Settings, token_store: FakeTokenStore, bot_factory, validator=None):
    return TwitchRuntime(
        settings=settings,
        token_store=token_store,
        bot_factory=bot_factory,
        validator=validator,
    )


@pytest.mark.asyncio
async def test_runtime_disabled_does_not_start():
    settings = make_settings(twitch_enabled=False)
    store = FakeTokenStore(FakeToken())
    started = {"value": False}

    def factory():
        started["value"] = True
        return FakeBot(runtime=None)  # type: ignore[arg-type]

    runtime = make_runtime(settings, store, factory)
    await runtime.start()
    await asyncio.sleep(0.05)
    assert runtime.state == DISABLED
    assert started["value"] is False
    await runtime.stop()


@pytest.mark.asyncio
async def test_runtime_no_token_does_not_start():
    settings = make_settings()
    store = FakeTokenStore(None)
    runtime = make_runtime(settings, store, lambda: FakeBot(runtime))  # type: ignore[arg-type]
    await runtime.start()
    assert await runtime.wait_for_state(NO_TOKEN)
    assert runtime.current_attempt is None
    await runtime.stop()


@pytest.mark.asyncio
async def test_runtime_rejects_mismatched_ids():
    settings = make_settings(twitch_bot_id="999999")
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(settings, store, lambda: FakeBot(runtime))  # type: ignore[arg-type]
    await runtime.start()
    assert await runtime.wait_for_state(CONFIGURATION_ERROR)
    await runtime.stop()


@pytest.mark.asyncio
async def test_runtime_connects_and_closes():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    bot_holder: dict[str, FakeBot] = {}

    def factory():
        bot = FakeBot(runtime)
        bot_holder["bot"] = bot
        return bot

    runtime = make_runtime(settings, store, factory)
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    assert bot_holder["bot"].start_calls[0] == {
        "with_adapter": False,
        "load_tokens": True,
        "save_tokens": False,
    }
    await runtime.stop()
    assert runtime.state == STOPPED
    assert bot_holder["bot"].close_calls >= 1


@pytest.mark.asyncio
async def test_single_task_enforced():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(settings, store, lambda: FakeBot(runtime, "hang"))  # type: ignore[arg-type]
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    first = runtime.current_attempt
    second = await runtime._create_attempt()  # noqa: SLF001
    assert second is None
    assert runtime.current_attempt is first
    await runtime.stop()


@pytest.mark.asyncio
async def test_startup_timeout_and_retry():
    settings = make_settings(twitch_startup_timeout_seconds=0.05, twitch_restart_max_attempts=1)
    store = FakeTokenStore(FakeToken())
    bots: list[FakeBot] = []

    def factory():
        bot = FakeBot(runtime, "hang")
        bots.append(bot)
        return bot

    runtime = make_runtime(settings, store, factory)
    await runtime.start()
    assert await runtime.wait_for_state(STARTUP_FAILED, timeout=2.0)
    assert len(bots) >= 2
    await runtime.stop()


@pytest.mark.asyncio
async def test_http_401_marks_reauth_required():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(settings, store, lambda: FakeBot(runtime, "raise_401"))  # type: ignore[arg-type]
    await runtime.start()
    assert await runtime.wait_for_state(REAUTH_REQUIRED)
    await runtime.stop()


@pytest.mark.asyncio
async def test_http_403_ban_marks_chat_user_banned():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(settings, store, lambda: FakeBot(runtime, "raise_403_ban"))  # type: ignore[arg-type]
    await runtime.start()
    assert await runtime.wait_for_state(CHAT_USER_BANNED)
    await runtime.stop()


@pytest.mark.asyncio
async def test_http_403_suspension_marks_account_suspended():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(settings, store, lambda: FakeBot(runtime, "raise_403_suspend"))  # type: ignore[arg-type]
    await runtime.start()
    assert await runtime.wait_for_state(ACCOUNT_SUSPENDED)
    await runtime.stop()


@pytest.mark.asyncio
async def test_http_403_unclear_marks_chat_access_denied():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(settings, store, lambda: FakeBot(runtime, "raise_403_unclear"))  # type: ignore[arg-type]
    await runtime.start()
    assert await runtime.wait_for_state(CHAT_ACCESS_DENIED)
    await runtime.stop()


@pytest.mark.asyncio
async def test_token_persist_failed_closes_and_does_not_restart():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    bots: list[FakeBot] = []

    def factory():
        bot = FakeBot(runtime, "hang")
        bots.append(bot)
        return bot

    runtime = make_runtime(settings, store, factory)
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    runtime.on_terminal_signal(TOKEN_PERSIST_FAILED)
    assert await runtime.wait_for_state(TOKEN_PERSIST_FAILED)
    assert bots[0].close_calls >= 1
    assert len(bots) == 1
    await runtime.stop()


@pytest.mark.asyncio
async def test_subscription_revoked_mapping():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(settings, store, lambda: FakeBot(runtime, "hang"))  # type: ignore[arg-type]
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)

    runtime.on_subscription_revoked("authorization_revoked")
    assert runtime.state == REAUTH_REQUIRED

    runtime.on_subscription_revoked("chat_user_banned")
    assert runtime.state == CHAT_USER_BANNED

    runtime.on_subscription_revoked("user_removed")
    assert runtime.state == CHAT_ACCESS_DENIED

    runtime.on_subscription_revoked("version_removed")
    assert runtime.state == SUBSCRIPTION_ERROR
    await runtime.stop()


@pytest.mark.asyncio
async def test_reauthorization_clears_auth_terminal_state():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(settings, store, lambda: FakeBot(runtime, "raise_401"))  # type: ignore[arg-type]
    await runtime.start()
    assert await runtime.wait_for_state(REAUTH_REQUIRED)
    runtime.on_reauthorization_succeeded("123456")
    assert await runtime.wait_for_state(CONNECTED, timeout=2.0)
    await runtime.stop()


@pytest.mark.asyncio
async def test_validator_paused_during_attempt_and_resumed_after_stop():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    validator = FakeValidator()
    runtime = make_runtime(settings, store, lambda: FakeBot(runtime, "hang"), validator)  # type: ignore[arg-type]
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    assert validator.enabled is False
    await runtime.stop()
    assert runtime.state == STOPPED
    assert validator.enabled is True


@pytest.mark.asyncio
async def test_oauth_scopes_is_minimal():
    assert OAUTH_SCOPES == ("user:read:chat",)


# ---------------------------------------------------------------------------
# TRLBot hook tests
# ---------------------------------------------------------------------------

def make_bot_with_fake_add_token(token_store: FakeTokenStore, scopes: list[str] | None):
    bot = TRLBot(make_settings(), token_store=token_store)

    async def fake_add_token(token: str, refresh: str) -> Any:
        return SimpleNamespace(scopes=scopes if scopes is not None else ["user:read:chat"])

    bot.add_token = fake_add_token  # type: ignore[assignment]
    return bot


@pytest.mark.asyncio
async def test_load_tokens_uses_store_and_checks_scope():
    store = FakeTokenStore(FakeToken())
    bot = make_bot_with_fake_add_token(store, ["user:read:chat"])
    await bot.load_tokens()
    assert bot._token_store is store  # noqa: SLF001


@pytest.mark.asyncio
async def test_load_tokens_rejects_missing_scope():
    store = FakeTokenStore(FakeToken())
    bot = make_bot_with_fake_add_token(store, ["user:write:chat"])
    with pytest.raises(MissingChatScopeError):
        await bot.load_tokens()


@pytest.mark.asyncio
async def test_save_tokens_is_noop():
    store = FakeTokenStore(FakeToken())
    bot = TRLBot(make_settings(), token_store=store)
    assert await bot.save_tokens() is None


@pytest.mark.asyncio
async def test_event_token_refreshed_persists_pair():
    store = FakeTokenStore(FakeToken())
    bot = TRLBot(make_settings(), token_store=store)
    payload = SimpleNamespace(
        user_id="123456",
        token="new-access",
        refresh_token="new-refresh",
        scopes=("user:read:chat",),
        expires_in=3600,
    )
    await bot.event_token_refreshed(payload)
    assert store.saved[-1] == ("123456", "new-access", "new-refresh", "user:read:chat", 3600)


@pytest.mark.asyncio
async def test_event_token_refreshed_missing_field_signals_terminal():
    store = FakeTokenStore(FakeToken())
    signals: list[tuple[str, str | None]] = []
    runtime = SimpleNamespace(on_terminal_signal=lambda r, u: signals.append((r, u)))
    bot = TRLBot(make_settings(), token_store=store, runtime=runtime)
    payload = SimpleNamespace(user_id="123456", token="x", refresh_token=None, scopes=[], expires_in=None)
    with pytest.raises(TokenPersistError):
        await bot.event_token_refreshed(payload)
    assert signals == [("token_persist_failed", "123456")]


@pytest.mark.asyncio
async def test_event_token_refreshed_save_failure_signals_terminal():
    class FailingStore(FakeTokenStore):
        async def save(self, *args: Any, **kwargs: Any) -> None:
            raise RuntimeError("db down")

    signals: list[tuple[str, str | None]] = []
    runtime = SimpleNamespace(on_terminal_signal=lambda r, u: signals.append((r, u)))
    bot = TRLBot(make_settings(), token_store=FailingStore(FakeToken()), runtime=runtime)
    payload = SimpleNamespace(
        user_id="123456",
        token="new-access",
        refresh_token="new-refresh",
        scopes=("user:read:chat",),
        expires_in=3600,
    )
    with pytest.raises(TokenPersistError):
        await bot.event_token_refreshed(payload)
    assert signals == [("token_persist_failed", "123456")]


@pytest.mark.asyncio
async def test_event_message_logs_metadata_without_text(caplog):
    caplog.set_level("INFO")
    bot = TRLBot(make_settings(), token_store=FakeTokenStore(FakeToken()))
    payload = SimpleNamespace(
        id="msg-1",
        broadcaster=SimpleNamespace(id="b-1"),
        chatter=SimpleNamespace(id="c-1"),
        text="secret message text",
    )
    await bot.event_message(payload)
    assert "secret message text" not in caplog.text
    assert "msg-1" in caplog.text
