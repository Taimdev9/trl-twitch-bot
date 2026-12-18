"""Phase 3 tests — mocked TwitchRuntime and TRLBot hooks.

No real Twitch connection and no real credentials are used.
"""

from __future__ import annotations

import asyncio
import ast
import inspect
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from app.config import Settings
from app.oauth import OAUTH_SCOPES
from app.periodic_validator import PeriodicValidator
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

    async def save(
        self,
        user_id: str,
        access_token: str,
        refresh_token: str,
        scopes: str,
        expires_in: int,
    ) -> None:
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
            raise FakeHttpError(403, "user is banned", code="user_banned")
        if self.behaviour == "raise_403_suspend":
            raise FakeHttpError(403, "account suspended", code="account_suspended")
        if self.behaviour == "raise_403_unclear":
            raise FakeHttpError(403, "user is banned from chat")
        if self.behaviour == "ready_only":
            self.runtime.on_ready(self.attempt_id)
            await self._close_event.wait()
            return
        if self.behaviour == "never_ready":
            await self._close_event.wait()
            return
        if self.behaviour == "hang":
            pass
        self.runtime.on_websocket_welcome(self.attempt_id)
        self.runtime.on_subscription_active(self.attempt_id)
        self.runtime.on_ready(self.attempt_id)
        await self._close_event.wait()

    async def close(self) -> None:
        self.close_calls += 1
        self._close_event.set()


class FakeHttpError(Exception):
    def __init__(
        self,
        status: int,
        message: str = "",
        *,
        code: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.extra: dict[str, Any] = {"message": message}
        if code is not None:
            self.extra["code"] = code


def make_settings(**overrides: Any) -> Settings:
    defaults = dict(
        twitch_enabled=True,
        twitch_client_id="test-client-id",
        twitch_client_secret="test-client-secret",
        twitch_bot_id="123456",
        twitch_owner_id="123456",
        expected_broadcaster_id="123456",
        twitch_startup_timeout_seconds=1.0,
        twitch_close_timeout_seconds=0.5,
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


async def assert_no_runtime_tasks() -> None:
    prefixes = (
        "twitch-runtime-supervisor",
        "twitch-bot-attempt-",
        "twitch-close-",
        "twitch-bot-close-",
        "twitch-schedule-close-",
        "twitch-finalize-",
    )
    for _ in range(3):
        await asyncio.sleep(0)
        pending = [
            task
            for task in asyncio.all_tasks()
            if task is not asyncio.current_task()
            and not task.done()
            and task.get_name().startswith(prefixes)
        ]
        if pending:
            _, pending_set = await asyncio.wait(pending, timeout=0.1)
            pending = list(pending_set)
    assert pending == []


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
    assert runtime.current_attempt is None
    await assert_no_runtime_tasks()


@pytest.mark.asyncio
async def test_stop_normal_shutdown_finalizes_attempt_and_stops_supervisor():
    settings = make_settings()
    runtime = make_runtime(
        settings,
        FakeTokenStore(FakeToken()),
        lambda: FakeBot(runtime, "hang"),  # type: ignore[arg-type]
    )
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    attempt = runtime.current_attempt
    supervisor = runtime._supervisor_task  # noqa: SLF001
    assert attempt is not None and supervisor is not None
    await runtime.stop()
    assert runtime.state == STOPPED
    assert runtime.current_attempt is None
    assert attempt.finalized
    assert attempt.finalize_event.is_set()
    assert supervisor.done()
    await assert_no_runtime_tasks()


@pytest.mark.asyncio
async def test_stop_waits_for_attempt_task_that_responds_to_cancellation():
    class CancellationBot(FakeBot):
        def __init__(self, runtime: TwitchRuntime) -> None:
            super().__init__(runtime, "hang")
            self.cancelled = asyncio.Event()

        async def start(self, **kwargs: Any) -> None:
            self.start_calls.append(kwargs)
            self.runtime.on_websocket_welcome(self.attempt_id)
            self.runtime.on_subscription_active(self.attempt_id)
            self.runtime.on_ready(self.attempt_id)
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.cancelled.set()
                raise

    bots: list[CancellationBot] = []

    def factory() -> CancellationBot:
        bot = CancellationBot(runtime)
        bots.append(bot)
        return bot

    runtime = make_runtime(make_settings(), FakeTokenStore(FakeToken()), factory)
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    await runtime.stop()
    assert bots[0].cancelled.is_set()
    assert runtime.current_attempt is None
    await assert_no_runtime_tasks()


@pytest.mark.asyncio
async def test_delayed_bot_close_is_cancelled_within_shared_shutdown_budget():
    class DelayedCloseBot(FakeBot):
        def __init__(self, runtime: TwitchRuntime) -> None:
            super().__init__(runtime, "hang")
            self.close_started = asyncio.Event()
            self.close_cancelled = asyncio.Event()

        async def close(self) -> None:
            self.close_started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.close_cancelled.set()
                raise

    bots: list[DelayedCloseBot] = []

    def factory() -> DelayedCloseBot:
        bot = DelayedCloseBot(runtime)
        bots.append(bot)
        return bot

    runtime = make_runtime(make_settings(), FakeTokenStore(FakeToken()), factory)
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    started_at = asyncio.get_running_loop().time()
    await runtime.stop()
    elapsed = asyncio.get_running_loop().time() - started_at
    assert bots[0].close_started.is_set()
    await asyncio.wait_for(bots[0].close_cancelled.wait(), timeout=0.1)
    assert bots[0].close_cancelled.is_set()
    assert elapsed <= make_settings().twitch_close_timeout_seconds + 0.05
    assert runtime.current_attempt is None
    await assert_no_runtime_tasks()


@pytest.mark.asyncio
async def test_task_ignoring_cancellation_is_detached_after_shutdown_deadline():
    class CancellationResistantBot(FakeBot):
        def __init__(self, runtime: TwitchRuntime) -> None:
            super().__init__(runtime, "hang")
            self.cancelled = asyncio.Event()
            self.release = asyncio.Event()

        async def start(self, **kwargs: Any) -> None:
            self.start_calls.append(kwargs)
            self.runtime.on_websocket_welcome(self.attempt_id)
            self.runtime.on_subscription_active(self.attempt_id)
            self.runtime.on_ready(self.attempt_id)
            while not self.release.is_set():
                try:
                    await self.release.wait()
                except asyncio.CancelledError:
                    self.cancelled.set()

    bots: list[CancellationResistantBot] = []

    def factory() -> CancellationResistantBot:
        bot = CancellationResistantBot(runtime)
        bots.append(bot)
        return bot

    runtime = make_runtime(make_settings(), FakeTokenStore(FakeToken()), factory)
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    attempt = runtime.current_attempt
    assert attempt is not None and attempt.task is not None
    await runtime.stop()
    assert bots[0].cancelled.is_set()
    assert attempt.finalized
    assert runtime.current_attempt is None
    assert not attempt.task.done()
    bots[0].release.set()
    done, pending = await asyncio.wait({attempt.task}, timeout=0.5)
    assert done == {attempt.task}
    assert pending == set()
    await assert_no_runtime_tasks()


@pytest.mark.asyncio
async def test_supervisor_cancellation_is_not_swallowed_during_shutdown():
    runtime = make_runtime(
        make_settings(),
        FakeTokenStore(FakeToken()),
        lambda: FakeBot(runtime, "hang"),  # type: ignore[arg-type]
    )
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    supervisor = runtime._supervisor_task  # noqa: SLF001
    assert supervisor is not None
    shutdown = asyncio.create_task(runtime.stop())
    await asyncio.sleep(0)
    supervisor.cancel()
    await shutdown
    assert supervisor.cancelled()
    assert runtime.state == STOPPED
    assert runtime.current_attempt is None
    await assert_no_runtime_tasks()


@pytest.mark.asyncio
async def test_closing_finalized_old_attempt_does_not_close_new_attempt():
    bots: list[FakeBot] = []

    def factory() -> FakeBot:
        bot = FakeBot(runtime, "hang")
        bots.append(bot)
        return bot

    runtime = make_runtime(
        make_settings(),
        FakeTokenStore(FakeToken()),
        factory,
    )
    old_attempt = await runtime._create_attempt()  # noqa: SLF001
    assert old_attempt is not None
    await asyncio.sleep(0)
    await runtime._finalize_attempt(old_attempt)  # noqa: SLF001
    new_attempt = await runtime._create_attempt()  # noqa: SLF001
    assert new_attempt is not None
    assert runtime.current_attempt is new_attempt
    new_state = runtime.state
    assert (
        await runtime._request_close_attempt(  # noqa: SLF001
            old_attempt, "stale-close"
        )
        is None
    )
    assert bots[0].close_calls == 0
    assert new_attempt.bot.close_calls == 0
    assert old_attempt.task is not None
    old_attempt.task.cancel()
    await asyncio.wait({old_attempt.task}, timeout=0.1)
    await asyncio.sleep(0)
    assert runtime.current_attempt is new_attempt
    assert runtime.state == new_state
    await runtime.stop()
    await assert_no_runtime_tasks()


@pytest.mark.asyncio
async def test_stop_uses_one_total_shutdown_deadline():
    class DelayedCloseBot(FakeBot):
        async def close(self) -> None:
            await asyncio.Event().wait()

    runtime = make_runtime(
        make_settings(),
        FakeTokenStore(FakeToken()),
        lambda: DelayedCloseBot(runtime, "hang"),  # type: ignore[arg-type]
    )
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    deadline_budget = runtime.settings.twitch_close_timeout_seconds
    started_at = asyncio.get_running_loop().time()
    await runtime.stop()
    elapsed = asyncio.get_running_loop().time() - started_at
    assert elapsed <= deadline_budget + 0.05
    assert runtime.current_attempt is None
    await assert_no_runtime_tasks()


@pytest.mark.asyncio
async def test_validator_stays_disabled_from_shutdown_start():
    validator = FakeValidator()
    runtime = make_runtime(
        make_settings(),
        FakeTokenStore(FakeToken()),
        lambda: FakeBot(runtime, "hang"),  # type: ignore[arg-type]
        validator,
    )
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    attempt = runtime.current_attempt
    assert attempt is not None
    attempt.bot.close = lambda: asyncio.Event().wait()  # type: ignore[method-assign]
    shutdown = asyncio.create_task(runtime.stop())
    await asyncio.sleep(0)
    assert runtime._stopping  # noqa: SLF001
    assert validator.enabled is False
    await shutdown
    assert validator.enabled is False
    assert validator.calls[-1] is False


@pytest.mark.asyncio
async def test_connected_requires_ready_welcome_and_chat_subscription():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(
        settings,
        store,
        lambda: FakeBot(runtime, "ready_only"),  # type: ignore[arg-type]
    )
    await runtime.start()
    assert await runtime.wait_for_state("starting")
    await asyncio.sleep(0.01)
    attempt = runtime.current_attempt
    assert attempt is not None
    assert attempt.ready is True
    assert attempt.welcome is False
    assert attempt.subscribed is False
    runtime.on_websocket_welcome(attempt.attempt_id)
    await asyncio.sleep(0)
    assert runtime.state == "starting"
    assert not attempt.ready_event.is_set()
    runtime.on_subscription_active(attempt.attempt_id)
    assert await runtime.wait_for_state(CONNECTED)
    await runtime.stop()


@pytest.mark.asyncio
async def test_stale_attempt_cannot_close_or_change_new_attempt():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    bots: list[FakeBot] = []

    def factory():
        bot = FakeBot(runtime, "raise_401" if not bots else "hang")
        bots.append(bot)
        return bot

    runtime = make_runtime(settings, store, factory)
    await runtime.start()
    assert await runtime.wait_for_state(REAUTH_REQUIRED)
    old_attempt_id = runtime._next_attempt_id  # noqa: SLF001
    runtime.on_reauthorization_succeeded("123456")
    assert await runtime.wait_for_state(CONNECTED)
    new_attempt = runtime.current_attempt
    assert new_attempt is not None and new_attempt.attempt_id != old_attempt_id
    new_state = runtime.state
    assert await runtime.request_close("stale", old_attempt_id) is None
    runtime.on_terminal_signal(REAUTH_REQUIRED, attempt_id=old_attempt_id)
    await asyncio.sleep(0)
    assert runtime.current_attempt is new_attempt
    assert runtime.state == new_state
    assert bots[-1].close_calls == 0
    await runtime.stop()


@pytest.mark.asyncio
async def test_single_task_enforced():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(
        settings,
        store,
        lambda: FakeBot(runtime, "hang"),  # type: ignore[arg-type]
    )
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    first = runtime.current_attempt
    second = await runtime._create_attempt()  # noqa: SLF001
    assert second is None
    assert runtime.current_attempt is first
    await runtime.stop()


@pytest.mark.asyncio
async def test_startup_timeout_and_retry():
    settings = make_settings(
        twitch_startup_timeout_seconds=1.0,
        twitch_restart_max_attempts=1,
    )
    store = FakeTokenStore(FakeToken())
    bots: list[FakeBot] = []

    def factory():
        bot = FakeBot(runtime, "never_ready")
        bots.append(bot)
        return bot

    runtime = make_runtime(settings, store, factory)
    await runtime.start()
    assert await runtime.wait_for_state(STARTUP_FAILED, timeout=5.0)
    assert len(bots) >= 2
    await runtime.stop()


@pytest.mark.asyncio
async def test_http_401_marks_reauth_required():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(
        settings,
        store,
        lambda: FakeBot(runtime, "raise_401"),  # type: ignore[arg-type]
    )
    await runtime.start()
    assert await runtime.wait_for_state(REAUTH_REQUIRED)
    await runtime.stop()


@pytest.mark.asyncio
async def test_http_403_ban_marks_chat_user_banned():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(
        settings,
        store,
        lambda: FakeBot(runtime, "raise_403_ban"),  # type: ignore[arg-type]
    )
    await runtime.start()
    assert await runtime.wait_for_state(CHAT_USER_BANNED)
    await runtime.stop()


@pytest.mark.asyncio
async def test_http_403_suspension_marks_account_suspended():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(
        settings,
        store,
        lambda: FakeBot(runtime, "raise_403_suspend"),  # type: ignore[arg-type]
    )
    await runtime.start()
    assert await runtime.wait_for_state(ACCOUNT_SUSPENDED)
    await runtime.stop()


@pytest.mark.asyncio
async def test_http_403_unclear_marks_chat_access_denied():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(
        settings,
        store,
        lambda: FakeBot(runtime, "raise_403_unclear"),  # type: ignore[arg-type]
    )
    await runtime.start()
    assert await runtime.wait_for_state(CHAT_ACCESS_DENIED)
    await runtime.stop()


@pytest.mark.asyncio
async def test_http_403_text_does_not_classify_ban_or_suspension():
    settings = make_settings()
    runtime = make_runtime(
        settings,
        FakeTokenStore(FakeToken()),
        lambda: FakeBot(runtime, "raise_403_unclear"),  # type: ignore[arg-type]
    )
    await runtime.start()
    assert await runtime.wait_for_state(CHAT_ACCESS_DENIED)
    await runtime.stop()


@pytest.mark.asyncio
async def test_reauthorization_from_no_token_restarts_runtime():
    settings = make_settings()
    store = FakeTokenStore(None)
    runtime = make_runtime(settings, store, lambda: FakeBot(runtime))  # type: ignore[arg-type]
    await runtime.start()
    assert await runtime.wait_for_state(NO_TOKEN)
    store.token = FakeToken()
    runtime.on_reauthorization_succeeded("123456")
    assert await runtime.wait_for_state(CONNECTED)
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
    attempt = runtime.current_attempt
    assert attempt is not None
    runtime.on_terminal_signal(TOKEN_PERSIST_FAILED)
    assert await runtime.wait_for_state(TOKEN_PERSIST_FAILED)
    await asyncio.wait_for(attempt.finalize_event.wait(), timeout=2.0)
    assert bots[0].close_calls >= 1
    assert len(bots) == 1
    await runtime.stop()


@pytest.mark.asyncio
async def test_subscription_revoked_mapping():
    settings = make_settings()
    store = FakeTokenStore(FakeToken())
    runtime = make_runtime(
        settings,
        store,
        lambda: FakeBot(runtime, "hang"),  # type: ignore[arg-type]
    )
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
    bots: list[FakeBot] = []

    def factory():
        bot = FakeBot(runtime, "raise_401" if not bots else "hang")
        bots.append(bot)
        return bot

    runtime = make_runtime(settings, store, factory)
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
    runtime = make_runtime(
        settings,
        store,
        lambda: FakeBot(runtime, "hang"),  # type: ignore[arg-type]
        validator,
    )
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    assert validator.enabled is False
    await runtime.stop()
    assert runtime.state == STOPPED
    assert validator.enabled is False
    assert validator.calls[-1] is False
    await runtime.start()
    assert validator.enabled is False


@pytest.mark.asyncio
async def test_runtime_start_pauses_validator_before_connection_attempt():
    settings = make_settings()
    validator = FakeValidator()
    runtime = make_runtime(
        settings,
        FakeTokenStore(FakeToken()),
        lambda: FakeBot(runtime, "hang"),  # type: ignore[arg-type]
        validator,
    )
    await runtime.start()
    assert validator.enabled is False
    assert False in validator.calls
    assert await runtime.wait_for_state(CONNECTED)
    await runtime.stop()


def test_main_lifespan_does_not_control_validator_directly():
    from app.main import lifespan

    tree = ast.parse(inspect.getsource(lifespan))
    direct_enable_calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "set_enabled"
    ]
    assert direct_enable_calls == []


@pytest.mark.asyncio
async def test_shutdown_stops_validator_without_leaving_retry_task():
    class RetryClient:
        def __init__(self) -> None:
            self.calls = 0
            self.first_call = asyncio.Event()

        async def get(self, *args: Any, **kwargs: Any) -> Any:
            self.calls += 1
            self.first_call.set()
            return httpx.Response(500)

    settings = make_settings()
    client = RetryClient()
    validator = PeriodicValidator(
        FakeTokenStore(FakeToken()),  # type: ignore[arg-type]
        "123456",
        "test-client-id",
        client,  # type: ignore[arg-type]
        interval_seconds=0.01,
        retry_backoff_seconds=1.0,
    )
    stop_event = asyncio.Event()
    validator_task = asyncio.create_task(validator.run(stop_event))
    runtime = make_runtime(
        settings,
        FakeTokenStore(FakeToken()),
        lambda: FakeBot(runtime, "hang"),  # type: ignore[arg-type]
        validator,
    )
    await asyncio.wait_for(client.first_call.wait(), timeout=1.0)
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    await runtime.stop()
    stop_event.set()
    await asyncio.wait_for(validator_task, timeout=1.0)
    calls_at_shutdown = client.calls
    await asyncio.sleep(0.03)
    assert validator_task.done()
    assert validator.enabled is False
    assert client.calls == calls_at_shutdown == 1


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
    runtime = SimpleNamespace(on_terminal_signal=lambda r, u, *_: signals.append((r, u)))
    bot = TRLBot(make_settings(), token_store=store, runtime=runtime)
    payload = SimpleNamespace(
        user_id="123456",
        token="x",
        refresh_token=None,
        scopes=[],
        expires_in=None,
    )
    with pytest.raises(TokenPersistError):
        await bot.event_token_refreshed(payload)
    assert signals == [("token_persist_failed", "123456")]


@pytest.mark.asyncio
async def test_event_token_refreshed_save_failure_signals_terminal():
    class FailingStore(FakeTokenStore):
        async def save(self, *args: Any, **kwargs: Any) -> None:
            raise RuntimeError("db down")

    signals: list[tuple[str, str | None]] = []
    runtime = SimpleNamespace(on_terminal_signal=lambda r, u, *_: signals.append((r, u)))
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
    assert any(getattr(record, "message_id", None) == "msg-1" for record in caplog.records)


@pytest.mark.asyncio
async def test_setup_hook_requires_confirmed_chat_subscription():
    store = FakeTokenStore(FakeToken())
    notifications: list[int] = []
    runtime = SimpleNamespace(on_subscription_active=notifications.append)
    bot = TRLBot(make_settings(), token_store=store, runtime=runtime)
    bot.attempt_id = 7
    bot._has_chat_subscription = lambda: False  # type: ignore[method-assign]

    async def no_confirmation(*args: Any, **kwargs: Any) -> None:
        return None

    bot.subscribe_websocket = no_confirmation  # type: ignore[assignment]
    with pytest.raises(RuntimeError, match="did not confirm"):
        await bot.setup_hook()
    assert notifications == []
    assert bot._chat_subscribed is False  # noqa: SLF001


@pytest.mark.asyncio
async def test_setup_hook_notifies_only_after_subscription_confirmation():
    store = FakeTokenStore(FakeToken())
    notifications: list[int] = []
    runtime = SimpleNamespace(on_subscription_active=notifications.append)
    bot = TRLBot(make_settings(), token_store=store, runtime=runtime)
    bot.attempt_id = 9
    bot._has_chat_subscription = lambda: False  # type: ignore[method-assign]

    async def confirmed(*args: Any, **kwargs: Any) -> dict[str, Any]:
        return {"data": [{"type": "channel.chat.message"}]}

    bot.subscribe_websocket = confirmed  # type: ignore[assignment]
    await bot.setup_hook()
    assert notifications == [9]


# ---------------------------------------------------------------------------
# PR #2 review fixes — regression tests
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_schedule_close_wrapper_is_tracked():
    runtime = make_runtime(
        make_settings(),
        FakeTokenStore(FakeToken()),
        lambda: FakeBot(runtime, "hang"),  # type: ignore[arg-type]
    )
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)

    runtime.on_terminal_signal(TOKEN_PERSIST_FAILED)
    tracked = [
        task
        for task in runtime._orchestrators  # noqa: SLF001
        if task.get_name().startswith("twitch-schedule-close-")
    ]
    assert tracked, "scheduled close wrapper must be tracked"

    await runtime.stop()
    await assert_no_runtime_tasks()


@pytest.mark.asyncio
async def test_finalize_respects_deadline_when_lock_is_held():
    runtime = make_runtime(
        make_settings(twitch_close_timeout_seconds=0.5),
        FakeTokenStore(FakeToken()),
        lambda: FakeBot(runtime, "hang"),  # type: ignore[arg-type]
    )
    attempt = await runtime._create_attempt()  # noqa: SLF001
    assert attempt is not None

    lock = runtime._task_lock  # noqa: SLF001
    await lock.acquire()
    try:
        started = asyncio.get_running_loop().time()
        await runtime._finalize_attempt(  # noqa: SLF001
            attempt, deadline=started + 0.1
        )
        elapsed = asyncio.get_running_loop().time() - started
    finally:
        lock.release()

    assert elapsed <= 0.1 + 0.05
    assert attempt.finalized is True
    assert attempt.finalize_event.is_set()
    assert runtime.current_attempt is None

    if attempt.task is not None:
        attempt.task.cancel()
        try:
            await attempt.task
        except asyncio.CancelledError:
            pass


@pytest.mark.asyncio
async def test_reauthorization_after_stop_is_noop():
    runtime = make_runtime(
        make_settings(),
        FakeTokenStore(FakeToken()),
        lambda: FakeBot(runtime, "hang"),  # type: ignore[arg-type]
    )
    await runtime.start()
    assert await runtime.wait_for_state(CONNECTED)
    await runtime.stop()

    runtime.on_reauthorization_succeeded("123456")
    await asyncio.sleep(0)
    assert runtime.state == STOPPED
    assert runtime.current_attempt is None


@pytest.mark.asyncio
async def test_reauthorization_while_new_attempt_connected_is_noop():
    bots: list[FakeBot] = []

    def factory():
        bot = FakeBot(runtime, "raise_401" if not bots else "hang")
        bots.append(bot)
        return bot

    runtime = make_runtime(make_settings(), FakeTokenStore(FakeToken()), factory)
    await runtime.start()
    assert await runtime.wait_for_state(REAUTH_REQUIRED)
    runtime.on_reauthorization_succeeded("123456")
    assert await runtime.wait_for_state(CONNECTED)
    attempt = runtime.current_attempt
    assert attempt is not None

    runtime.on_reauthorization_succeeded("123456")
    await asyncio.sleep(0)
    assert runtime.current_attempt is attempt
    assert runtime.state == CONNECTED
    await runtime.stop()


def test_reauthorization_is_ignored_while_stopping():
    runtime = make_runtime(
        make_settings(),
        FakeTokenStore(FakeToken()),
        lambda: FakeBot(runtime, "hang"),  # type: ignore[arg-type]
    )
    runtime._stopping = True  # noqa: SLF001
    runtime.state = NO_TOKEN
    runtime._reauth_event.clear()  # noqa: SLF001

    runtime.on_reauthorization_succeeded("123456")

    assert runtime._reauth_event.is_set() is False  # noqa: SLF001
