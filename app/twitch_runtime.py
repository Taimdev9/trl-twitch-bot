"""Sole supervisor for the TwitchIO bot lifecycle.

Owns attempt creation, single-task enforcement, startup timeout, restart
backoff, deadlock-safe close, terminal states, and PeriodicValidator pause
and resume policy.

Detached tasks
--------------
An attempt task that ignores cancellation remains alive after ``stop()``
returns, but it is isolated: ``attempt.finalized`` is set, ``_current_attempt``
is cleared, and every callback (``on_ready``, ``on_websocket_welcome``,
``on_subscription_active``, ``on_terminal_signal``, ``on_subscription_revoked``,
``_set_attempt_state``, ``_set_state``) verifies attempt identity and
finalization before mutating runtime state. Such a task can never close,
reconnect, or change the state of a newer attempt.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Any, Callable

logger = logging.getLogger(__name__)

# States
DISABLED = "disabled"
NO_TOKEN = "no_token"
CONFIGURATION_ERROR = "configuration_error"
TOKEN_READY = "token_ready"
STARTING = "starting"
CONNECTED = "connected"
STARTUP_TIMEOUT = "startup_timeout"
RECONNECTING = "reconnecting"
REAUTH_REQUIRED = "reauth_required"
CHAT_USER_BANNED = "chat_user_banned"
ACCOUNT_SUSPENDED = "account_suspended"
CHAT_ACCESS_DENIED = "chat_access_denied"
SUBSCRIPTION_ERROR = "subscription_error"
TOKEN_PERSIST_FAILED = "token_persist_failed"
STARTUP_FAILED = "startup_failed"
ERROR = "error"
STOPPED = "stopped"

ALLOWED_VALIDATOR_STATES = frozenset({DISABLED, NO_TOKEN, STOPPED})
AUTH_TERMINAL_STATES = frozenset({REAUTH_REQUIRED, TOKEN_PERSIST_FAILED, STARTUP_FAILED})
NON_RETRYABLE_STATES = frozenset(
    {
        REAUTH_REQUIRED,
        CHAT_USER_BANNED,
        ACCOUNT_SUSPENDED,
        CHAT_ACCESS_DENIED,
        SUBSCRIPTION_ERROR,
        TOKEN_PERSIST_FAILED,
        STARTUP_FAILED,
        CONFIGURATION_ERROR,
    }
)
RETRYABLE_STATES = frozenset({RECONNECTING, STARTUP_TIMEOUT, ERROR})


@dataclass
class Attempt:
    attempt_id: int
    bot: Any | None = None
    task: asyncio.Task[Any] | None = None
    ready: bool = False
    welcome: bool = False
    subscribed: bool = False
    closing: bool = False
    finalized: bool = False
    close_reason: str | None = None
    error: str | None = None
    ready_event: asyncio.Event = field(default_factory=asyncio.Event)
    finalize_event: asyncio.Event = field(default_factory=asyncio.Event)


class TwitchRuntime:
    """Sole supervisor for the TwitchIO bot lifecycle.

    Detached tasks
    --------------
    An attempt task that ignores cancellation remains alive after ``stop()``
    returns, but it is isolated: ``attempt.finalized`` is set,
    ``_current_attempt`` is cleared, and every callback verifies attempt
    identity and finalization before mutating runtime state. Such a task can
    never close, reconnect, or change the state of a newer attempt.
    """

    def __init__(
        self,
        *,
        settings: Any,
        token_store: Any | None,
        bot_factory: Callable[[], Any],
        validator: Any | None = None,
    ) -> None:
        self.settings = settings
        self._token_store = token_store
        self._bot_factory = bot_factory
        self._validator = validator
        self.state = DISABLED if not settings.twitch_enabled else NO_TOKEN
        self._stopping = False
        self._current_attempt: Attempt | None = None
        self._bot: Any | None = None
        self._next_attempt_id = 0
        self._restart_count = 0
        self._task_lock = asyncio.Lock()
        self._stop_event = asyncio.Event()
        self._reauth_event = asyncio.Event()
        self._supervisor_task: asyncio.Task[Any] | None = None
        self._orchestrators: set[asyncio.Task[Any]] = set()
        self._maybe_resume_validator()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------
    @property
    def current_attempt(self) -> Attempt | None:
        return self._current_attempt

    async def start(self) -> None:
        if self._stopping:
            return
        if self._supervisor_task is not None and not self._supervisor_task.done():
            return
        if self._validator is not None:
            self._validator.set_enabled(False)
        self._supervisor_task = asyncio.create_task(
            self._supervise(), name="twitch-runtime-supervisor"
        )

    async def stop(self) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.settings.twitch_close_timeout_seconds
        self._stopping = True
        self._stop_event.set()
        self._reauth_event.set()
        self._maybe_resume_validator()
        attempt = self._current_attempt
        task = self._supervisor_task
        try:
            if attempt is not None:
                attempt.error = STOPPED
                attempt.ready_event.set()
                await self._request_close_and_wait(attempt, STOPPED, deadline)
            if task is not None:
                if await self._wait_task_until(task, deadline):
                    self._observe_task_result(task, "runtime supervisor")
                else:
                    task.cancel()
            for orchestrator in tuple(self._orchestrators):
                if orchestrator.done():
                    self._observe_task_result(orchestrator, "close orchestrator")
                elif not await self._wait_task_until(orchestrator, deadline):
                    orchestrator.cancel()
            if (
                attempt is not None
                and attempt.task is not None
                and not attempt.task.done()
            ):
                attempt.task.cancel()
        finally:
            if task is not None and not task.done():
                task.cancel()
            if attempt is not None:
                await self._finalize_attempt(attempt, deadline)
            for background_task in tuple(self._orchestrators):
                if not background_task.done():
                    background_task.cancel()
            self._set_state(STOPPED)

    async def wait_for_state(self, state: str, timeout: float = 2.0) -> bool:
        async def _poll() -> None:
            while self.state != state:
                await asyncio.sleep(0.01)

        try:
            await asyncio.wait_for(_poll(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    # ------------------------------------------------------------------
    # Callbacks from the bot
    # ------------------------------------------------------------------
    def on_ready(self, attempt_id: int) -> None:
        attempt = self._active_attempt(attempt_id)
        if attempt is not None:
            attempt.ready = True
            self._maybe_complete_ready(attempt)

    def on_websocket_welcome(self, attempt_id: int) -> None:
        attempt = self._active_attempt(attempt_id)
        if attempt is not None:
            attempt.welcome = True
            self._maybe_complete_ready(attempt)

    def on_subscription_active(self, attempt_id: int) -> None:
        attempt = self._active_attempt(attempt_id)
        if attempt is not None:
            attempt.subscribed = True
            self._maybe_complete_ready(attempt)

    def _active_attempt(self, attempt_id: int) -> Attempt | None:
        attempt = self._current_attempt
        if (
            attempt is None
            or attempt.attempt_id != attempt_id
            or attempt.finalized
            or attempt.closing
        ):
            return None
        return attempt

    def on_terminal_signal(
        self,
        reason: str,
        user_id: str | None = None,
        attempt_id: int | None = None,
    ) -> None:
        attempt = self._current_attempt
        if (
            attempt is None
            or (attempt_id is not None and attempt.attempt_id != attempt_id)
            or attempt.finalized
            or attempt.closing
            or self._stopping
        ):
            return
        attempt.error = reason
        attempt.ready_event.set()
        self._set_state(reason)
        logger.critical(
            "Terminal Twitch signal received",
            extra={"event": "twitch_terminal_signal", "state": reason, "user_id": user_id},
        )
        self._schedule_close(reason, attempt.attempt_id)

    def on_subscription_revoked(
        self,
        status: str | None,
        attempt_id: int | None = None,
    ) -> None:
        attempt = self._current_attempt
        if (
            attempt is None
            or (attempt_id is not None and attempt.attempt_id != attempt_id)
            or attempt.finalized
            or attempt.closing
            or self._stopping
        ):
            return
        state = _map_revocation_status(status)
        attempt.error = state
        attempt.ready_event.set()
        self._set_state(state)
        self._schedule_close(state, attempt.attempt_id)

    def on_reauthorization_succeeded(self, user_id: str | None = None) -> None:
        if self._stopping:
            return
        if self.settings.twitch_enabled and (
            self.state == NO_TOKEN or self.state in AUTH_TERMINAL_STATES
        ):
            logger.info(
                "Reauthorization succeeded; clearing terminal state",
                extra={"event": "twitch_reauth_succeeded", "user_id": user_id},
            )
            self._reauth_event.set()

    # ------------------------------------------------------------------
    # Supervisor
    # ------------------------------------------------------------------
    async def _supervise(self) -> None:
        try:
            while not self._stop_event.is_set():
                if not self.settings.twitch_enabled:
                    self._set_state(DISABLED)
                    return
                token = None
                if self._token_store is not None:
                    try:
                        token = await self._token_store.load_primary()
                    except Exception:  # noqa: BLE001
                        logger.exception(
                            "Failed to load token from store",
                            extra={"event": "token_load_failed"},
                        )
                        self._set_state(TOKEN_PERSIST_FAILED)
                        await self._wait_for_reauth_or_stop()
                        continue
                if token is None:
                    self._set_state(NO_TOKEN)
                    await self._wait_for_reauth_or_stop()
                    continue
                if not self.settings.twitch_account_ids_match:
                    self._set_state(CONFIGURATION_ERROR)
                    return
                await self._run_attempt()
                if self._stop_event.is_set():
                    self._set_state(STOPPED)
                    return
                if self.state in NON_RETRYABLE_STATES:
                    await self._wait_for_reauth_or_stop()
                    continue
                if self.state == STARTUP_FAILED:
                    return
                if self._restart_count > self.settings.twitch_restart_max_attempts:
                    self._set_state(STARTUP_FAILED)
                    return
                await self._sleep_or_stop(self._backoff_delay())
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            logger.exception(
                "Twitch runtime supervisor crashed",
                extra={"event": "runtime_crash"},
            )
            self._set_state(ERROR)

    async def _run_attempt(self) -> None:
        attempt = await self._create_attempt()
        if attempt is None:
            return
        try:
            await asyncio.wait_for(
                attempt.ready_event.wait(),
                timeout=self.settings.twitch_startup_timeout_seconds,
            )
        except asyncio.TimeoutError:
            self._set_attempt_state(attempt, STARTUP_TIMEOUT)
            await self._request_close_and_wait(attempt, STARTUP_TIMEOUT)
            self._restart_count += 1
            return
        if attempt.error is not None:
            self._set_attempt_state(
                attempt,
                STOPPED if attempt.error == STOPPED else attempt.error,
            )
            await self._request_close_and_wait(attempt, attempt.error)
            if attempt.error in RETRYABLE_STATES:
                self._restart_count += 1
            return
        self._set_attempt_state(attempt, CONNECTED)
        try:
            if attempt.task is not None:
                await attempt.task
        except asyncio.CancelledError:
            current_task = asyncio.current_task()
            if current_task is not None and current_task.cancelling():
                raise
        if attempt.error is not None:
            self._set_attempt_state(attempt, attempt.error)
            if attempt.error in RETRYABLE_STATES:
                self._restart_count += 1
            await self._finalize_attempt(attempt)
        elif self._stop_event.is_set():
            self._set_attempt_state(attempt, STOPPED)
            await self._finalize_attempt(attempt)
        elif (
            self._is_current_attempt(attempt)
            and self.state not in NON_RETRYABLE_STATES
        ):
            self._set_attempt_state(attempt, RECONNECTING)
            self._restart_count += 1
            await self._finalize_attempt(attempt)
        else:
            await self._finalize_attempt(attempt)

    # ------------------------------------------------------------------
    # Attempt lifecycle
    # ------------------------------------------------------------------
    async def _create_attempt(self) -> Attempt | None:
        async with self._task_lock:
            if (
                self._stopping
                or self._stop_event.is_set()
                or (
                    self._current_attempt is not None
                    and not self._current_attempt.finalized
                )
            ):
                logger.warning(
                    "Refusing to start a new attempt while the previous one is active",
                    extra={"event": "attempt_start_refused"},
                )
                return None
            self._next_attempt_id += 1
            attempt_id = self._next_attempt_id
            bot = self._bot_factory()
            bot.attempt_id = attempt_id
            attempt = Attempt(attempt_id=attempt_id, bot=bot)
            self._current_attempt = attempt
            task = asyncio.create_task(
                self._execute_attempt(attempt, bot),
                name=f"twitch-bot-attempt-{attempt_id}",
            )
            attempt.task = task
            task.add_done_callback(lambda _t, item=attempt: self._schedule_finalize(item))
            self._set_state(STARTING)
            return attempt

    async def _execute_attempt(self, attempt: Attempt, bot: Any) -> None:
        try:
            await bot.start(
                with_adapter=False,
                load_tokens=True,
                save_tokens=False,
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            attempt.error = self._classify_error(exc)
            logger.error(
                "Twitch bot attempt failed",
                extra={
                    "event": "bot_attempt_failed",
                    "attempt_id": attempt.attempt_id,
                    "classified_state": attempt.error,
                    "exception_type": type(exc).__name__,
                },
            )
            attempt.ready_event.set()
        else:
            if not attempt.ready_event.is_set():
                attempt.error = RECONNECTING
                attempt.ready_event.set()

    def _classify_error(self, exc: Exception) -> str:
        status = getattr(exc, "status", None)
        if status == 401:
            return REAUTH_REQUIRED
        if status == 403:
            extra = getattr(exc, "extra", None)
            code = None
            if isinstance(extra, dict):
                for key in ("code", "error_code", "error"):
                    value = extra.get(key)
                    if isinstance(value, str):
                        code = value.strip().lower().replace("-", "_")
                        break
            if code in {"chat_user_banned", "user_banned", "banned_user"}:
                return CHAT_USER_BANNED
            if code in {
                "account_suspended",
                "user_suspended",
                "suspended_account",
            }:
                return ACCOUNT_SUSPENDED
            return CHAT_ACCESS_DENIED
        if isinstance(status, int) and 500 <= status < 600:
            return RECONNECTING
        name = type(exc).__name__
        if name == "MissingChatScopeError":
            return REAUTH_REQUIRED
        if name == "TokenPersistError":
            return TOKEN_PERSIST_FAILED
        if isinstance(exc, (asyncio.TimeoutError, ConnectionError, OSError)):
            return RECONNECTING
        return RECONNECTING

    def _schedule_finalize(self, attempt: Attempt) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            attempt.finalized = True
            attempt.finalize_event.set()
            if self._current_attempt is attempt:
                self._current_attempt = None
            return
        loop.create_task(self._finalize_attempt(attempt))

    def _finalize_attempt_locked(self, attempt: Attempt) -> None:
        if not attempt.finalized:
            attempt.finalized = True
            attempt.finalize_event.set()
        if self._current_attempt is attempt:
            self._current_attempt = None
        self._maybe_resume_validator()

    async def _finalize_attempt(
        self,
        attempt: Attempt,
        deadline: float | None = None,
    ) -> None:
        try:
            if deadline is None:
                async with self._task_lock:
                    self._finalize_attempt_locked(attempt)
            else:
                timeout = max(deadline - asyncio.get_running_loop().time(), 0.0)
                acquired = False
                if timeout > 0:
                    try:
                        await asyncio.wait_for(
                            self._task_lock.acquire(), timeout=timeout
                        )
                        acquired = True
                    except asyncio.TimeoutError:
                        logger.warning(
                            "Finalization lock wait exceeded shutdown deadline",
                            extra={
                                "event": "finalize_lock_timeout",
                                "attempt_id": attempt.attempt_id,
                            },
                        )
                try:
                    self._finalize_attempt_locked(attempt)
                finally:
                    if acquired:
                        self._task_lock.release()
        except Exception:  # noqa: BLE001
            logger.exception(
                "Attempt finalizer failed",
                extra={"event": "attempt_finalize_failed", "attempt_id": attempt.attempt_id},
            )
            attempt.finalized = True
            attempt.finalize_event.set()
            if self._current_attempt is attempt:
                self._current_attempt = None
            try:
                self._maybe_resume_validator()
            except Exception:  # noqa: BLE001
                logger.exception(
                    "Could not update validator state after finalization",
                    extra={
                        "event": "validator_state_update_failed",
                        "attempt_id": attempt.attempt_id,
                    },
                )

    # ------------------------------------------------------------------
    # Close orchestration (deadlock-safe, idempotent per attempt)
    # ------------------------------------------------------------------
    async def request_close(
        self,
        reason: str,
        attempt_id: int | None = None,
    ) -> asyncio.Task[Any] | None:
        attempt = self._current_attempt
        if attempt is None or (
            attempt_id is not None and attempt.attempt_id != attempt_id
        ):
            return None
        return await self._request_close_attempt(attempt, reason)

    async def _request_close_attempt(
        self,
        attempt: Attempt,
        reason: str,
        deadline: float | None = None,
    ) -> asyncio.Task[Any] | None:
        if (
            self._current_attempt is not attempt
            or attempt.finalized
            or attempt.closing
        ):
            return None
        attempt.closing = True
        attempt.close_reason = reason
        if deadline is None:
            deadline = (
                asyncio.get_running_loop().time()
                + self.settings.twitch_close_timeout_seconds
            )
        orchestrator = asyncio.create_task(
            self._do_close(attempt, deadline),
            name=f"twitch-close-{attempt.attempt_id}",
        )
        self._track_task(orchestrator)
        return orchestrator

    async def _do_close(self, attempt: Attempt, deadline: float) -> None:
        bot = attempt.bot
        if bot is not None:
            close_task = asyncio.create_task(
                bot.close(),
                name=f"twitch-bot-close-{attempt.attempt_id}",
            )
            self._track_task(close_task)
            try:
                finished = await self._wait_task_until(
                    close_task,
                    min(
                        deadline,
                        asyncio.get_running_loop().time()
                        + self.settings.twitch_close_timeout_seconds,
                    ),
                )
            except asyncio.CancelledError:
                close_task.cancel()
                raise
            if not finished:
                close_task.cancel()
                logger.warning(
                    "Bot close timed out",
                    extra={
                        "event": "bot_close_timeout",
                        "attempt_id": attempt.attempt_id,
                    },
                )
            else:
                self._observe_task_result(close_task, "bot close")
        task = attempt.task
        if task is not None and not task.done():
            task.cancel()
            if await self._wait_task_until(task, deadline):
                self._observe_task_result(task, "bot attempt")

    def _schedule_close(self, reason: str, attempt_id: int) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        task = loop.create_task(
            self.request_close(reason, attempt_id),
            name=f"twitch-schedule-close-{attempt_id}",
        )
        self._track_task(task)

    async def _request_close_and_wait(
        self,
        attempt: Attempt,
        reason: str,
        deadline: float | None = None,
    ) -> None:
        if deadline is None:
            deadline = (
                asyncio.get_running_loop().time()
                + self.settings.twitch_close_timeout_seconds
            )
        orchestrator = await self._request_close_attempt(attempt, reason, deadline)
        if orchestrator is not None:
            if not await self._wait_task_until(orchestrator, deadline):
                orchestrator.cancel()
        if attempt.task is not None:
            if not attempt.task.done():
                attempt.task.cancel()
            if await self._wait_task_until(attempt.task, deadline):
                self._observe_task_result(attempt.task, "bot attempt")
        await self._finalize_attempt(attempt, deadline)

    async def _wait_task_until(
        self,
        task: asyncio.Task[Any],
        deadline: float,
    ) -> bool:
        if task.done():
            return True
        timeout = max(deadline - asyncio.get_running_loop().time(), 0.0)
        if timeout <= 0:
            return False
        done, _ = await asyncio.wait({task}, timeout=timeout)
        return task in done

    def _track_task(self, task: asyncio.Task[Any]) -> None:
        self._orchestrators.add(task)
        task.add_done_callback(self._on_tracked_task_done)

    def _on_tracked_task_done(self, task: asyncio.Task[Any]) -> None:
        self._orchestrators.discard(task)
        self._observe_task_result(task, "background close")

    @staticmethod
    def _observe_task_result(task: asyncio.Task[Any], task_name: str) -> None:
        if task.cancelled():
            return
        try:
            task.result()
        except asyncio.CancelledError:
            return
        except Exception:
            logger.exception(
                "Background shutdown task failed",
                extra={"event": "shutdown_task_failed", "task_name": task_name},
            )

    # ------------------------------------------------------------------
    # Validator ownership
    # ------------------------------------------------------------------
    def _maybe_resume_validator(self) -> None:
        if self._validator is None:
            return
        attempt = self._current_attempt
        attempt_done = attempt is None or attempt.finalized
        allowed = (
            not self._stopping
            and not self._stop_event.is_set()
            and self.state in ALLOWED_VALIDATOR_STATES
            and attempt_done
        )
        self._validator.set_enabled(allowed)

    def _set_state(self, state: str) -> None:
        if self._stopping and state != STOPPED:
            return
        if state != self.state:
            logger.info(
                "Twitch runtime state changed",
                extra={"event": "twitch_state_changed", "state": state},
            )
        self.state = state
        self._maybe_resume_validator()

    def _is_current_attempt(self, attempt: Attempt) -> bool:
        return self._current_attempt is attempt and not attempt.finalized

    def _set_attempt_state(self, attempt: Attempt, state: str) -> None:
        if self._is_current_attempt(attempt):
            self._set_state(state)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    def _maybe_complete_ready(self, attempt: Attempt) -> None:
        if attempt.ready and attempt.welcome and attempt.subscribed:
            attempt.ready_event.set()

    async def _wait_for_reauth_or_stop(self) -> None:
        if self._stop_event.is_set():
            return
        if self._reauth_event.is_set():
            self._consume_reauthorization()
            return
        stop_wait = asyncio.create_task(self._stop_event.wait())
        reauth_wait = asyncio.create_task(self._reauth_event.wait())
        try:
            await asyncio.wait(
                {stop_wait, reauth_wait},
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            for task in (stop_wait, reauth_wait):
                if not task.done():
                    task.cancel()
            await asyncio.gather(stop_wait, reauth_wait, return_exceptions=True)
        if self._reauth_event.is_set() and not self._stop_event.is_set():
            self._consume_reauthorization()

    def _consume_reauthorization(self) -> None:
        self._reauth_event.clear()
        self._restart_count = 0
        self._set_state(TOKEN_READY)

    async def _sleep_or_stop(self, delay: float) -> None:
        try:
            await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
        except asyncio.TimeoutError:
            pass

    def _backoff_delay(self) -> float:
        values = self.settings.twitch_restart_backoff_list
        index = min(max(self._restart_count - 1, 0), len(values) - 1)
        return values[index]


def _map_revocation_status(status: str | None) -> str:
    mapping = {
        "authorization_revoked": REAUTH_REQUIRED,
        "chat_user_banned": CHAT_USER_BANNED,
        "user_removed": CHAT_ACCESS_DENIED,
        "version_removed": SUBSCRIPTION_ERROR,
        "notification_failures_exceeded": SUBSCRIPTION_ERROR,
    }
    return mapping.get(status or "", CHAT_ACCESS_DENIED)
