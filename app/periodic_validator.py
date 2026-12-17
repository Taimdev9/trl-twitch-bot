"""Hourly OAuth token validation via the Twitch API directly (HTTPX).

Phase 3 adds runtime-controlled enable/disable. The runtime is the sole owner
of when this validator may run; the validator has no autonomous resume logic.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Awaitable, Callable

import httpx

from app.token_store import StoredToken, TokenStore

logger = logging.getLogger(__name__)

VALIDATE_URL = "https://id.twitch.tv/oauth2/validate"

STATUS_NOT_CONFIGURED = "not_configured"
STATUS_VALID = "valid"
STATUS_REAUTH_REQUIRED = "reauth_required"
STATUS_UNKNOWN = "unknown"


def _parse_retry_after(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return max(float(value), 0.0)
    except ValueError:
        pass
    try:
        dt = parsedate_to_datetime(value)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return max((dt - datetime.now(timezone.utc)).total_seconds(), 0.0)
    except Exception:  # noqa: BLE001
        return None


class PeriodicValidator:
    """Validate the stored OAuth token.

    Policy:
    - HTTP 401 -> immediately ``reauth_required`` (no retry).
    - Network errors and HTTP 5xx -> up to ``max_attempts`` retries.
    - HTTP 429 -> honour ``Retry-After`` when present, then retry.
    - Never performs a manual token refresh.
    - ``validate_once`` is serialised via an ``asyncio.Lock``.
    - The runtime controls whether the validator may run via ``set_enabled``.
    """

    def __init__(
        self,
        token_store: TokenStore,
        expected_broadcaster_id: str,
        client_id: str,
        http_client: httpx.AsyncClient,
        interval_seconds: float = 3600.0,
        max_attempts: int = 3,
        retry_backoff_seconds: float = 1.0,
        max_retry_after_seconds: float = 60.0,
        sleep: Callable[[float], Awaitable[None]] | None = None,
    ) -> None:
        self._token_store = token_store
        self._expected_broadcaster_id = expected_broadcaster_id
        self._client_id = client_id
        self._http_client = http_client
        self._interval_seconds = interval_seconds
        self._max_attempts = max(1, max_attempts)
        self._retry_backoff_seconds = retry_backoff_seconds
        self._max_retry_after_seconds = max_retry_after_seconds
        self._sleep = sleep or asyncio.sleep
        self._lock = asyncio.Lock()
        self._enabled_event = asyncio.Event()
        self._enabled_event.set()
        self._generation = 0
        self._generation_event = asyncio.Event()
        self.status = STATUS_NOT_CONFIGURED

    def set_enabled(self, enabled: bool) -> None:
        """Allow or prevent validation. Called only by the TwitchRuntime."""
        if self._enabled_event.is_set() == enabled:
            return
        previous_generation_event = self._generation_event
        self._generation += 1
        self._generation_event = asyncio.Event()
        if enabled:
            self._enabled_event.set()
        else:
            self._enabled_event.clear()
        previous_generation_event.set()

    @property
    def enabled(self) -> bool:
        return self._enabled_event.is_set()

    def _set_status(self, status: str) -> str:
        if status != self.status:
            logger.info(
                "OAuth status changed",
                extra={"event": "oauth_status_changed", "status": status},
            )
        self.status = status
        return status

    async def validate_once(self) -> str:
        async with self._lock:
            if not self._enabled_event.is_set():
                return self.status

            generation = self._generation
            token = await self._token_store.load_primary()
            if not self._generation_is_current(generation):
                return self.status
            if token is None:
                latest_token = await self._token_store.load_primary()
                if not self._generation_is_current(generation):
                    return self.status
                if latest_token is not None:
                    token = latest_token
                else:
                    return self._set_status(STATUS_NOT_CONFIGURED)

            attempt = 0
            while True:
                if not await self._token_is_current(generation, token):
                    return self.status
                attempt += 1
                try:
                    response = await self._http_client.get(
                        VALIDATE_URL,
                        headers={"Authorization": f"OAuth {token.access_token}"},
                    )
                except httpx.TransportError:
                    logger.warning(
                        "OAuth validation network error",
                        extra={"event": "oauth_validate_network_error", "attempt": attempt},
                    )
                    if attempt >= self._max_attempts:
                        return await self._set_status_if_current(
                            STATUS_UNKNOWN, generation, token
                        )
                    if not await self._retry_if_current(
                        self._retry_backoff_seconds, generation, token
                    ):
                        return self.status
                    continue

                if response.status_code == 200:
                    try:
                        data = response.json()
                    except ValueError:
                        return await self._set_status_if_current(
                            STATUS_UNKNOWN, generation, token
                        )
                    if not isinstance(data, dict):
                        return await self._set_status_if_current(
                            STATUS_UNKNOWN, generation, token
                        )
                    if (
                        data.get("client_id") != self._client_id
                        or data.get("user_id") != self._expected_broadcaster_id
                    ):
                        logger.error(
                            "OAuth validation identity mismatch",
                            extra={"event": "oauth_validate_identity_mismatch"},
                        )
                        return await self._set_status_if_current(
                            STATUS_REAUTH_REQUIRED, generation, token
                        )
                    expires_in = data.get("expires_in")
                    if isinstance(expires_in, int):
                        update_if_current = getattr(
                            self._token_store, "update_expiry_if_current", None
                        )
                        if update_if_current is not None:
                            updated = await update_if_current(
                                token.user_id,
                                token.access_token,
                                token.refresh_token,
                                expires_in,
                            )
                            if not updated:
                                return self.status
                        else:
                            if not await self._token_is_current(generation, token):
                                return self.status
                            await self._token_store.update_expiry(
                                token.user_id, expires_in
                            )
                    if not self._generation_is_current(generation):
                        return self.status
                    return self._set_status(STATUS_VALID)

                if response.status_code == 401:
                    return await self._set_status_if_current(
                        STATUS_REAUTH_REQUIRED, generation, token
                    )

                if response.status_code == 429:
                    retry_after = _parse_retry_after(response.headers.get("retry-after"))
                    logger.warning(
                        "OAuth validation rate limited",
                        extra={"event": "oauth_validate_rate_limited", "attempt": attempt},
                    )
                    if attempt >= self._max_attempts:
                        return await self._set_status_if_current(
                            STATUS_UNKNOWN, generation, token
                        )
                    delay = (
                        retry_after
                        if retry_after is not None
                        else self._retry_backoff_seconds
                    )
                    if not await self._retry_if_current(
                        min(delay, self._max_retry_after_seconds), generation, token
                    ):
                        return self.status
                    continue

                if 500 <= response.status_code < 600:
                    logger.warning(
                        "OAuth validation server error",
                        extra={
                            "event": "oauth_validate_server_error",
                            "attempt": attempt,
                            "status": response.status_code,
                        },
                    )
                    if attempt >= self._max_attempts:
                        return await self._set_status_if_current(
                            STATUS_UNKNOWN, generation, token
                        )
                    if not await self._retry_if_current(
                        self._retry_backoff_seconds, generation, token
                    ):
                        return self.status
                    continue

                logger.error(
                    "OAuth validation returned an unexpected status",
                    extra={
                        "event": "oauth_validate_unexpected_status",
                        "status": response.status_code,
                    },
                )
                return await self._set_status_if_current(
                    STATUS_REAUTH_REQUIRED, generation, token
                )

    def _generation_is_current(self, generation: int) -> bool:
        return (
            self._enabled_event.is_set()
            and self._generation == generation
        )

    async def _token_is_current(
        self, generation: int, token: StoredToken
    ) -> bool:
        if not self._generation_is_current(generation):
            return False
        latest = await self._token_store.load_primary()
        if not self._generation_is_current(generation) or latest is None:
            return False
        return (
            latest.user_id == token.user_id
            and latest.access_token == token.access_token
            and latest.refresh_token == token.refresh_token
        )

    async def _set_status_if_current(
        self, status: str, generation: int, token: StoredToken
    ) -> str:
        if not await self._token_is_current(generation, token):
            return self.status
        return self._set_status(status)

    async def _retry_if_current(
        self, delay: float, generation: int, token: object
    ) -> bool:
        if not await self._token_is_current(generation, token):
            return False

        generation_event = self._generation_event
        sleep_task = asyncio.create_task(self._sleep(delay))
        generation_task = asyncio.create_task(generation_event.wait())
        try:
            await asyncio.wait(
                {sleep_task, generation_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            for task in (sleep_task, generation_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(sleep_task, generation_task, return_exceptions=True)
        return await self._token_is_current(generation, token)

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            if not self._enabled_event.is_set():
                stop_wait = asyncio.create_task(stop_event.wait())
                enabled_wait = asyncio.create_task(self._enabled_event.wait())
                try:
                    await asyncio.wait(
                        {stop_wait, enabled_wait},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    for task in (stop_wait, enabled_wait):
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(
                        stop_wait, enabled_wait, return_exceptions=True
                    )
                continue

            await self.validate_once()
            if stop_event.is_set():
                break

            generation_event = self._generation_event
            interval_wait = asyncio.create_task(
                asyncio.sleep(self._interval_seconds)
            )
            stop_wait = asyncio.create_task(stop_event.wait())
            generation_wait = asyncio.create_task(generation_event.wait())
            try:
                await asyncio.wait(
                    {interval_wait, stop_wait, generation_wait},
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                for task in (interval_wait, stop_wait, generation_wait):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(
                    interval_wait, stop_wait, generation_wait, return_exceptions=True
                )
