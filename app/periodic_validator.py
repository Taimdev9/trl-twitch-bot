"""Hourly OAuth token validation via the Twitch API directly (HTTPX).

No TwitchIO client lifecycle is used in Phase 2. This module never performs
a manual refresh; TwitchIO token management is deferred to Phase 3.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Awaitable, Callable

import httpx

from app.token_store import TokenStore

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
    """Validate the stored OAuth token at startup and every hour.

    Policy:
    - HTTP 401 -> immediately ``reauth_required`` (no retry).
    - Network errors and HTTP 5xx -> up to ``max_attempts`` retries.
    - HTTP 429 -> honour ``Retry-After`` when present, then retry.
    - Never performs a manual token refresh.
    - ``validate_once`` is serialised via an ``asyncio.Lock`` so concurrent
      triggers (startup task + hourly task + tests) do not interleave
      state transitions.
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
        self.status = STATUS_NOT_CONFIGURED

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
            token = await self._token_store.load_primary()
            if token is None:
                return self._set_status(STATUS_NOT_CONFIGURED)

            attempt = 0
            while True:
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
                        return self._set_status(STATUS_UNKNOWN)
                    await self._sleep(self._retry_backoff_seconds)
                    continue

                if response.status_code == 200:
                    try:
                        data = response.json()
                    except ValueError:
                        return self._set_status(STATUS_UNKNOWN)
                    if (
                        data.get("client_id") != self._client_id
                        or data.get("user_id") != self._expected_broadcaster_id
                    ):
                        logger.error(
                            "OAuth validation identity mismatch",
                            extra={"event": "oauth_validate_identity_mismatch"},
                        )
                        return self._set_status(STATUS_REAUTH_REQUIRED)
                    expires_in = data.get("expires_in")
                    if isinstance(expires_in, int):
                        await self._token_store.update_expiry(token.user_id, expires_in)
                    return self._set_status(STATUS_VALID)

                if response.status_code == 401:
                    return self._set_status(STATUS_REAUTH_REQUIRED)

                if response.status_code == 429:
                    retry_after = _parse_retry_after(response.headers.get("retry-after"))
                    logger.warning(
                        "OAuth validation rate limited",
                        extra={"event": "oauth_validate_rate_limited", "attempt": attempt},
                    )
                    if attempt >= self._max_attempts:
                        return self._set_status(STATUS_UNKNOWN)
                    delay = (
                        retry_after
                        if retry_after is not None
                        else self._retry_backoff_seconds
                    )
                    await self._sleep(min(delay, self._max_retry_after_seconds))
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
                        return self._set_status(STATUS_UNKNOWN)
                    await self._sleep(self._retry_backoff_seconds)
                    continue

                logger.error(
                    "OAuth validation returned an unexpected status",
                    extra={
                        "event": "oauth_validate_unexpected_status",
                        "status": response.status_code,
                    },
                )
                return self._set_status(STATUS_REAUTH_REQUIRED)

    async def run(self, stop_event: asyncio.Event) -> None:
        await self.validate_once()
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self._interval_seconds)
            except asyncio.TimeoutError:
                await self.validate_once()
