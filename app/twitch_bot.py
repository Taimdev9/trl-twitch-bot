"""TwitchIO bot class and factory for TRL Twitch Bot (Phase 3).

Read-only chat connection. TwitchIO manages token validation and refresh after
``add_token`` is called from ``load_tokens``. No commands, no replies, no
moderation, no manual token refresh.
"""

from __future__ import annotations

import logging
from typing import Any

from twitchio import eventsub
from twitchio.ext import commands

from app.config import Settings

logger = logging.getLogger(__name__)


class MissingChatScopeError(Exception):
    """Raised when the token lacks the ``user:read:chat`` scope."""


class TokenPersistError(Exception):
    """Raised when a TwitchIO-managed refreshed token cannot be persisted."""


class TRLBot(commands.Bot):
    """Main Twitch bot class for the trlteam channel.

    Construction is side-effect free. ``start()`` is called only by
    ``TwitchRuntime``, never by FastAPI directly.
    """

    def __init__(
        self,
        settings: Settings,
        *,
        token_store: Any | None = None,
        runtime: Any | None = None,
    ) -> None:
        client_secret = (
            settings.twitch_client_secret.get_secret_value()
            if settings.twitch_client_secret is not None
            else None
        )

        super().__init__(
            client_id=settings.twitch_client_id or "",
            client_secret=client_secret,
            bot_id=settings.twitch_bot_id or "",
            owner_id=settings.twitch_owner_id,
            prefix="!",
        )

        self.settings = settings
        self._token_store = token_store
        self._runtime = runtime
        self.attempt_id: int | None = None
        self._chat_subscribed = False

    # ------------------------------------------------------------------
    # Token hooks
    # ------------------------------------------------------------------
    async def load_tokens(self, path: str | None = None) -> None:  # noqa: ARG002
        """Load the token from the database instead of ``.tio.tokens.json``."""
        if self._token_store is None:
            raise RuntimeError("TokenStore is not configured for this bot.")

        token = await self._token_store.load_primary()
        if token is None:
            raise RuntimeError("No OAuth token is available.")

        payload = await self.add_token(token.access_token, token.refresh_token)
        scopes = getattr(payload, "scopes", None)
        if not scopes or "user:read:chat" not in set(scopes):
            raise MissingChatScopeError("Token is missing the user:read:chat scope.")

    async def save_tokens(self, path: str | None = None) -> None:  # noqa: ARG002
        """No-op: the encrypted database is the only token store."""
        return None

    # ------------------------------------------------------------------
    # Subscription setup
    # ------------------------------------------------------------------
    def _has_chat_subscription(self) -> bool:
        try:
            subscriptions = self.websocket_subscriptions()
        except Exception:  # noqa: BLE001
            return False

        values = subscriptions.values() if isinstance(subscriptions, dict) else subscriptions
        for subscription in values:
            if getattr(subscription, "type", None) == "channel.chat.message":
                return True
        return False

    def _notify_subscribed(self) -> None:
        self._chat_subscribed = True
        if self._runtime is not None and self.attempt_id is not None:
            self._runtime.on_subscription_active(self.attempt_id)

    async def setup_hook(self) -> None:
        """Subscribe to ``channel.chat.message`` once per client instance."""
        if self._has_chat_subscription():
            self._notify_subscribed()
            return

        broadcaster_id = self.settings.expected_broadcaster_id
        user_id = self.settings.twitch_bot_id
        if not broadcaster_id or not user_id:
            raise RuntimeError("Twitch IDs are not configured for chat subscription.")

        subscription = eventsub.ChatMessageSubscription(
            broadcaster_user_id=broadcaster_id,
            user_id=user_id,
        )
        response = await self.subscribe_websocket(subscription, as_bot=True)
        response_data = response.get("data") if isinstance(response, dict) else None
        confirmed = isinstance(response_data, list) and any(
            isinstance(item, dict) and item.get("type") == "channel.chat.message"
            for item in response_data
        )
        if not confirmed and not self._has_chat_subscription():
            raise RuntimeError("Twitch did not confirm the chat subscription.")
        self._notify_subscribed()

    # ------------------------------------------------------------------
    # Client events
    # ------------------------------------------------------------------
    async def event_ready(self) -> None:
        logger.info(
            "Twitch client ready",
            extra={"event": "twitch_ready", "attempt_id": self.attempt_id},
        )
        if self._runtime is not None and self.attempt_id is not None:
            self._runtime.on_ready(self.attempt_id)

    async def event_websocket_welcome(self, payload: Any) -> None:  # noqa: ARG002
        logger.info(
            "EventSub websocket connected",
            extra={"event": "twitch_websocket_welcome", "attempt_id": self.attempt_id},
        )
        if self._runtime is not None and self.attempt_id is not None:
            self._runtime.on_websocket_welcome(self.attempt_id)

    async def event_message(self, payload: Any) -> None:
        """Log safe metadata only. No replies and no commands."""
        logger.info(
            "Chat message received",
            extra={
                "event": "chat_message",
                "message_id": getattr(payload, "id", None),
                "broadcaster_id": getattr(getattr(payload, "broadcaster", None), "id", None),
                "chatter_id": getattr(getattr(payload, "chatter", None), "id", None),
                "text_length": len(getattr(payload, "text", "") or ""),
            },
        )

    async def event_token_refreshed(self, payload: Any) -> None:
        """Persist the TwitchIO-managed token rotation.

        On any incomplete payload or persistence failure, a terminal signal is
        delivered synchronously before the exception is raised so the runtime
        closes the connection even if TwitchIO swallows the exception.
        """
        user_id = getattr(payload, "user_id", None)
        token = getattr(payload, "token", None)
        refresh_token = getattr(payload, "refresh_token", None)
        scopes = getattr(payload, "scopes", None)
        expires_in = getattr(payload, "expires_in", None)

        if not user_id or not token or not refresh_token or not scopes or expires_in is None:
            self._signal_terminal("token_persist_failed", user_id)
            raise TokenPersistError("Incomplete TokenRefreshedPayload.")

        try:
            scopes_text = scopes if isinstance(scopes, str) else " ".join(str(s) for s in scopes)
            await self._token_store.save(
                user_id=user_id,
                access_token=token,
                refresh_token=refresh_token,
                scopes=scopes_text,
                expires_in=int(expires_in),
            )
        except Exception as exc:  # noqa: BLE001
            logger.critical(
                "Failed to persist refreshed token",
                extra={"event": "token_persist_failed", "user_id": user_id},
            )
            self._signal_terminal("token_persist_failed", user_id)
            raise TokenPersistError("Failed to persist refreshed token.") from exc

        logger.info(
            "Refreshed token persisted",
            extra={"event": "token_refreshed_saved", "user_id": user_id},
        )

    async def event_subscription_revoked(self, payload: Any) -> None:
        status = _revocation_status(payload)
        logger.warning(
            "EventSub subscription revoked",
            extra={"event": "subscription_revoked", "status": status},
        )
        if self._runtime is not None:
            self._runtime.on_subscription_revoked(status, self.attempt_id)

    async def event_error(self, payload: Any) -> None:
        exception = getattr(payload, "exception", None)
        logger.error(
            "TwitchIO event error",
            extra={
                "event": "twitch_event_error",
                "exception_type": type(exception).__name__ if exception else None,
            },
        )

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------
    def _signal_terminal(self, reason: str, user_id: str | None) -> None:
        if self._runtime is not None:
            self._runtime.on_terminal_signal(reason, user_id, self.attempt_id)


def _revocation_status(payload: Any) -> str | None:
    status = getattr(payload, "status", None)
    if isinstance(status, str):
        return status
    subscription = getattr(payload, "subscription", None)
    status = getattr(subscription, "status", None)
    return status if isinstance(status, str) else None


def create_bot(
    settings: Settings,
    *,
    token_store: Any | None = None,
    runtime: Any | None = None,
) -> TRLBot | None:
    """Create a ``TRLBot`` instance if Twitch integration is enabled and configured."""
    if not settings.twitch_enabled:
        logger.info("Twitch integration disabled; bot will not be created.")
        return None

    if not settings.twitch_client_id or not settings.twitch_bot_id:
        logger.warning(
            "Twitch integration enabled but required identifiers are missing "
            "(twitch_client_id and twitch_bot_id); bot will not be created."
        )
        return None

    bot = TRLBot(settings, token_store=token_store, runtime=runtime)
    logger.info(
        "Twitch bot instance created",
        extra={"event": "bot_created", "twitch_channel": settings.twitch_channel},
    )
    return bot
