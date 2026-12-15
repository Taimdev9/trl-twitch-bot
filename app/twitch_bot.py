"""TwitchIO bot class and factory for TRL Twitch Bot.

Phase 1 scope:
- Define the main bot class (``TRLBot``) based on ``commands.Bot``.
- Separate construction from execution via ``create_bot(settings)``.
- Do NOT connect to Twitch in this phase.

No commands, no EventSub subscriptions, no OAuth flow are implemented here.
Those belong to later phases.
"""

from __future__ import annotations

import logging

from twitchio.ext import commands

from app.config import Settings

logger = logging.getLogger(__name__)


class TRLBot(commands.Bot):
    """Main Twitch bot class for the trlteam channel.

    Construction is intentionally side-effect free: instantiating ``TRLBot``
    does not open any network connection. A connection is only attempted
    when ``await bot.start()`` is called by the application lifespan.
    """

    def __init__(self, settings: Settings) -> None:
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
            prefix="!",  # Placeholder prefix; no commands exist yet.
        )

        self.settings = settings


def create_bot(settings: Settings) -> TRLBot | None:
    """Create a ``TRLBot`` instance if Twitch integration is enabled and configured.

    Returns ``None`` when:
    - ``twitch_enabled`` is False (default), or
    - required non-secret identifiers (``twitch_client_id``, ``twitch_bot_id``)
      are missing.

    This function never performs network I/O and never calls ``start()``.
    """
    if not settings.twitch_enabled:
        logger.info("Twitch integration disabled; bot will not be created.")
        return None

    if not settings.twitch_client_id or not settings.twitch_bot_id:
        logger.warning(
            "Twitch integration enabled but required identifiers are missing "
            "(twitch_client_id and twitch_bot_id); bot will not be created."
        )
        return None

    bot = TRLBot(settings)
    logger.info(
        "Twitch bot instance created",
        extra={"event": "bot_created", "twitch_channel": settings.twitch_channel},
    )
    return bot
