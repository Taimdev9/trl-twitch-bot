"""OAuth state management with atomic, single-use consumption."""

from __future__ import annotations

import hashlib
import secrets
from datetime import datetime, timedelta, timezone

from sqlalchemy import and_, delete, or_, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db import OAuthState


def _sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


class OAuthStateStore:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def create(self, ttl_seconds: int) -> tuple[str, str]:
        state = secrets.token_urlsafe(32)
        browser_token = secrets.token_urlsafe(32)
        now = datetime.now(timezone.utc)
        row = OAuthState(
            state_hash=_sha256(state),
            browser_token_hash=_sha256(browser_token),
            expires_at=now + timedelta(seconds=ttl_seconds),
            consumed_at=None,
            created_at=now,
        )
        async with self._session_factory() as session:
            session.add(row)
            await session.commit()
        return state, browser_token

    async def consume(self, state: str, browser_token: str) -> bool:
        now = datetime.now(timezone.utc)
        stmt = (
            update(OAuthState)
            .where(
                OAuthState.state_hash == _sha256(state),
                OAuthState.browser_token_hash == _sha256(browser_token),
                OAuthState.consumed_at.is_(None),
                OAuthState.expires_at > now,
            )
            .values(consumed_at=now)
        )
        async with self._session_factory() as session:
            result = await session.execute(stmt)
            await session.commit()
            return bool(result.rowcount and result.rowcount == 1)

    async def cleanup(self) -> int:
        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(hours=24)
        stmt = delete(OAuthState).where(
            or_(
                OAuthState.expires_at < now,
                and_(
                    OAuthState.consumed_at.is_not(None),
                    OAuthState.consumed_at < cutoff,
                ),
            )
        )
        async with self._session_factory() as session:
            result = await session.execute(stmt)
            await session.commit()
            return int(result.rowcount or 0)
