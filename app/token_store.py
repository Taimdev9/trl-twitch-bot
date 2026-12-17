"""Encrypted token storage backed by the database."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from cryptography.fernet import Fernet, InvalidToken
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db import OAuthToken


class TokenStoreError(Exception):
    """Raised when token encryption, decryption, or storage fails."""


@dataclass(frozen=True)
class StoredToken:
    user_id: str
    access_token: str
    refresh_token: str
    scopes: str
    expires_at: datetime


class TokenStore:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession], encryption_key: str) -> None:
        try:
            key = encryption_key.encode("utf-8") if isinstance(encryption_key, str) else encryption_key
            self._fernet = Fernet(key)
        except Exception as exc:  # noqa: BLE001
            raise TokenStoreError("Invalid Fernet key.") from exc
        self._session_factory = session_factory
        self._lock = asyncio.Lock()

    def _encrypt(self, value: str) -> str:
        return self._fernet.encrypt(value.encode("utf-8")).decode("utf-8")

    def _decrypt(self, value: str) -> str:
        try:
            return self._fernet.decrypt(value.encode("utf-8")).decode("utf-8")
        except InvalidToken as exc:
            raise TokenStoreError("Could not decrypt a stored token.") from exc

    async def save(
        self,
        user_id: str,
        access_token: str,
        refresh_token: str,
        scopes: str,
        expires_in: int,
    ) -> None:
        now = datetime.now(timezone.utc)
        expires_at = now + timedelta(seconds=max(int(expires_in), 0))
        async with self._lock:
            async with self._session_factory() as session:
                result = await session.execute(
                    select(OAuthToken).where(OAuthToken.user_id == user_id)
                )
                row = result.scalar_one_or_none()
                if row is None:
                    row = OAuthToken(
                        user_id=user_id,
                        access_token_encrypted=self._encrypt(access_token),
                        refresh_token_encrypted=self._encrypt(refresh_token),
                        scopes=scopes,
                        expires_at=expires_at,
                        updated_at=now,
                    )
                    session.add(row)
                else:
                    row.access_token_encrypted = self._encrypt(access_token)
                    row.refresh_token_encrypted = self._encrypt(refresh_token)
                    row.scopes = scopes
                    row.expires_at = expires_at
                    row.updated_at = now
                await session.commit()

    async def load(self, user_id: str) -> StoredToken | None:
        async with self._session_factory() as session:
            result = await session.execute(
                select(OAuthToken).where(OAuthToken.user_id == user_id)
            )
            row = result.scalar_one_or_none()
            if row is None:
                return None
            return self._to_stored(row)

    async def load_primary(self) -> StoredToken | None:
        async with self._session_factory() as session:
            result = await session.execute(
                select(OAuthToken).order_by(OAuthToken.updated_at.desc()).limit(1)
            )
            row = result.scalar_one_or_none()
            if row is None:
                return None
            return self._to_stored(row)

    async def update_expiry(self, user_id: str, expires_in: int) -> None:
        now = datetime.now(timezone.utc)
        expires_at = now + timedelta(seconds=max(int(expires_in), 0))
        async with self._lock:
            async with self._session_factory() as session:
                result = await session.execute(
                    select(OAuthToken).where(OAuthToken.user_id == user_id)
                )
                row = result.scalar_one_or_none()
                if row is None:
                    return
                row.expires_at = expires_at
                row.updated_at = now
                await session.commit()

    async def update_expiry_if_current(
        self,
        user_id: str,
        access_token: str,
        refresh_token: str,
        expires_in: int,
    ) -> bool:
        """Update expiry only if the stored credentials still match this token generation."""
        now = datetime.now(timezone.utc)
        expires_at = now + timedelta(seconds=max(int(expires_in), 0))
        async with self._lock:
            async with self._session_factory() as session:
                result = await session.execute(
                    select(OAuthToken).where(OAuthToken.user_id == user_id)
                )
                row = result.scalar_one_or_none()
                if row is None:
                    return False
                if (
                    self._decrypt(row.access_token_encrypted) != access_token
                    or self._decrypt(row.refresh_token_encrypted) != refresh_token
                ):
                    return False
                row.expires_at = expires_at
                row.updated_at = now
                await session.commit()
                return True

    async def delete(self, user_id: str) -> None:
        async with self._lock:
            async with self._session_factory() as session:
                await session.execute(delete(OAuthToken).where(OAuthToken.user_id == user_id))
                await session.commit()

    def _to_stored(self, row: OAuthToken) -> StoredToken:
        return StoredToken(
            user_id=row.user_id,
            access_token=self._decrypt(row.access_token_encrypted),
            refresh_token=self._decrypt(row.refresh_token_encrypted),
            scopes=row.scopes,
            expires_at=row.expires_at,
        )
