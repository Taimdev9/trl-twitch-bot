"""Tests for Phase 2 — OAuth Integration.

All Twitch API calls are mocked with httpx.MockTransport.
No real credentials and no real network access are used.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from cryptography.fernet import Fernet
from sqlalchemy import select, update

from app.config import get_settings
from app.db import (
    OAuthState,
    OAuthToken,
    create_all,
    dispose_engine,
    get_session_factory,
    init_engine,
)
from app.main import create_app
from app.oauth import OAUTH_SCOPES
from app.periodic_validator import (
    PeriodicValidator,
    STATUS_NOT_CONFIGURED,
    STATUS_REAUTH_REQUIRED,
    STATUS_UNKNOWN,
    STATUS_VALID,
)
from app.token_store import TokenStore, TokenStoreError


def test_oauth_routes_register_with_fastapi() -> None:
    paths = create_app().openapi()["paths"]
    assert "/oauth/authorize" in paths
    assert "/oauth/callback" in paths


@pytest.fixture(autouse=True)
def _clear_settings_cache():
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture
def oauth_env(tmp_path, monkeypatch):
    key = Fernet.generate_key().decode()
    db_path = (tmp_path / "test.db").as_posix()
    monkeypatch.setenv("ENVIRONMENT", "development")
    monkeypatch.setenv("DATABASE_URL", f"sqlite+aiosqlite:///{db_path}")
    monkeypatch.setenv("TWITCH_CLIENT_ID", "test-client-id")
    monkeypatch.setenv("TWITCH_CLIENT_SECRET", "test-client-secret")
    monkeypatch.setenv("TWITCH_BOT_ID", "123456")
    monkeypatch.setenv("TWITCH_OWNER_ID", "123456")
    monkeypatch.setenv("EXPECTED_BROADCASTER_ID", "123456")
    monkeypatch.setenv("TWITCH_REDIRECT_URI", "http://test/oauth/callback")
    monkeypatch.setenv("TOKEN_ENCRYPTION_KEY", key)
    monkeypatch.setenv("OWNER_AUTH_USERNAME", "owner")
    monkeypatch.setenv("OWNER_AUTH_PASSWORD", "test-password")
    monkeypatch.setenv("TWITCH_ENABLED", "false")
    get_settings.cache_clear()
    yield key
    get_settings.cache_clear()


class FakeTwitch:
    def __init__(self) -> None:
        self.token_status = 200
        self.token_json: dict[str, Any] = {
            "access_token": "fake-access",
            "refresh_token": "fake-refresh",
            "expires_in": 3600,
            "scope": list(OAUTH_SCOPES),
            "token_type": "bearer",
        }
        self.validate_status = 200
        self.validate_json: dict[str, Any] = {
            "client_id": "test-client-id",
            "login": "trlteam",
            "scopes": list(OAUTH_SCOPES),
            "user_id": "123456",
            "expires_in": 3600,
        }
        self.calls: list[httpx.Request] = []
        self.handler_override = None

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        if self.handler_override is not None:
            result = self.handler_override(request)
            if result is not None:
                return result
        if request.url.path.endswith("/oauth2/token"):
            return httpx.Response(self.token_status, json=self.token_json)
        if request.url.path.endswith("/oauth2/validate"):
            return httpx.Response(self.validate_status, json=self.validate_json)
        return httpx.Response(404, json={"error": "not_found"})


def make_app(fake: FakeTwitch):
    app = create_app()
    app.state.http_client_factory = lambda: httpx.AsyncClient(
        transport=httpx.MockTransport(fake.handler)
    )
    return app


@asynccontextmanager
async def running_app(app):
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            yield client


@asynccontextmanager
async def validator_env(key: str, fake: FakeTwitch):
    init_engine(os.environ["DATABASE_URL"])
    await create_all()
    store = TokenStore(get_session_factory(), key)
    client = httpx.AsyncClient(transport=httpx.MockTransport(fake.handler))
    try:
        yield store, client
    finally:
        await client.aclose()
        await dispose_engine()


# ---------------------------------------------------------------------------
# OAuth authorize / callback
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_authorize_requires_owner_auth(oauth_env):
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        response = await client.get("/oauth/authorize")
    assert response.status_code == 401


@pytest.mark.asyncio
async def test_authorize_rate_limited(oauth_env):
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        for _ in range(5):
            response = await client.get("/oauth/authorize", auth=("owner", "wrong"))
            assert response.status_code == 401
        response = await client.get("/oauth/authorize", auth=("owner", "wrong"))
    assert response.status_code == 429
    assert "retry-after" in {k.lower() for k in response.headers.keys()}


@pytest.mark.asyncio
async def test_authorize_rejects_http_in_production(oauth_env, monkeypatch):
    monkeypatch.setenv("ENVIRONMENT", "production")
    get_settings.cache_clear()
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        response = await client.get("/oauth/authorize", auth=("owner", "test-password"))
    assert response.status_code == 403


@pytest.mark.asyncio
async def test_https_check_does_not_trust_x_forwarded_proto(oauth_env, monkeypatch):
    monkeypatch.setenv("ENVIRONMENT", "production")
    get_settings.cache_clear()
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        response = await client.get(
            "/oauth/authorize",
            auth=("owner", "test-password"),
            headers={"X-Forwarded-Proto": "https"},
        )
    assert response.status_code == 403


@pytest.mark.asyncio
async def test_authorize_sets_no_store_headers(oauth_env):
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        response = await client.get("/oauth/authorize", auth=("owner", "test-password"))
    assert response.status_code == 302
    assert "no-store" in response.headers.get("cache-control", "")


@pytest.mark.asyncio
async def test_authorize_redirects_with_state_and_cookie(oauth_env):
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        response = await client.get("/oauth/authorize", auth=("owner", "test-password"))
    assert response.status_code == 302
    location = response.headers["location"]
    assert location.startswith("https://id.twitch.tv/oauth2/authorize")
    params = parse_qs(urlparse(location).query)
    assert params["client_id"] == ["test-client-id"]
    assert params["response_type"] == ["code"]
    assert set(params["scope"][0].split()) == set(OAUTH_SCOPES)
    assert "state" in params
    assert response.cookies.get("oauth_browser_token")


@pytest.mark.asyncio
async def test_callback_rejects_missing_cookie(oauth_env):
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        response = await client.get("/oauth/callback", params={"code": "abc", "state": "xyz"})
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_callback_rejects_wrong_browser_cookie(oauth_env):
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        auth_resp = await client.get("/oauth/authorize", auth=("owner", "test-password"))
        state = parse_qs(urlparse(auth_resp.headers["location"]).query)["state"][0]
        client.cookies.clear()
        response = await client.get(
            "/oauth/callback",
            params={"code": "abc", "state": state},
            cookies={"oauth_browser_token": "wrong"},
        )
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_callback_rejects_expired_state(oauth_env):
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        auth_resp = await client.get("/oauth/authorize", auth=("owner", "test-password"))
        state = parse_qs(urlparse(auth_resp.headers["location"]).query)["state"][0]
        state_hash = hashlib.sha256(state.encode()).hexdigest()
        factory = app.state.session_factory
        async with factory() as session:
            await session.execute(
                update(OAuthState)
                .where(OAuthState.state_hash == state_hash)
                .values(expires_at=datetime.now(timezone.utc) - timedelta(seconds=1))
            )
            await session.commit()
        response = await client.get(
            "/oauth/callback", params={"code": "abc", "state": state}
        )
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_callback_rejects_reused_state(oauth_env):
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        auth_resp = await client.get("/oauth/authorize", auth=("owner", "test-password"))
        state = parse_qs(urlparse(auth_resp.headers["location"]).query)["state"][0]
        first = await client.get("/oauth/callback", params={"code": "abc", "state": state})
        assert first.status_code == 200
        second = await client.get("/oauth/callback", params={"code": "abc", "state": state})
    assert second.status_code == 400


@pytest.mark.asyncio
async def test_callback_rejects_unknown_state(oauth_env):
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        response = await client.get(
            "/oauth/callback",
            params={"code": "abc", "state": "nope"},
            cookies={"oauth_browser_token": "whatever"},
        )
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_callback_handles_twitch_error_param(oauth_env):
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        response = await client.get(
            "/oauth/callback", params={"error": "access_denied"}
        )
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_callback_handles_exchange_4xx(oauth_env):
    fake = FakeTwitch()
    fake.token_status = 400
    app = make_app(fake)
    async with running_app(app) as client:
        auth_resp = await client.get("/oauth/authorize", auth=("owner", "test-password"))
        state = parse_qs(urlparse(auth_resp.headers["location"]).query)["state"][0]
        response = await client.get("/oauth/callback", params={"code": "abc", "state": state})
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_callback_handles_exchange_network_error(oauth_env):
    fake = FakeTwitch()

    def override(request: httpx.Request):
        if request.url.path.endswith("/oauth2/token"):
            raise httpx.ConnectError("boom", request=request)
        return None

    fake.handler_override = override
    app = make_app(fake)
    async with running_app(app) as client:
        auth_resp = await client.get("/oauth/authorize", auth=("owner", "test-password"))
        state = parse_qs(urlparse(auth_resp.headers["location"]).query)["state"][0]
        response = await client.get("/oauth/callback", params={"code": "abc", "state": state})
    assert response.status_code == 502


@pytest.mark.asyncio
async def test_callback_rejects_wrong_client_id(oauth_env):
    fake = FakeTwitch()
    fake.validate_json = {**fake.validate_json, "client_id": "other-client"}
    app = make_app(fake)
    async with running_app(app) as client:
        auth_resp = await client.get("/oauth/authorize", auth=("owner", "test-password"))
        state = parse_qs(urlparse(auth_resp.headers["location"]).query)["state"][0]
        response = await client.get("/oauth/callback", params={"code": "abc", "state": state})
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_callback_rejects_wrong_user_id(oauth_env):
    fake = FakeTwitch()
    fake.validate_json = {**fake.validate_json, "user_id": "999999"}
    app = make_app(fake)
    async with running_app(app) as client:
        auth_resp = await client.get("/oauth/authorize", auth=("owner", "test-password"))
        state = parse_qs(urlparse(auth_resp.headers["location"]).query)["state"][0]
        response = await client.get("/oauth/callback", params={"code": "abc", "state": state})
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_callback_rejects_missing_scope(oauth_env):
    fake = FakeTwitch()
    fake.validate_json = {
        **fake.validate_json,
        "scopes": ["user:write:chat"],
    }
    app = make_app(fake)
    async with running_app(app) as client:
        auth_resp = await client.get("/oauth/authorize", auth=("owner", "test-password"))
        state = parse_qs(urlparse(auth_resp.headers["location"]).query)["state"][0]
        response = await client.get("/oauth/callback", params={"code": "abc", "state": state})
    assert response.status_code == 400


@pytest.mark.asyncio
async def test_callback_handles_db_save_failure(oauth_env, monkeypatch):
    async def failing_save(self, *args, **kwargs):
        raise RuntimeError("db down")

    monkeypatch.setattr(TokenStore, "save", failing_save)
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        auth_resp = await client.get("/oauth/authorize", auth=("owner", "test-password"))
        state = parse_qs(urlparse(auth_resp.headers["location"]).query)["state"][0]
        response = await client.get("/oauth/callback", params={"code": "abc", "state": state})
    assert response.status_code == 500


@pytest.mark.asyncio
async def test_callback_success_saves_encrypted_token(oauth_env):
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        auth_resp = await client.get("/oauth/authorize", auth=("owner", "test-password"))
        state = parse_qs(urlparse(auth_resp.headers["location"]).query)["state"][0]
        response = await client.get("/oauth/callback", params={"code": "abc", "state": state})
        assert response.status_code == 200
        factory = app.state.session_factory
        async with factory() as session:
            result = await session.execute(select(OAuthToken))
            rows = result.scalars().all()
        assert len(rows) == 1
        assert rows[0].access_token_encrypted != "fake-access"
        assert "fake-access" not in rows[0].access_token_encrypted
        store = TokenStore(factory, oauth_env)
        stored = await store.load_primary()
        assert stored is not None
        assert stored.access_token == "fake-access"
        assert stored.refresh_token == "fake-refresh"
        health = await client.get("/health")
        assert health.json()["oauth_status"] == STATUS_VALID


# ---------------------------------------------------------------------------
# TokenStore
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_fernet_round_trip(oauth_env):
    init_engine(os.environ["DATABASE_URL"])
    await create_all()
    try:
        store = TokenStore(get_session_factory(), oauth_env)
        await store.save("123456", "access-1", "refresh-1", "scope1 scope2", 3600)
        stored = await store.load("123456")
        assert stored is not None
        assert stored.access_token == "access-1"
        assert stored.refresh_token == "refresh-1"
    finally:
        await dispose_engine()


@pytest.mark.asyncio
async def test_save_updates_same_user(oauth_env):
    init_engine(os.environ["DATABASE_URL"])
    await create_all()
    try:
        store = TokenStore(get_session_factory(), oauth_env)
        await store.save("123456", "access-1", "refresh-1", "s", 3600)
        await store.save("123456", "access-2", "refresh-2", "s", 3600)
        stored = await store.load("123456")
        assert stored is not None
        assert stored.access_token == "access-2"
        async with get_session_factory()() as session:
            result = await session.execute(select(OAuthToken))
            assert len(result.scalars().all()) == 1
    finally:
        await dispose_engine()


@pytest.mark.asyncio
async def test_invalid_fernet_key_raises(oauth_env):
    with pytest.raises(TokenStoreError):
        TokenStore(None, "not-a-valid-fernet-key")  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_no_plaintext_tokens_in_db(oauth_env):
    init_engine(os.environ["DATABASE_URL"])
    await create_all()
    try:
        store = TokenStore(get_session_factory(), oauth_env)
        await store.save("123456", "plain-access", "plain-refresh", "s", 3600)
        async with get_session_factory()() as session:
            result = await session.execute(select(OAuthToken))
            row = result.scalar_one()
        assert "plain-access" not in row.access_token_encrypted
        assert "plain-refresh" not in row.refresh_token_encrypted
    finally:
        await dispose_engine()


@pytest.mark.asyncio
async def test_utc_round_trip_on_sqlite(oauth_env):
    init_engine(os.environ["DATABASE_URL"])
    await create_all()
    try:
        store = TokenStore(get_session_factory(), oauth_env)
        await store.save("123456", "access-1", "refresh-1", "s", 3600)
        stored = await store.load("123456")
        assert stored is not None
        assert stored.expires_at.tzinfo is not None
        assert stored.expires_at.utcoffset() == timedelta(0)
    finally:
        await dispose_engine()


# ---------------------------------------------------------------------------
# PeriodicValidator
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_validate_401_marks_reauth_required(oauth_env):
    fake = FakeTwitch()
    fake.validate_status = 401
    async with validator_env(oauth_env, fake) as (store, client):
        await store.save("123456", "access-1", "refresh-1", "s", 3600)
        validator = PeriodicValidator(store, "123456", "test-client-id", client)
        status = await validator.validate_once()
    assert status == STATUS_REAUTH_REQUIRED
    assert len(fake.calls) == 1


@pytest.mark.asyncio
async def test_validate_5xx_retries_three_times(oauth_env):
    fake = FakeTwitch()
    fake.validate_status = 500
    sleep_calls: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleep_calls.append(delay)

    async with validator_env(oauth_env, fake) as (store, client):
        await store.save("123456", "access-1", "refresh-1", "s", 3600)
        validator = PeriodicValidator(
            store, "123456", "test-client-id", client, max_attempts=3, sleep=fake_sleep
        )
        status = await validator.validate_once()
    assert status == STATUS_UNKNOWN
    assert len(fake.calls) == 3
    assert len(sleep_calls) == 2


@pytest.mark.asyncio
async def test_validate_429_honors_retry_after(oauth_env):
    fake = FakeTwitch()
    call_count = {"n": 0}

    def override(request: httpx.Request):
        if request.url.path.endswith("/oauth2/validate"):
            call_count["n"] += 1
            if call_count["n"] == 1:
                return httpx.Response(
                    429, headers={"Retry-After": "7"}, json={"error": "rate"}
                )
            return httpx.Response(200, json=fake.validate_json)
        return None

    fake.handler_override = override
    sleep_calls: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleep_calls.append(delay)

    async with validator_env(oauth_env, fake) as (store, client):
        await store.save("123456", "access-1", "refresh-1", "s", 3600)
        validator = PeriodicValidator(
            store, "123456", "test-client-id", client, max_attempts=3, sleep=fake_sleep
        )
        status = await validator.validate_once()
    assert status == STATUS_VALID
    assert sleep_calls == [7.0]


@pytest.mark.asyncio
async def test_validator_reads_token_from_token_store(oauth_env):
    fake = FakeTwitch()
    async with validator_env(oauth_env, fake) as (store, client):
        await store.save("123456", "access-abc", "refresh-1", "s", 3600)
        validator = PeriodicValidator(store, "123456", "test-client-id", client)
        status = await validator.validate_once()
        assert status == STATUS_VALID
        assert fake.calls[0].headers["authorization"] == "OAuth access-abc"


@pytest.mark.asyncio
async def test_validator_does_not_log_tokens(oauth_env, caplog):
    fake = FakeTwitch()
    caplog.set_level(logging.INFO)
    async with validator_env(oauth_env, fake) as (store, client):
        await store.save("123456", "secret-access-token", "refresh-1", "s", 3600)
        validator = PeriodicValidator(store, "123456", "test-client-id", client)
        await validator.validate_once()
    assert "secret-access-token" not in caplog.text


@pytest.mark.asyncio
async def test_validator_stops_retries_when_disabled(oauth_env):
    fake = FakeTwitch()
    fake.validate_status = 500
    validator = None

    async def disable_during_backoff(delay: float) -> None:
        assert validator is not None
        validator.set_enabled(False)
        await asyncio.sleep(10)

    async with validator_env(oauth_env, fake) as (store, client):
        await store.save("123456", "access-1", "refresh-1", "s", 3600)
        validator = PeriodicValidator(
            store,
            "123456",
            "test-client-id",
            client,
            max_attempts=3,
            sleep=disable_during_backoff,
        )
        validator.status = STATUS_VALID
        status = await validator.validate_once()

    assert status == STATUS_VALID
    assert len(fake.calls) == 1


@pytest.mark.asyncio
async def test_validator_ignores_response_after_being_disabled(oauth_env):
    request_started = asyncio.Event()
    release_response = asyncio.Event()

    class BlockingClient:
        async def get(self, *args, **kwargs):
            request_started.set()
            await release_response.wait()
            return httpx.Response(401)

    async with validator_env(oauth_env, FakeTwitch()) as (store, _client):
        await store.save("123456", "access-1", "refresh-1", "s", 3600)
        validator = PeriodicValidator(
            store, "123456", "test-client-id", BlockingClient()  # type: ignore[arg-type]
        )
        validator.status = STATUS_UNKNOWN
        validation = asyncio.create_task(validator.validate_once())
        await request_started.wait()
        validator.set_enabled(False)
        release_response.set()
        assert await validation == STATUS_UNKNOWN
        assert validator.status == STATUS_UNKNOWN


@pytest.mark.asyncio
async def test_validator_ignores_stale_token_generation(oauth_env):
    class RotatingClient:
        async def get(self, *args, **kwargs):
            await store.save(
                "123456", "access-2", "refresh-2", "s", 3600
            )
            return httpx.Response(
                200,
                json={
                    "client_id": "test-client-id",
                    "user_id": "123456",
                    "expires_in": 1800,
                },
            )

    async with validator_env(oauth_env, FakeTwitch()) as (store, _client):
        await store.save("123456", "access-1", "refresh-1", "s", 3600)
        validator = PeriodicValidator(
            store, "123456", "test-client-id", RotatingClient()  # type: ignore[arg-type]
        )
        validator.status = STATUS_UNKNOWN

        assert await validator.validate_once() == STATUS_UNKNOWN
        assert validator.status == STATUS_UNKNOWN
        current = await store.load_primary()
        assert current is not None
        assert current.access_token == "access-2"


def test_oauth_modules_do_not_use_twitchio():
    import app.oauth as oauth_module
    import app.periodic_validator as validator_module

    assert "twitchio" not in inspect.getsource(oauth_module)
    assert "twitchio" not in inspect.getsource(validator_module)


@pytest.mark.asyncio
async def test_validator_never_calls_token_endpoint(oauth_env):
    """PeriodicValidator must never POST to /oauth2/token.

    Refresh is deferred to TwitchIO in Phase 3. The validator only calls
    /oauth2/validate. This guards against accidental manual refresh logic.
    """
    fake = FakeTwitch()
    async with validator_env(oauth_env, fake) as (store, client):
        await store.save("123456", "access-1", "refresh-1", "s", 3600)
        validator = PeriodicValidator(store, "123456", "test-client-id", client)
        await validator.validate_once()
    token_calls = [c for c in fake.calls if c.url.path.endswith("/oauth2/token")]
    assert token_calls == []
    validate_calls = [c for c in fake.calls if c.url.path.endswith("/oauth2/validate")]
    assert len(validate_calls) >= 1


@pytest.mark.asyncio
async def test_hourly_validator_calls_validate(oauth_env):
    fake = FakeTwitch()
    async with validator_env(oauth_env, fake) as (store, client):
        await store.save("123456", "access-1", "refresh-1", "s", 3600)
        validator = PeriodicValidator(
            store, "123456", "test-client-id", client, interval_seconds=0.05
        )
        stop = asyncio.Event()
        task = asyncio.create_task(validator.run(stop))
        await asyncio.sleep(0.2)
        stop.set()
        await task
    validate_calls = [c for c in fake.calls if c.url.path.endswith("/oauth2/validate")]
    assert len(validate_calls) >= 2


@pytest.mark.asyncio
async def test_startup_validates_token_once(oauth_env):
    fake = FakeTwitch()
    init_engine(os.environ["DATABASE_URL"])
    await create_all()
    store = TokenStore(get_session_factory(), oauth_env)
    await store.save("123456", "access-1", "refresh-1", "s", 3600)
    await dispose_engine()

    app = make_app(fake)
    async with running_app(app) as client:
        for _ in range(20):
            if any(c.url.path.endswith("/oauth2/validate") for c in fake.calls):
                break
            await asyncio.sleep(0.05)
        health = await client.get("/health")
    assert health.json()["oauth_status"] == STATUS_VALID
    assert any(c.url.path.endswith("/oauth2/validate") for c in fake.calls)


@pytest.mark.asyncio
async def test_health_reports_oauth_status_without_tokens(oauth_env):
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        response = await client.get("/health")
    payload = response.json()
    assert "oauth_status" in payload
    serialised = json.dumps(payload)
    assert "access_token" not in serialised
    assert "refresh_token" not in serialised


@pytest.mark.asyncio
async def test_no_tio_tokens_json_created(oauth_env, tmp_path, monkeypatch):
    """Running the app must not create TwitchIO's default token file.

    The test runs inside a fresh temporary directory so a pre-existing
    ``.tio.tokens.json`` on the developer machine cannot cause a false
    failure. It also exercises the full lifespan to confirm no code path
    touches TwitchIO's default storage.
    """
    monkeypatch.chdir(tmp_path)
    fake = FakeTwitch()
    app = make_app(fake)
    async with running_app(app) as client:
        await client.get("/health")
    assert not Path(".tio.tokens.json").exists()
