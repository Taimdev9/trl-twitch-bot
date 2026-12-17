"""Twitch OAuth Authorization Code flow for an Installed Chatbot.

Phase 3 changes:
- ``OAUTH_SCOPES`` reduced to ``("user:read:chat",)`` (read-only chat).
- After a successful token save + validate, notify the TwitchRuntime so it
  can clear terminal auth states and start a fresh connection attempt.
"""

from __future__ import annotations

import base64
import logging
import secrets
import time
from urllib.parse import urlencode

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, RedirectResponse

from app.config import Settings
from app.token_store import TokenStoreError

logger = logging.getLogger(__name__)

router = APIRouter()

AUTHORIZE_URL = "https://id.twitch.tv/oauth2/authorize"
TOKEN_URL = "https://id.twitch.tv/oauth2/token"
VALIDATE_URL = "https://id.twitch.tv/oauth2/validate"

OAUTH_SCOPES = (
    "user:read:chat",
)

_NO_STORE = "no-store, no-cache, must-revalidate"


class RateLimiter:
    def __init__(
        self,
        max_failures: int = 5,
        window_seconds: float = 300.0,
        lockout_seconds: float = 900.0,
    ) -> None:
        self._max_failures = max_failures
        self._window_seconds = window_seconds
        self._lockout_seconds = lockout_seconds
        self._failures: dict[str, list[float]] = {}
        self._lockouts: dict[str, float] = {}

    def is_locked(self, key: str) -> float | None:
        until = self._lockouts.get(key)
        if until is None:
            return None
        remaining = until - time.monotonic()
        if remaining <= 0:
            self._lockouts.pop(key, None)
            return None
        return remaining

    def record_failure(self, key: str) -> None:
        now = time.monotonic()
        attempts = [t for t in self._failures.get(key, []) if now - t < self._window_seconds]
        attempts.append(now)
        self._failures[key] = attempts
        if len(attempts) >= self._max_failures:
            self._lockouts[key] = now + self._lockout_seconds
            self._failures[key] = []

    def record_success(self, key: str) -> None:
        self._failures.pop(key, None)
        self._lockouts.pop(key, None)


def _html(body: str, status_code: int = 200) -> HTMLResponse:
    response = HTMLResponse(content=body, status_code=status_code)
    response.headers["Cache-Control"] = _NO_STORE
    response.headers["Pragma"] = "no-cache"
    return response


def _error_page(message: str, status_code: int = 400) -> HTMLResponse:
    body = (
        "<!doctype html><html><head><meta charset='utf-8'>"
        "<title>TRL Twitch Bot</title></head><body>"
        f"<h1>Authorization error</h1><p>{message}</p>"
        "</body></html>"
    )
    return _html(body, status_code)


def _success_page() -> HTMLResponse:
    body = (
        "<!doctype html><html><head><meta charset='utf-8'>"
        "<title>TRL Twitch Bot</title></head><body>"
        "<h1>Authorization complete</h1>"
        "<p>You can close this window.</p>"
        "</body></html>"
    )
    return _html(body, 200)


def _parse_basic_auth(header: str | None) -> tuple[str, str] | None:
    if not header or not header.lower().startswith("basic "):
        return None
    try:
        decoded = base64.b64decode(header[6:].strip()).decode("utf-8")
    except Exception:  # noqa: BLE001
        return None
    if ":" not in decoded:
        return None
    username, password = decoded.split(":", 1)
    return username, password


def _verify_owner(credentials: tuple[str, str], settings: Settings) -> bool:
    password = settings.owner_auth_password
    if password is None:
        return False
    return secrets.compare_digest(
        credentials[0], settings.owner_auth_username
    ) and secrets.compare_digest(credentials[1], password.get_secret_value())


def _oauth_ready(request: Request) -> bool:
    settings: Settings = request.app.state.settings
    return settings.oauth_configured and getattr(request.app.state, "token_store", None) is not None


def _require_https(request: Request) -> HTMLResponse | None:
    settings: Settings = request.app.state.settings
    if settings.is_production and request.url.scheme != "https":
        return _error_page("HTTPS is required.", 403)
    return None


@router.get("/oauth/authorize")
async def authorize(request: Request, force: bool = False) -> HTMLResponse | RedirectResponse:
    settings: Settings = request.app.state.settings
    if not _oauth_ready(request):
        return _error_page("OAuth is not configured.", 503)
    insecure = _require_https(request)
    if insecure is not None:
        return insecure

    client_ip = request.client.host if request.client else "unknown"
    limiter: RateLimiter = request.app.state.rate_limiter
    remaining = limiter.is_locked(client_ip)
    if remaining is not None:
        response = _error_page("Too many failed attempts. Try again later.", 429)
        response.headers["Retry-After"] = str(int(remaining) + 1)
        return response

    credentials = _parse_basic_auth(request.headers.get("authorization"))
    if credentials is None or not _verify_owner(credentials, settings):
        limiter.record_failure(client_ip)
        response = _error_page("Authentication required.", 401)
        response.headers["WWW-Authenticate"] = 'Basic realm="TRL Twitch Bot"'
        return response
    limiter.record_success(client_ip)

    state_store = request.app.state.oauth_state_store
    state, browser_token = await state_store.create(settings.oauth_state_ttl_seconds)

    token_store = request.app.state.token_store
    try:
        existing = await token_store.load_primary() if token_store is not None else None
    except TokenStoreError:
        existing = None
    force_verify = force or existing is None

    params = {
        "client_id": settings.twitch_client_id,
        "redirect_uri": settings.twitch_redirect_uri,
        "response_type": "code",
        "scope": " ".join(OAUTH_SCOPES),
        "state": state,
    }
    if force_verify:
        params["force_verify"] = "true"

    response = RedirectResponse(
        url=f"{AUTHORIZE_URL}?{urlencode(params)}", status_code=302
    )
    response.set_cookie(
        key=settings.oauth_cookie_name,
        value=browser_token,
        max_age=settings.oauth_state_ttl_seconds,
        path="/oauth",
        httponly=True,
        samesite="lax",
        secure=settings.is_production,
    )
    response.headers["Cache-Control"] = _NO_STORE
    response.headers["Pragma"] = "no-cache"
    return response


@router.get("/oauth/callback")
async def callback(
    request: Request,
    code: str | None = None,
    state: str | None = None,
    error: str | None = None,
) -> HTMLResponse:
    settings: Settings = request.app.state.settings
    if not _oauth_ready(request):
        return _error_page("OAuth is not configured.", 503)
    insecure = _require_https(request)
    if insecure is not None:
        return insecure

    if error:
        logger.warning(
            "OAuth callback returned an error",
            extra={"event": "oauth_callback_error", "error_code": error},
        )
        return _error_page("Authorization was denied or failed.", 400)

    browser_token = request.cookies.get(settings.oauth_cookie_name)
    if not code or not state or not browser_token:
        logger.warning(
            "OAuth callback missing parameters",
            extra={"event": "oauth_callback_missing_params"},
        )
        return _error_page("Invalid OAuth callback.", 400)

    state_store = request.app.state.oauth_state_store
    if not await state_store.consume(state, browser_token):
        logger.warning(
            "OAuth callback state rejected",
            extra={"event": "oauth_state_rejected"},
        )
        return _error_page("Invalid or expired OAuth state.", 400)

    http_client: httpx.AsyncClient = request.app.state.http_client
    try:
        token_response = await http_client.post(
            TOKEN_URL,
            data={
                "client_id": settings.twitch_client_id,
                "client_secret": (
                    settings.twitch_client_secret.get_secret_value()
                    if settings.twitch_client_secret
                    else ""
                ),
                "code": code,
                "grant_type": "authorization_code",
                "redirect_uri": settings.twitch_redirect_uri,
            },
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )
    except httpx.TransportError:
        logger.error(
            "OAuth token exchange network error",
            extra={"event": "oauth_exchange_network_error"},
        )
        return _error_page("Could not reach Twitch. Please try again.", 502)

    if token_response.status_code != 200:
        logger.error(
            "OAuth token exchange failed",
            extra={
                "event": "oauth_exchange_failed",
                "status": token_response.status_code,
            },
        )
        return _error_page("Twitch rejected the authorization code.", 400)

    try:
        token_data = token_response.json()
        access_token = token_data["access_token"]
        refresh_token = token_data["refresh_token"]
        expires_in = int(token_data.get("expires_in", 0))
    except Exception:  # noqa: BLE001
        logger.error(
            "OAuth token response malformed",
            extra={"event": "oauth_exchange_malformed"},
        )
        return _error_page("Twitch returned an unexpected response.", 502)

    try:
        validate_response = await http_client.get(
            VALIDATE_URL,
            headers={"Authorization": f"OAuth {access_token}"},
        )
    except httpx.TransportError:
        logger.error(
            "OAuth token validation network error",
            extra={"event": "oauth_callback_validate_network_error"},
        )
        return _error_page("Could not verify the token with Twitch.", 502)

    if validate_response.status_code != 200:
        logger.error(
            "OAuth token validation failed",
            extra={
                "event": "oauth_callback_validate_failed",
                "status": validate_response.status_code,
            },
        )
        return _error_page("Token verification failed.", 400)

    try:
        validate_data = validate_response.json()
    except ValueError:
        logger.error(
            "OAuth validation response malformed",
            extra={"event": "oauth_callback_validate_malformed"},
        )
        return _error_page("Twitch returned an unexpected response.", 502)

    if validate_data.get("client_id") != settings.twitch_client_id:
        logger.error(
            "OAuth identity mismatch",
            extra={"event": "oauth_identity_mismatch", "field": "client_id"},
        )
        return _error_page("Token does not belong to this application.", 400)

    if validate_data.get("user_id") != settings.expected_broadcaster_id:
        logger.error(
            "OAuth identity mismatch",
            extra={"event": "oauth_identity_mismatch", "field": "user_id"},
        )
        return _error_page("Token does not belong to the expected account.", 400)

    granted_scopes = set(validate_data.get("scopes") or [])
    missing = [scope for scope in OAUTH_SCOPES if scope not in granted_scopes]
    if missing:
        logger.error(
            "OAuth scopes missing",
            extra={"event": "oauth_scopes_missing", "missing": missing},
        )
        return _error_page("Required permissions were not granted.", 400)

    token_store = request.app.state.token_store
    try:
        await token_store.save(
            user_id=validate_data["user_id"],
            access_token=access_token,
            refresh_token=refresh_token,
            scopes=" ".join(sorted(granted_scopes)),
            expires_in=expires_in,
        )
    except Exception:  # noqa: BLE001
        logger.exception(
            "Failed to persist OAuth token",
            extra={"event": "oauth_token_save_failed"},
        )
        return _error_page("Could not store the token securely.", 500)

    validator = getattr(request.app.state, "validator", None)
    if validator is not None:
        validator.status = "valid"

    runtime = getattr(request.app.state, "twitch_runtime", None)
    if runtime is not None:
        runtime.on_reauthorization_succeeded(validate_data.get("user_id"))

    logger.info(
        "OAuth completed successfully",
        extra={"event": "oauth_completed", "user_id": validate_data.get("user_id")},
    )
    return _success_page()
