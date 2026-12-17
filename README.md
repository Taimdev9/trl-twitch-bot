# TRL Twitch Bot

Bot and control service for the **trlteam** Twitch channel.

> **Status:** Phase 3 — supervised, read-only Twitch chat runtime.
> OAuth token storage and authorization are implemented. When explicitly
> enabled and configured with a valid token, the runtime connects to Twitch
> and subscribes to chat messages. It does not send chat messages, run
> commands, moderate users, or implement a dashboard.

## Requirements

- Python **3.12**
- TwitchIO **3.3.3** (pinned by `twitchio==3.3.3`)
- `pip` and a virtual environment

## Installation and configuration

```bash
python3.12 -m venv venv
source venv/bin/activate          # Linux / macOS
# venv\Scripts\activate           # Windows

pip install -r requirements.txt
cp .env.example .env
```

Keep `TWITCH_ENABLED=false` unless you intend to run the bot. Configure the
Twitch application credentials, expected broadcaster and owner authentication,
database URL, and a Fernet `TOKEN_ENCRYPTION_KEY` before enabling OAuth or the
runtime. Generate an encryption key with:

```bash
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Never commit `.env`, credentials, OAuth tokens, or generated token files.

## Phase 3 runtime

When `TWITCH_ENABLED=true`, the supervised runtime starts only if the expected
account IDs match and an OAuth token is present. It loads encrypted tokens
from the database through TwitchIO's token hooks; it does not use
`.tio.tokens.json`. TwitchIO is started with its adapter disabled, database
token loading enabled, and file-based token saving disabled.

The runtime reports `connected` only after all three startup signals have
arrived: TwitchIO `event_ready`, an EventSub WebSocket welcome, and a confirmed
`channel.chat.message` subscription. A supervisor owns attempt creation,
timeouts, attempt-scoped close/finalization, retry backoff, terminal states,
and validator pausing/resuming. `/health` includes `twitch_status` and
`twitch_connected`.

Shutdown uses one shared `TWITCH_CLOSE_TIMEOUT_SECONDS` deadline for closing
the bot, stopping the connection attempt and supervisor, and finalizing the
attempt. If a task does not respond before the deadline, it is cancelled
without delaying shutdown beyond that budget; the finalized attempt is
detached so late callbacks cannot affect a later attempt. The validator stays
disabled once shutdown begins.

The chat subscription is read-only. Incoming messages are logged as
non-sensitive metadata; their text is not logged. No bot replies, commands,
moderation, points, gambling, betting, or dashboard functionality is
implemented.

TwitchIO handles its own token lifecycle. Refreshed token pairs are persisted
by the token event hook; the application does not implement a manual refresh
request.

## OAuth and token validation

The owner-protected `/oauth/authorize` and `/oauth/callback` endpoints use the
OAuth Authorization Code flow and request only `user:read:chat`. OAuth state
is single-use and bound to an HTTP-only browser cookie. Tokens are Fernet
encrypted in the database, and the callback verifies the Twitch client,
broadcaster identity, and granted scope before saving them.

The periodic validator uses Twitch's token-validation endpoint only; it never
calls the token-refresh endpoint. It is paused while the runtime owns an
active bot attempt and rejects stale validation results after a token
generation change or when disabled.

## Run locally

```bash
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

With `TWITCH_ENABLED=false` (the default), no Twitch connection is attempted.
For local operation, `/health` is available at `http://localhost:8000/health`
and the interactive API docs at `http://localhost:8000/docs`.

## Running on Render

Render injects `PORT`; bind to `0.0.0.0` and use one worker so the runtime and
token handling have a single owner:

```bash
uvicorn app.main:app --host 0.0.0.0 --port $PORT --workers 1
```

Set `ENVIRONMENT=production`, `DEBUG=false`, and configure the required
credentials and database securely in Render's environment settings. Keep
`TWITCH_ENABLED=false` until the service is intentionally authorized and
configured. Render health checks can use `/health`.

## Tests

Tests use local databases and mocked Twitch HTTP responses; they do not
perform OAuth exchanges, open Twitch connections, or send chat activity.

```bash
python -m pip install pytest httpx pytest-asyncio
python -m pytest tests/test_twitch_foundation.py -v
python -m pytest tests/test_oauth.py -v
python -m pytest tests/test_twitch_runtime.py -v
python -m pytest -q
```

## Project layout

```text
app/
  config.py               Environment-based settings
  db.py                   SQLAlchemy models and database lifecycle
  main.py                 FastAPI lifespan and health endpoint
  oauth.py                Owner-protected OAuth routes
  oauth_state.py          Single-use OAuth state storage
  periodic_validator.py   Enableable, non-refreshing token validator
  token_store.py          Fernet-encrypted token storage
  twitch_bot.py           TwitchIO token hooks and read-only chat subscription
  twitch_runtime.py       Attempt-scoped connection supervisor
tests/
  test_twitch_foundation.py
  test_oauth.py
  test_twitch_runtime.py
```
