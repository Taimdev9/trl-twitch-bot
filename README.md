# TRL Twitch Bot

Bot and control service for the **trlteam** Twitch channel.

> **Status:** Phase 1 — TwitchIO foundation.
> The bot class and integration points are in place, but **no Twitch
> connection is started** yet. OAuth, EventSub, chat commands and all
> moderation systems will be added in later phases.

## Requirements

- Python **3.12** (TwitchIO 3.3 requires Python ≥ 3.11; 3.12 is the target).
- `pip` and a virtual environment.

## Installation (local)

```bash
python3.12 -m venv venv
source venv/bin/activate          # Linux / macOS
# venv\Scripts\activate           # Windows

pip install -r requirements.txt
```

## Configuration

```bash
cp .env.example .env
# Edit .env as needed. Do not commit it.
```

Twitch integration is **disabled by default**. Setting `TWITCH_ENABLED=true`
only prepares a `TRLBot` instance; it does **not** start a connection in
Phase 1. A real connection will be added in Phase 2 after the OAuth flow is
implemented.

## Twitch integration status (Phase 1)

`TWITCH_ENABLED=true` only creates a `TRLBot` instance and stores it on
`app.state.bot`. It does **not** call `bot.start()`, does **not** open an
EventSub WebSocket, and does **not** generate or use an App Access Token.

A real Twitch connection will be added in Phase 2, using an Installed Chatbot
User Access Token obtained through the OAuth flow.

In Phase 1:

- `app.state.bot_started` is always `False`.
- `app.state.bot_connected` is always `False`.
- `/health` does not report Twitch connection state.
- No chat commands, EventSub subscriptions or points are available.

## Running locally

```bash
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

With `TWITCH_ENABLED=false` (default), no bot instance is created and no
Twitch connection is attempted.

With `TWITCH_ENABLED=true`, a bot instance is created but **not started**.
The service logs that Twitch integration is prepared and that connection is
deferred until OAuth is implemented.

## Verifying `/health`

```bash
curl http://localhost:8000/health
```

Expected response:

```json
{
  "status": "ok",
  "service": "trl-twitch-bot",
  "version": "0.1.0",
  "environment": "development",
  "timestamp": "..."
}
```

The interactive API docs are available at `http://localhost:8000/docs`.

## Running on Render

Render injects `PORT` and expects the service to bind to `0.0.0.0`.

**Start command:**

```bash
uvicorn app.main:app --host 0.0.0.0 --port $PORT --workers 1
```

`--workers 1` is intentional: the bot must run as a single process so
EventSub WebSocket connections and token refreshes are never duplicated.

**Environment variables to set in Render:**

| Variable | Value | Notes |
|----------|-------|-------|
| ENVIRONMENT | production | Use development only for local runs. |
| LOG_LEVEL | INFO | Use DEBUG only when troubleshooting. |
| DEBUG | false | Keep false in production. |
| TWITCH_ENABLED | false | True only prepares the bot; no connection starts in Phase 1. |

Render automatically injects `PORT`; you do not need to set it manually.

Render health checks can use `/health`.

> **Important:** Render's Free web service sleeps after 15 minutes of
> inactivity, and Free PostgreSQL expires after 30 days. A 24/7 bot requires
> Starter Web Service + Starter PostgreSQL.

## Testing

```bash
pip install pytest httpx
pytest -q
```

The tests do not use real Twitch credentials and do not connect to Twitch.
They also verify that starting FastAPI with `TWITCH_ENABLED=true` does not
call `bot.start()`.

## Project layout

```
app/
  __init__.py          package version
  config.py            Pydantic Settings (env-based configuration)
  logging_config.py    JSON structured logging
  main.py              FastAPI app + lifespan + /health
  twitch_bot.py        TRLBot class + create_bot() factory
tests/
  test_twitch_foundation.py
requirements.txt
.env.example
.gitignore
README.md
```

## Compatibility notes

- **TwitchIO 3.3.x** supports Python 3.11–3.14; Python 3.12 is fully supported.
- **pydantic-settings 2.6+** requires Python ≥ 3.8 and Pydantic ≥ 2.7.
- **FastAPI 0.115+** uses Pydantic v2; this is compatible with pydantic-settings.
- No IRC-related TwitchIO 2 APIs (`initial_channels`, `event_message`, etc.)
  are used anywhere in this project.
