# TTS SIDECAR GUIDE

## OVERVIEW

`services/tts-server` is the Python FastAPI sidecar that synthesizes speech, exposes readiness/liveness, and transcodes audio through `ffmpeg`.

## STRUCTURE

```
services/tts-server/
|-- app.py              # FastAPI routes, providers, audio trimming, logging
|-- readiness.py        # readiness payload and status-code rules
|-- streaming.py        # edge/gTTS streaming and ffmpeg subprocess pipeline
|-- volume.py           # gTTS gain and PCM helpers
|-- Dockerfile          # sidecar runtime image
|-- pyproject.toml / uv.lock # uv-locked Python runtime deps
`-- test_*.py           # unittest coverage
```

## WHERE TO LOOK

| Task | Location | Notes |
| --- | --- | --- |
| HTTP routes | `app.py` | `/healthz`, `/readyz`, and synthesis endpoints live here. |
| Log diagnostics | `log_diagnostics.py` | Safe operator/public diagnostics and redaction helpers. |
| Voice readiness | `readiness.py` | Supported voice keys and `ffmpeg` availability decide status. |
| Edge/gTTS streaming | `streaming.py` | Async provider events and subprocess cleanup are the fragile parts. |
| Volume/gain | `volume.py` | Keep PCM math covered by `test_volume.py`. |
| Container behavior | `Dockerfile`, repo-root `docker-compose.yml` | Docker QA runs tests inside `/app`. |

## CONVENTIONS

- Dependencies are pinned in `pyproject.toml` and locked with `uv.lock`; update the lock with `uv lock` when changing runtime deps.
- Tests use `unittest`, including `IsolatedAsyncioTestCase` for streaming.
- In readiness route changes, keep unsupported voice keys at 400 and missing `ffmpeg` at 503.
- `gtts-ko` uses the streaming mode named `chunked_complete_ogg`; keep the Go client and README in sync when changing this.
- `ffmpeg` with `libopus` is a runtime dependency, not a test-only dependency.
- Provider failures are normalized into local exception/response shapes; keep HTTP status mapping covered by tests.

## ANTI-PATTERNS

- Do not import heavy provider modules at test import time if the existing lazy import pattern is enough.
- Do not leave async subprocess pipes unclosed; `streaming.py` has explicit close/terminate/kill behavior.
- Do not treat Edge and gTTS failures as identical unless the response contract says so.
- Do not remove timing headers or audio probe fields without checking Go playback metrics.

## TESTS

```bash
python -m unittest discover -s services/tts-server -p 'test_*.py'
docker compose exec -T poolbot_tts python /app/test_readyz_unit.py
docker compose exec -T poolbot_tts python -m unittest discover -s /app -p 'test_app.py'
docker compose exec -T poolbot_tts python -m unittest discover -s /app -p 'test_log_diagnostics*.py'
docker compose exec -T poolbot_tts python -m unittest discover -s /app -p 'test_cartesia*.py'
docker compose exec -T poolbot_tts python -m unittest discover -s /app -p 'test_streaming_unit.py'
docker compose exec -T poolbot_tts python -m unittest discover -s /app -p 'test_volume.py'
```
