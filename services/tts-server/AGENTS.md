# TTS SIDECAR GUIDE

## OVERVIEW

`services/tts-server` is the Python FastAPI sidecar that synthesizes speech, exposes readiness/liveness, and transcodes audio through `ffmpeg`.

## STRUCTURE

```
services/tts-server/
|-- app.py              # FastAPI routes, providers, audio trimming, logging
|-- readiness.py        # readiness payload and status-code rules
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
| Volume/gain | `volume.py` | Keep PCM math covered by `test_volume.py`. |
| Container behavior | `Dockerfile`, repo-root `docker-compose.yml` | Docker QA runs tests inside `/app`. |

## CONVENTIONS

- Dependencies are pinned in `pyproject.toml` and locked with `uv.lock`; update the lock with `uv lock` when changing runtime deps.
- Tests use `unittest`, including `IsolatedAsyncioTestCase` for async seams.
- In readiness route changes, keep unsupported voice keys at 400 and missing `ffmpeg` at 503.
- `gtts-ko` uses the streaming mode named `chunked_complete_ogg`; keep the Go client and README in sync when changing this.
- `ffmpeg` with `libopus` is a runtime dependency, not a test-only dependency.
- Provider failures are normalized into local exception/response shapes; keep HTTP status mapping covered by tests.
- Every synthesis that holds a slot runs under one wall-clock budget, `TTS_SERVER_SYNTH_BUDGET_SECONDS` (default 20, all voices; keep it below the Go client's `TTS_SYNTH_TIMEOUT`). It covers the slot wait, every provider request, and `ffmpeg`, and the provider connection is closed when it runs out: gTTS through `GttsDeadlineSession`, whose connections resolve names and connect address by address inside the remaining budget before their sockets are severed at the deadline; Edge and Cartesia by cancelling the per-attempt event loop. Name lookups run in bounded pools, so a lookup that never returns stays behind as a pool thread and a full pool fails new lookups at once: Edge and Cartesia share `resolver_executor`, and gTTS has its own `gtts_resolver_executor` so that hung Edge lookups cannot fail the gTTS fallback. Each pool has `TTS_SERVER_SYNTH_MAX_CONCURRENCY` threads and a queue a quarter of that, so the process-wide bound on resolver threads is twice the concurrency limit. A spent budget fails gTTS as a provider failure and Cartesia as the retryable `provider_unavailable` envelope with `upstream_status_class` `timeout`.
- A full sidecar answers 503 with code `synth_capacity_exhausted` and `Retry-After`; Cartesia voices get the same code inside the Cartesia envelope. Keep `internal/tts/synth_client.go` in sync when changing either shape.
- Failures of one request carry a stable `code` next to `error` on both synthesis endpoints: the provider-failure 503 is `synth_provider_unavailable` and the unexpected-failure 500 is `synth_failed`. The bot drops only that message for these codes and tears the session down for a code-less or unknown one, so the local-configuration 500 stays code-less and a new code must be added to `internal/tts/synth_client.go` and `internal/bot/tts_playback_failure_policy.go` together. Cartesia envelopes are separate and unchanged.

## ANTI-PATTERNS

- Do not import `edge_tts` or `httpx` at module import time; they stay lazy. `gtts`, `requests`, and `urllib3` load with `app.py` because the gTTS deadline transport is installed there.
- Do not add a provider request that can outlive the synthesis budget; a blocked read must be interruptible, not just timed per operation.
- Do not treat Edge and gTTS failures as identical unless the response contract says so.
- Do not remove timing headers or audio probe fields without checking Go playback metrics.

## TESTS

```bash
python -m unittest discover -s services/tts-server -p 'test_*.py'
docker compose exec -T poolbot_tts python -m unittest discover -s /app -p 'test_*.py'
```
