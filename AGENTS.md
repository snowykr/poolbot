# PROJECT KNOWLEDGE BASE

**Generated:** 2026-06-06
**Commit:** 663d89b
**Branch:** develop

## OVERVIEW

PoolBot is a Go Discord cleanup bot with TTS playback, PostgreSQL persistence, and a Python TTS sidecar. The production Discord path is `disgo` plus `godave/libdave`; CGO and `pkg-config` are part of the normal build surface.

## STRUCTURE

```
poolbot/
|-- cmd/poolbot/                 # main bot binary
|-- cmd/tts-discord-e2e/          # live two-bot Discord voice probe
|-- internal/bot/                 # command handling, cleanup, TTS orchestration
|-- internal/database/            # PostgreSQL repository and embedded migrations
|-- internal/discorde2e/          # live probe runner and env-gated tests
|-- internal/tts/                 # Go HTTP client for the TTS sidecar
|-- services/tts-server/          # Python FastAPI synth sidecar
|-- scripts/                      # native deps, legacy DB migration
|-- docker-compose.yml            # PostgreSQL + sidecar + bot runtime topology
`-- Makefile                      # canonical local and CI command surface
```

## WHERE TO LOOK

| Task | Location | Notes |
| --- | --- | --- |
| Bot startup/shutdown | `cmd/poolbot/main.go`, `internal/bot/bot.go` | `runApp` wires config, logger, DB migration, and bot lifecycle. |
| Slash commands | `internal/bot/command_schema.go`, `internal/bot/commands.go` | Korean command labels are user-facing API. |
| Cleanup behavior | `internal/bot/cleanup.go`, `internal/bot/expiry_worker.go` | Timer/inactive cleanup uses generation and lease semantics. |
| TTS admission/playback | `internal/bot/tts_ingress.go`, `internal/bot/tts_session_manager.go`, `internal/bot/tts_playback.go` | Ingress, per-guild queueing, synth readiness, voice join, and Opus send are separate stages. |
| TTS sidecar client | `internal/tts/synth_client.go`, `internal/tts/voice_catalog.go` | `/readyz` and `/synthesize` contract; voice keys are canonical here. |
| Database/schema | `internal/database/`, `internal/models/` | Repository methods and model structs must evolve together. |
| Live Discord probe | `cmd/tts-discord-e2e/`, `internal/discorde2e/` | Env-gated; `TTS_E2E_RUN_LIVE_TEST=true` is required for the Go live test. |
| Native dependency setup | `scripts/install_libdave.sh`, `Makefile`, `Dockerfile`, `.github/workflows/ci.yml` | Tests assert this wiring. |
| Sidecar runtime QA | `services/tts-server/`, `docker-compose.yml`, `make docker-qa` | Docker QA runs every sidecar `test_*.py` and checks `ffmpeg` `libopus`. |

## CODE MAP

| Symbol | Type | Location | Role |
| --- | --- | --- | --- |
| `runApp` | function | `cmd/poolbot/main.go` | Main process orchestration and signal handling. |
| `Bot` | struct | `internal/bot/bot.go` | Central runtime state and injected seams. |
| `commandDefinitions` | variable | `internal/bot/command_schema.go` | Slash-command source of truth. |
| `ttsSessionManager` | struct | `internal/bot/tts_session_manager.go` | Per-guild TTS queue/session owner. |
| `ttsIngressJob` | struct | `internal/bot/tts_ingress.go` | Cross-stage TTS timing and playback payload. |
| `Database.Migrate` | method | `internal/database/database.go` | Applies embedded ordered migrations. |
| `Database` repository methods | methods | `internal/database/repository.go` | Cleanup config, TTS config, role grants, receipts, and message-expiry leases. |
| `Run` | function | `internal/discorde2e/runner.go` | Live Discord voice probe. |
| `readyz` / `healthz` | handlers | `services/tts-server/app.py` | Sidecar readiness and liveness. |

## CONVENTIONS

- Use Go 1.26.11 from `go.mod`; Go targets require CGO because `godave/libdave` is linked through `pkg-config`.
- Prefer `make` targets over ad hoc commands; CI is intentionally close to `Makefile`.
- Keep Discord production paths on `disgo` and the SDK-neutral adapter/boundary models. `discordgo` is not part of the current runtime path.
- User-facing Discord command names/descriptions are Korean; preserve wording unless the task is product-copy work.
- Environment defaults live in `.env.example`; Docker overrides `TTS_SYNTH_BASE_URL` to `http://poolbot_tts:8080`.
- Runtime images run unprivileged (bot uid 1000, sidecar uid 10001) and pin the runtime base image and the uv image as `tag@sha256:<index digest>`; when bumping a tag, re-resolve the digest with `docker buildx imagetools inspect <image>:<tag>`.
- Structured errors belong in `internal/errors`; use typed helpers and preserve wrapping for `errors.Is` / `errors.As`.
- `test-flow-matrix.md` is a test-backed artifact. Update it with behavior changes covered by `internal/bot/test_flow_matrix_test.go`.

## ANTI-PATTERNS

- Do not bypass `make deps` / `make native-deps` when build failures involve `dave.pc`, `libdave`, CGO, or `pkg-config`.
- Do not treat `/healthz` and `/readyz` as interchangeable. `/healthz` is process liveness; `/readyz?voice_key=...` is capability readiness.
- Do not run live Discord E2E by default. It needs real Discord tokens, channel IDs, database config, and sidecar URL.
- Do not rewrite old numbered migrations for ordinary schema changes; append a migration and wire it into `Database.Migrate`.

## COMMANDS

```bash
make deps
make tidy
make build
make test
make race
make lint
make native-deps-verify
make migrate-legacy-db-verify
make docker-qa
```

Live/manual commands:

```bash
make docker-up
make docker-live-qa
make tts-discord-e2e
TTS_E2E_RUN_LIVE_TEST=true go test ./internal/discorde2e -run TestRunLiveDiscordE2EProbe -v
```

## NOTES

- `make lint` requires `golangci-lint` v2.15.0 on `PATH`; CI installs the release binary after verifying its pinned SHA-256.
- CI runs on pull requests, on pushes to `develop` and `main`, and on manual dispatch; a push to any other branch is verified only through an open PR.
- Database migration/concurrency tests use Docker-backed PostgreSQL helpers and skip when Docker is unavailable.
- `make docker-qa` assumes containers are already running from `make docker-up` or equivalent Compose setup.
