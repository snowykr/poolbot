# BOT PACKAGE GUIDE

## OVERVIEW

`internal/bot` owns Discord command handling, cleanup workers, TTS ingress, per-guild TTS sessions, and playback orchestration.

## WHERE TO LOOK

| Task | Location | Notes |
| --- | --- | --- |
| Runtime wiring | `bot.go` | Large orchestration file with many injected function seams for tests. |
| Command schema | `command_schema.go` | Slash-command names, options, and voice choices. |
| Command behavior | `commands.go`, `command_interaction*.go`, `command_response.go` | Discord interaction parsing and responses. |
| Cleanup | `cleanup.go`, `cleanup_mode.go`, `cleanup_channel_target.go`, `expiry_worker.go` | Inactive/timer/delete behavior and background expiry work. |
| TTS admission | `tts_ingress.go`, `tts_rejection.go`, `tts_lookup_cache.go`, `tts_readiness_cache.go` | Message filtering, cache use, and drop reasons. |
| TTS sessions | `tts_session_manager.go` | Per-guild queue, voice-channel lock, stale-job handling. |
| TTS playback | `tts_playback.go`, `tts_playback_failure_policy.go`, `tts_ogg_stream_parser.go`, `voice_adapter.go` | Synth readiness, failure scope, join, Opus parse/send, timing metrics. |
| Discord adapters | `discord_backend.go`, `disgo_mapping.go`, `runtime_adapter.go`, `state_adapter.go` | Keep SDK-specific code behind these boundaries. |

## CONVENTIONS

- Keep command schema changes in `command_schema.go`; do not duplicate command trees in tests or handlers.
- Treat `ttsIngressJob` fields as an observable timing contract. E2E, latency harness, and logs depend on those names.
- Session state is per guild. Preserve queue capacity, voice-channel conflict handling, and stale generation checks.
- Playback failure scope lives in `classifyTTSPlaybackFailure`: failures of one message (synth transport or oversized response, sidecar capacity exhaustion after one `Retry-After` retry, a sidecar `synthesize`/`synthesize-stream` status with body code `synth_provider_unavailable` or `synth_failed` (not retried, and a stream failure is not re-requested as buffered), text/model rejection, ffmpeg/packet errors, author left/moved/unavailable, stale config generation, selected bot unavailable) are job-scoped and keep the session and voice connection; voice connect/speak failures, voice-channel changes, cancellation, recovered panics, and unclassified errors (including sidecar statuses with no code or an unknown code) are terminal. After a job-scoped drop the worker still leaves when the queue is drained and only the bot remains in the channel.
- `bot.go` uses injected function fields heavily. Prefer existing seams when testing behavior instead of adding global state.
- TTS logs use structured event/outcome/reason fields from the local TTS logging helpers.
- Caches (`ttsChannelConfigCache`, readiness, lookup, user voice) must be invalidated on writes that change their backing state.

## ANTI-PATTERNS

- Do not call Discord SDK APIs from arbitrary files; use the backend/adapter surfaces already in this package.
- Do not collapse TTS ingress, session management, and playback into one path. Their tests isolate these stages.
- Do not remove generation checks around cleanup or TTS config writes; they prevent stale workers from winning races.

## TESTS

```bash
go test ./internal/bot
go test ./internal/bot -run TestDeterministicTTSLatencyHarnessReportRoundtripAndFIFO -count=1
```

High-signal files:

- `commands_flow_test.go` for command routing and responses.
- `cleanup_test.go` and `expiry_worker_test.go` for cleanup behavior.
- `tts_ingress_test.go`, `tts_session_manager_test.go`, `tts_playback_test.go`, and `tts_playback_failure_policy_test.go` for TTS flow.
- `test_flow_matrix_test.go` for the checked-in flow matrix contract.
