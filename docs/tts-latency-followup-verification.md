# TTS latency follow-up verification

## Original failure mode

Repeated TTS responses could feel progressively slower even when synthesis itself was healthy.
The user-observed symptom was more specific than a simple queue delay: the Discord green
speaking indicator could turn on first, then real audio would begin noticeably later.

## Root cause

The final follow-up investigation found two transport-level issues that could combine:

1. Guild playback completion treated "all Opus frames enqueued" as effectively done, even if
   earlier Opus frames were still buffered in the Discord voice transport.
2. PoolBot could call `Speaking(true)` before the first real Opus packet send on transport-backed
   connections, while the forked Discord voice sender already asserts speaking when it dequeues
   the first Opus frame.

That combination could produce the observed UX: the green indicator appeared immediately while
audible playback lagged behind queued transport drain.

## Implemented fixes

- Buffered playback and streaming playback now wait for transport backlog drain before they report
  playback completion or allow the next queued job to begin.
- Buffered sidecar synthesis trims a conservative trailing low-energy tail after the existing
  leading trim, and gTTS chunked stream playback inherits that buffered synthesis behavior.
- Transport-backed connections advertise `DelaySpeakingUntilFirstOpusSend() == true`, and the
  playback layer skips explicit pre-speak on those connections.
- Speaking state cleanup only sends `Speaking(false)` after speaking was actually asserted.
- Each played message now follows the local boundary contract: final audio drain, `Speaking(false)`,
  a short local inter-cycle dwell, then the next queued message may start.
- Transport drain waiting is bounded so a wedged sender clears the guild session instead of
  hanging the queue indefinitely, but the bound now scales with the observed pending Opus backlog
  so legitimate slow drain does not get misclassified as failure.
- Buffered non-streaming voices still keep one-item lookahead preparation so the latency fix does
  not regress earlier queue handoff improvements.

## Regression coverage added

- Buffered playback waits for pending Opus frames before completion.
- Buffered repeated playback waits for the previous transport drain before the next job starts.
- Streaming gTTS repeated playback waits for the previous transport drain before the next job
  starts.
- Buffered transport-backed playback does not pre-signal speaking before the first real send.
- Streaming transport-backed playback does not pre-signal speaking before the first real send.
- Edge voices now default to the buffered synth path, so the same conservative trailing-trim
  behavior applies there as well.
- E2E transition tracking records ordered speaking start/stop transitions as evidence for the local
  contract, without treating remote Discord UI acknowledgement as deterministic.
- Drain-timeout recovery clears the session instead of wedging the guild worker.
- Transport wrapper coverage includes pending-frame counting and transport-ready/dead-channel
  behavior.

## Verification performed

After the final follow-up code changes and the reviewer-discoverability doc updates (`README.md`
pointer plus `test-flow-matrix.md` rows), the final tree was rerun against the full repository
validation stack:

- `go test ./internal/bot`
- `go test ./internal/discordvoice`
- `make build`
- `make test`
- `make race`
- `make tts-latency-verify`
- `make lint`
- `make docker-build`
- `make docker-up && make docker-qa && make docker-down`

## Evidence location

This repository treats TTS latency harness evidence as generated verification output rather than a
committed golden blob. `make tts-latency-verify` regenerates the TTS latency harness artifacts under
`.sisyphus/evidence/`. On a clean checkout, if the current-track candidate artifacts are absent,
the command materializes them from the same deterministic harness outputs before deriving the Task
7~10 gate artifacts with fixed thresholds and checking those gate decisions against the expected
outcomes. The key generated files are:

- `.sisyphus/evidence/tts-latency-harness-warm.json`
- `.sisyphus/evidence/tts-latency-harness-cold.json`
- `.sisyphus/evidence/tts-latency-harness-backlog.json`
- `.sisyphus/evidence/tts-latency-harness-verification.json`

GitHub CI uploads those files as the `tts-latency-harness-evidence-and-task-7-10-gates` artifact.
