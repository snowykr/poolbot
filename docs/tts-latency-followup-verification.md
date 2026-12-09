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

- Buffered and streaming playback share a sender-local completion boundary. The Disgo transport
  writes Opus frames synchronously to UDP; there is no playback transport queue to poll. The
  structured timing fields `transport_drain_ms` and `transport_initial_pending_frames` remain
  present and are zero for direct sends.
- Buffered sidecar synthesis trims a conservative trailing low-energy tail after the existing
  leading trim, and gTTS chunked stream playback inherits that buffered synthesis behavior.
- For packet-triggered playback, the transport asserts speaking on the first Opus send. On transports
  that request explicit gTTS pre-signaling (including direct Disgo), PoolBot calls `Speaking(true)` and
  waits 60 ms before sending the first audio packet.
- After the final audio frame is sent and paced, playback sends five terminal Opus silence frames
  at 20 ms cadence. If speaking was asserted and playback is responsible for stopping it, playback
  then calls `Speaking(false)`. The next queued playback can start after that call returns, with no
  extra post-stop dwell and no guarantee about when the remote Discord UI updates.
- Eligible voices retain one-item buffered lookahead. This can prepare audio before the previous
  speaking cycle ends, but it does not start the next playback.

## Regression coverage added

- Buffered and streaming tests cover packet-triggered speaking. Streaming gTTS tests also check
  the explicit lead when the transport requests it.
- Buffered and streaming queue handoff waits for `Speaking(false)` to return. The streamed
  successor test also holds the previous stream at EOF and verifies connection reuse.
  Streamed-to-buffered handoff and packet-triggered speaking preserve terminal silence and
  stop order across jobs.
- Edge voices now default to the buffered synth path, so the same conservative trailing-trim
  behavior applies there as well.
- E2E transition tracking records ordered speaking start/stop transitions as evidence for the local
  contract, without treating remote Discord UI acknowledgement as deterministic.
- Direct Disgo transport tests cover synchronous UDP writes, speaking and egress timing, and
  transport-ready/dead-channel behavior.

## Verification of the original follow-up

The original latency follow-up was verified against the full repository validation stack:

- `go test ./internal/bot`
- `go test ./internal/disgovoice`
- `make build`
- `make test`
- `make race`
- `make lint`
- `make docker-build`
- `make docker-up && make docker-qa && make docker-down`
