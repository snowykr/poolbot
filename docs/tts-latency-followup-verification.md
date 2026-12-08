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

- Buffered and streaming playback share a sender-local completion boundary. The direct Disgo
  transport writes Opus frames directly and reports no pending backlog. When a transport reports
  queued Opus frames, playback waits for that audio backlog to drain before sending terminal silence.
- Buffered sidecar synthesis trims a conservative trailing low-energy tail after the existing
  leading trim, and gTTS chunked stream playback inherits that buffered synthesis behavior.
- For packet-triggered playback, the transport asserts speaking on the first Opus send. On transports
  that request explicit gTTS pre-signaling (including direct Disgo), PoolBot calls `Speaking(true)` and
  waits 60 ms before sending the first audio packet.
- After the final audio frame is paced and any reported backlog drains, playback sends five terminal
  Opus silence frames at 20 ms cadence. If speaking was asserted and playback is responsible for
  stopping it, playback then calls `Speaking(false)`. The next queued playback can start after that
  call returns, with no extra post-stop dwell and no guarantee about when the remote Discord UI updates.
- Transport drain waiting is bounded so a wedged sender clears the guild session instead of
  hanging the queue indefinitely, but the bound now scales with the observed pending Opus backlog
  so legitimate slow drain does not get misclassified as failure.
- Eligible voices retain one-item buffered lookahead. This can prepare audio before the previous
  speaking cycle ends, but it does not start the next playback.

## Regression coverage added

- Buffered playback waits for pending Opus frames before completion.
- Buffered repeated playback waits for the previous transport drain before the next job starts.
- Streaming gTTS repeated playback waits for the previous transport drain before the next job
  starts.
- Buffered and streaming tests cover packet-triggered speaking. Streaming gTTS tests also
  check the explicit lead when the transport requests it.
- Buffered queue handoff waits for `Speaking(false)` to return. Streamed-to-buffered handoff and
  delayed-speaking playback without backlog preserve terminal silence and stop order across jobs.
- Edge voices now default to the buffered synth path, so the same conservative trailing-trim
  behavior applies there as well.
- E2E transition tracking records ordered speaking start/stop transitions as evidence for the local
  contract, without treating remote Discord UI acknowledgement as deterministic.
- Drain-timeout recovery clears the session instead of wedging the guild worker.
- Direct disgo transport tests cover synchronous UDP writes, speaking and egress timing, and
  transport-ready/dead-channel behavior. Playback tests exercise drain with a transport that
  exposes a nonzero backlog.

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
