# TTS warm voice-session root-cause plan

## What is already proven

- PoolBot synth, trim, first non-DTX packet creation, and first transport egress are already on time.
- The audible delay appears after sender-local egress.
- Once the delay appears on a warm voice session, it stays sticky across later jobs.
- A new Discord voice session clears the delay.

These constraints eliminate synth/trim/DTX as the primary cause and narrow the problem to state that survives inside the reused voice connection or below it.

## Ranked hypotheses

1. **Discord playout/jitter state bound to the warm voice session**
   - Explains post-send delay.
   - Explains why the problem stays sticky for later jobs on the same session.
   - Explains why a new voice session clears it.
2. **RTP sender continuity inside the reused transport**
   - `disgo` keeps RTP sender continuity inside the same `UDPConn` through sequence/timestamp/header state.
   - This can survive warm reuse without requiring PoolBot-level queueing delay.
3. **DAVE/E2EE media-session state**
   - DAVE state is session/epoch-bound and explicitly resets on new session or epoch changes.
   - This remains plausible because the delay boundary is after PoolBot's first egress.

## What this repository now needs to observe

Each playback attempt must record:

- whether it reused a warm voice connection,
- which local voice-connection generation carried the attempt,
- whether a diagnostic reconnect happened before the attempt,
- the existing sender-local transport timing fields.

Those fields let live evidence answer a stronger question than "did reconnect help?":

> Did the regression correlate with reuse of the same local voice-connection generation, or only with the broader Discord voice session?

## Acceptance criteria

The investigation path is good enough when all of the following are true:

1. Live playback logs show `warm_voice_connection_reused` and `voice_connection_generation` for every job.
2. Warm jobs on the same active connection keep the same generation.
3. A diagnostic reconnect produces a new generation.
4. Existing timing fields remain intact, so new metadata can be correlated with post-send delay.

## Next experiments

1. **Baseline correlation**
   - Reproduce a normal warm run.
   - Confirm whether delayed jobs cluster on one `voice_connection_generation`.
2. **Diagnostic reconnect comparison**
   - Repeat with diagnostic reconnect enabled.
   - Confirm that delayed jobs disappear when the generation changes.
3. **Decision point**
   - If only reconnect clears the issue, prioritize Discord playout/jitter or DAVE session state.
   - If a narrower transport reset later proves enough, prioritize RTP/speaking continuity.

## Explicit non-goals

- Do not ship disconnect/rejoin as the product fix.
- Do not add speculative timing sleeps without evidence.
- Do not re-open synth/trim/DTX investigations unless new logs contradict the current evidence.
