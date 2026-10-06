# TTS role grant reliability

## Original failure mode

Zero-role or sparse users could be treated as unresolved too early and get skipped before `addMemberRole`, especially during startup, cold cache, or partial member hydration paths.

## Implemented fixes

- Desired sparse/identity-only users stay in grant scope and can reach fail-open grant handling.
- Cold startup/cache-miss paths now enter retry and deferred-retry recovery instead of terminating reconciliation.
- Routine access candidate snapshots log member counts and resolution status, not the eligible-member ID roster. Individual role-operation diagnostics retain the affected user ID.
- When config confirmation keeps failing for a queued member refresh, the worker retains that request and schedules a deferred retry after bounded immediate attempts, including startup-safe reconciles. Exhausted live config lookups also schedule deferred tracked-grant cleanup after departures.
- The worker confirms active config before any queued member REST lookup; a deactivated config drops pending member refreshes, and departure cancels pending joins without requeuing snapshots for departed members so cleanup cannot be blocked by that lookup.
- A member REST failure defers only that member's grant and cleanup decisions, not the guild's other grants or removals. The exact failed request stays queued for bounded retry and deferred recovery; a replacement event still fences mutations until its newer refresh is processed.
- If reconciliation also fails during a member REST failure, both errors remain inspectable and appear in retry diagnostics. The refresh retains bounded/deferred recovery even when the reconciliation error alone would not be retryable; unresolved-member and cleanup recovery bookkeeping is preserved for both causes.
- Fresh REST roles are kept in the reconcile worker rather than overwriting the gateway member cache. If gateway-cached roles change during a lookup or before a role mutation, the worker retries its snapshot rather than attributing a concurrently assigned manual role to the bot. An Unknown Member response remains unresolved, so old cached role bits cannot silently suppress a grant; unresolved adds remain non-owning until a fresh lookup confirms them.
- Active live voice joins and moves queue a Discord REST member refresh for the per-guild reconcile worker before it evaluates role eligibility, preventing stale cached role assignments from suppressing a required role add. Departures discard pending refreshes and schedule tracked-grant cleanup without fetching the departed member. If config preflight fails, the event remains queued and the worker confirms active config before refreshing; inactive config discards the request. The refreshed member overrides older role-bearing voice-state snapshots for that reconcile pass. Repeated events for the same guild/user are coalesced into one pending refresh; a newer request supersedes an in-flight lookup, whose result is discarded before reconciling roles. A newly queued refresh restarts the worker before role mutations; transient lookup failures retain the request and use retry/backoff rather than proceeding with stale roles for the affected member.
- Ownership is split across durable states:
  - `intent_only`: persisted pre-add intent, non-owning
  - `unconfirmed`: ambiguous add outcome, non-owning
  - `applied_unconfirmed`: unresolved successful add, non-owning
  - `pending`: post-add owning recovery state
  - `tracked`: durably owned and cleanable grant
- If a successful Discord add cannot establish a durable grant row, the bot now falls back through:
  1. `tts_role_grants`
  2. `tts_role_grant_recoveries`
  3. `tts_role_grant_receipts`
  4. local journal receipt under `./logs/tts_role_grant_receipts.json`
- Recovery-only, receipt-only, and journal-only guilds are included in startup interest/snapshot scheduling.
- Recovery/receipt/journal rows are consumed during both inactive non-owning cleanup and owned cleanup.

## Verification performed

- Focused bot/database lifecycle, recovery, liveness, restart-safety, and sparse-startup hydration tests
- Full repo verification: `make deps && make build && make test && make race && make lint`
- Docker runtime QA on the current tree:
  - compose build for `poolbot` and `poolbot_tts`
  - health probe against `/healthz`
  - `test_readyz_unit.py`
  - `python -m unittest discover -s /app -p 'test_app.py'`
  - `ffmpeg -hide_banner -encoders | grep libopus`

## Explicit out-of-scope failure

The remaining irreducible case is a catastrophic, simultaneous persistence failure where:

1. Discord role add succeeds,
2. the main grant row write fails,
3. rollback fails,
4. recovery-marker write fails,
5. DB receipt write fails, and
6. local journal receipt write also fails.

At that point the role can exist in Discord with no durable ownership record anywhere. This is treated as an infrastructure-level total persistence failure, not a remaining repo-local sparse-user classification or reconcile bug.
