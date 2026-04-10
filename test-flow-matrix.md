| Phase | Area | Scenario | Expected Outcome |
| --- | --- | --- | --- |
| 1A | Interaction response | initial embed response | `respondWithEmbed` sends embed payload and ephemeral flag |
| 1A | Interaction response | deferred response retry | `respondInteractionDeferred` retries once and returns error on repeated failure |
| 1A | Interaction response | follow-up retry | `followUpWithEmbed` retries once and keeps ephemeral webhook params |
| 1B | Command routing | unsupported interaction | `onInteractionCreate` ignores non-command interactions |
| 1B | Command routing | unknown command | unknown commands do not dispatch handlers |
| 1B | Command routing | `/풀봇 삭제 상태` | command routes through delete flow, defers, resolves channel, and returns status |
| 1B | Permission gate | delete without permission | delete command returns permission-denied embed and skips handler execution |
| 1B | Permission gate | manage-messages permission | `checkUserPermissions` allows moderator permission |
| 1B | Permission gate | named role permission | `checkUserPermissions` allows configured role names |
| 1B | TTS routing | voice subcommand | TTS voice path bypasses admin-only gate and returns follow-up |
| 1C | Immediate cleanup | invalid time input | `handleImmediateCleanup` reports validation error |
| 1C | Immediate cleanup | full cleanup | `handleImmediateCleanup` reports full-delete success count |
| 1C | Immediate cleanup | duration filter | `executeImmediateCleanup` deletes only messages within duration window |
| 1C | Immediate cleanup | fetch failure | `executeImmediateCleanup` returns fetch errors without reporting false deletions |
| 1C | Delete fallback | bulk delete failure | `deleteMessages` falls back to single deletes and reports partial success |
| 1D | Handler wrappers | inactive cleanup success | inactive config persists and runtime starts with success follow-up |
| 1D | Handler wrappers | inactive cleanup disable success | inactive disable path removes config and returns disabled follow-up |
| 1D | Handler wrappers | timer cleanup success | timer config persists and runtime starts with success follow-up |
| 1D | Handler wrappers | timer cleanup disable success | timer disable path removes config and returns disabled follow-up |
| 1D | Handler wrappers | status lookup failure | `handleShowStatus` reports config lookup failure |
| 2A | Ready glue | register success path | `registerCommands` bulk-overwrites the global command set |
| 2A | Ready glue | register failure continuation | `onReady` still loads persistent data when registration fails |
| 2B | Bot lifecycle | start | `Start` uses session open path and surfaces failures |
| 2B | Bot lifecycle | start failure | `Start` wraps and returns session open failures |
| 2B | Bot lifecycle | stop | `Stop` cancels cleanup tasks, clears registry, and closes session |
| 2B | Main orchestration | config failure | app fails before logger init |
| 2B | Main orchestration | database init failure | logger closes and startup aborts |
| 2B | Main orchestration | migration failure | database closes and bot creation is skipped |
| 2B | Main orchestration | bot start failure | database closes and bot stop is not called |
| 2B | Main orchestration | graceful shutdown | app starts, waits for signal, logs shutdown, stops bot, closes DB/logger |
| 3 | Config lifecycle | missing required env | `Load` rejects missing `DISCORD_TOKEN` |
| 3 | Config lifecycle | default values | `Load` applies DB/log/timezone defaults |
| 3 | Config lifecycle | `.env` in working directory | `Load` reads required values from local `.env` |
| 3B | TTS role gating | `/풀봇 tts 봇` command save and validation | saves external bot user id; requires the selected account to be a server member and a bot account; schedules startup reconcile |
| 3B | TTS role gating | `/풀봇 tts 채팅역할` command save and hierarchy check | rejects roles the bot cannot manage; requires bot to sit higher in role hierarchy and have Manage Roles permission |
| 3B | TTS role gating | partial config saved but incomplete | config persists when channel/bot/chat role(s) missing; remains inactive until all three are configured |
| 3B | TTS role gating | startup reconcile restores access | on startup the bot runs per-guild reconcile to grant roles to eligible voice occupants and remove tracked grants for inactive configs |
| 3B | TTS role gating | live role membership resync boundary | live Discord role membership changes are only reflected after a voice-state, config-change, or startup reconcile; no privileged member-intent live resync |
| 3B | TTS role gating | tracked vs manual role preservation | only bot-tracked grants are auto-removed; manually assigned chat-role holders are preserved |
| 3 | Logger lifecycle | invalid level | `Init` falls back to info level |
| 3 | Logger lifecycle | log directory failure | `Init` falls back to stdout when log dir creation fails |
| 3 | Logger lifecycle | nil close | `Close` succeeds with nil rotator |
| 3 | Database lifecycle | unreachable DB | `New` returns ping failure |
| 3 | Database lifecycle | nil close | `Close` succeeds with nil DB |
