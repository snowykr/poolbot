| Phase | Area | Scenario | Expected Outcome |
| --- | --- | --- | --- |
| 1A | Interaction response | initial embed response | `respondWithEmbed` sends embed payload and ephemeral flag |
| 1A | Interaction response | deferred response retry | `respondInteractionDeferred` retries once and returns error on repeated failure |
| 1A | Interaction response | follow-up retry | `followUpWithEmbed` retries once and keeps ephemeral webhook params |
| 1B | Command routing | unsupported interaction | `onInteractionCreate` ignores non-command interactions |
| 1B | Command routing | unknown command | unknown commands do not dispatch handlers |
| 1B | Command routing | `/풀봇 삭제 상태 [채널]` | command routes through dedicated delete status flow, defers, defaults to the interaction channel when omitted, resolves the selected channel, and returns status; legacy setup-status invocation is rejected |
| 1B | Permission gate | delete without permission | delete command returns permission-denied embed and skips handler execution |
| 1B | Permission gate | manage-messages permission | `checkUserPermissions` allows moderator permission |
| 1B | Permission gate | named role permission | `checkUserPermissions` allows configured role names |
| 1B | TTS routing | `/풀봇 tts 목소리` | TTS voice path bypasses admin-only gate, preserves external-mode explanatory copy, and persists baseline canonical choices in order (`Edge TTS 여성`, `Edge TTS 남성`, `gTTS 한국어(보조)`); the four Cartesia choices (`cartesia-haeun`, `cartesia-minji`, `cartesia-taehyun`, `cartesia-jaewon`) are exposed only when sidecar readiness reports all four configured |
| 1C | Immediate cleanup | invalid time input | `handleImmediateCleanup` reports validation error |
| 1C | Immediate cleanup | full cleanup | `handleImmediateCleanup` reports full-delete success count |
| 1C | Immediate cleanup | duration filter | `executeImmediateCleanup` deletes only messages within duration window |
| 1C | Immediate cleanup | fetch failure | `executeImmediateCleanup` returns fetch errors without reporting false deletions |
| 1C | Delete fallback | bulk delete failure | `deleteMessages` falls back to single deletes and reports partial success |
| 1D | Handler wrappers | inactive cleanup success | inactive config persists and runtime starts with success follow-up |
| 1D | Handler wrappers | `/풀봇 삭제 끄기` disable success | dedicated delete disable path removes config and returns disabled follow-up |
| 1D | Handler wrappers | timer cleanup success | timer config persists and runtime starts with success follow-up |
| 1D | Handler wrappers | legacy `시간:끄기` rejected | setup time token `끄기` is invalid and does not remove cleanup config |
| 1D | Handler wrappers | status lookup failure | `handleShowStatus` reports config lookup failure |
| 2A | Ready glue | register success path | `registerCommands` bulk-overwrites the global command set, exposing Cartesia voice choices only from an all-or-nothing ready catalog |
| 2A | Ready glue | register failure continuation | `handleReadyEvent` still loads persistent data when registration fails |
| 2B | Bot lifecycle | start | `Start` uses session open path and surfaces failures |
| 2B | Bot lifecycle | start failure | `Start` wraps and returns session open failures |
| 2B | Bot lifecycle | stop | `Stop` cancels cleanup tasks, clears registry, and closes session |
| 2B | Voice gateway diagnostics | gateway close and resume snapshots | primary and music/TTS voice gateway close/resume observers emit privacy-safe `voice_gateway_diagnostics` snapshots with bounded `close_error_class` values and allowlisted gateway close attrs; matching TTS gateway closes emit `tts_session` diagnostics with `gateway_disconnect` reason; matching non-reconnectable gateway closes clear matching TTS sessions, request music stop, and discard music playback failure notifiers |
| 2B | Dependency logging privacy | disgo dependency and panic recovery logs | sanitized non-close disgo dependency messages preserve safe operator detail with unsafe string attrs redacted, voice manager panic recovery logs only `panic_present`, and raw panic payload text is never emitted |
| 2B | Main orchestration | config failure | app fails before logger init |
| 2B | Main orchestration | database init failure | logger closes and startup aborts |
| 2B | Main orchestration | migration failure | database closes and bot creation is skipped |
| 2B | Main orchestration | bot start failure | database closes and bot stop is not called |
| 2B | Main orchestration | graceful shutdown | app starts, waits for signal, logs shutdown, stops bot, closes DB/logger |
| 3 | Config lifecycle | missing required env | `Load` rejects missing `DISCORD_TOKEN` |
| 3 | Config lifecycle | default values | `Load` applies DB/log/timezone defaults |
| 3 | Config lifecycle | `.env` in working directory | `Load` reads required values from local `.env` |
| 3B | TTS role gating | `/풀봇 tts 봇` command save and validation | saves the selected TTS bot user id; accepts PoolBot self or an external bot through the same validation path; requires the selected account to be a server member and a bot account; schedules startup reconcile |
| 3B | TTS role gating | `/풀봇 tts 채팅역할` command save and hierarchy check | rejects roles the bot cannot manage; requires bot to sit higher in role hierarchy and have Manage Roles permission |
| 3B | TTS role gating | partial config saved but incomplete | config persists when channel/bot/chat role(s) missing; remains inactive until all three are configured |
| 3B | TTS role gating | startup reconcile restores access | on startup the bot runs per-guild reconcile to grant roles to eligible voice occupants and remove tracked grants for inactive configs |
| 3B | TTS role gating | live voice membership reconcile | every voice membership change revalidates the persisted TTS access config before scheduling reconcile, so stale in-memory interest state cannot suppress an active role grant; no privileged member-intent live resync |
| 3B | TTS role gating | tracked vs manual role preservation | only bot-tracked grants are auto-removed; manually assigned chat-role holders are preserved |
| 4A | TTS mode selection | `/풀봇 tts 봇` selects PoolBot self | selected-bot write keeps PoolBot as the active TTS bot, direct playback mode stays enabled, and later ingress/playback use self-mode revalidation |
| 4A | TTS mode selection | `/풀봇 tts 봇` selects external bot | selected-bot write switches playback mode away from PoolBot self, cancels in-memory self-mode sessions, and disables PoolBot voice participation |
| 4A | TTS ingress/runtime | valid guild-text admission after cleanup | `onMessageCreate` finishes cleanup bookkeeping first, then admits a self-mode guild-text TTS job with snapshotted voice/config state |
| 4A | TTS ingress/runtime | DM/thread/forum/stage/attachment-only rejection | admission fails closed for unsupported surfaces and non-readable payloads without remote Discord lookups |
| 4A | TTS ingress/runtime | queue full drop | guild-local admission drops with the structured `queue_full` reason when the in-memory queue is at capacity |
| 4A | TTS ingress/runtime | restart does not replay queued speech | queued speech remains in-memory only and is discarded on bot/session-manager shutdown |
| 4B | TTS playback revalidation | author-left drop | playback revalidation drops with the structured `author_left` reason when the author is no longer in a voice channel |
| 4B | TTS playback revalidation | author-moved drop | playback revalidation drops with the structured `author_moved` reason when the author leaves the snapshotted target channel |
| 4B | TTS playback revalidation | config-generation mismatch drop | playback revalidation drops with the structured `config_generation_mismatch` reason when live TTS config diverges from the queued snapshot |
| 4B | TTS playback revalidation | selected-bot-not-self drop | playback revalidation drops with the structured `selected_bot_not_self` reason when PoolBot is no longer the selected TTS bot |
| 4B | TTS playback runtime | sidecar-not-ready drop | playback emits the structured `sidecar_not_ready` reason when the selected sidecar voice does not become ready in time; Cartesia has no fallback to another provider |
| 4B | TTS playback runtime | synth success/failure and ffmpeg failure | playback emits structured `synth_success`, `synth_failure`, and `ffmpeg_failure` reasons around the sidecar/encoder path |
| 4B | TTS playback runtime | connect failure and sender-local playback completion | voice join/connect failures emit `connect_failure`, while successful playback emits `playback_sender_completion` with `completion_boundary="sender_local"` and packet counts |
| 4B | TTS playback runtime | queued transport drain blocks next playback | completed-audio playback does not start the next guild job until pending Opus frames from the previous playback drain out of the transport queue |
| 4B | TTS playback runtime | queued playback boundary | a completed job imposes no fixed post-speaking dwell before the next guild job begins |
| 4B | TTS playback runtime | queued canonical-voice lookahead | Existing Edge/gTTS queued canonical-voice lookahead remains unchanged, while Cartesia queued jobs synthesize only when selected for playback and use completed audio without streaming |
| 4B | Discord voice E2E | rapid queued TTS burst | `TTS_E2E_BURST_COUNT` sends every trigger without a client delay and reports `max_inter_packet_gap_ms`; a continuous remote speaking state is valid when all observed audio remains within the configured gap threshold |
| 4B | TTS playback runtime | transport drain timeout recovery | if pending Opus frames do not drain within the bounded timeout, the guild playback session clears and disconnects instead of wedging indefinitely |
| 4B | TTS playback runtime | idle disconnect after last playback | an otherwise idle guild playback session disconnects and clears its lock with the structured `idle_disconnect` reason after `TTS_PLAYBACK_IDLE_TIMEOUT` has elapsed since the last successful TTS playback |
| 4B | TTS playback runtime | bot alone immediate disconnect | when all human users leave the connected target voice channel and only PoolBot remains, the guild playback session disconnects immediately and clears its lock without waiting for the idle timeout |
| 4B | TTS log privacy | provider and playback failures | TTS admission/playback/session error logs include bounded error class, sanitized `error_detail`, `error_fingerprint`, and structured reason/status values while never logging raw provider text, user text, URL, path, or token fragments |
| 4B | Cartesia deployment and audio contract | sidecar-only secret, configured command exposure, and per-voice gain | Compose forwards `CARTESIA_API_KEY` only to `poolbot_tts`, never mounts `.env` or forwards the key to PoolBot, preserves PoolBot environment overrides including `YTDLP_PROXY`, documents sidecar-plus-bot recreation with secret-safe readiness validation, and applies the documented Haeun/Minji/Taehyun/Jaewon provider-volume calibration |
| 5A | Music channel config | `/풀봇 음악 채널` | command stores the selected guild text channel in `music_channels`, creates or refreshes one persistent panel for that guild, and deletes the previous channel panel when the configured music channel changes |
| 5A | Music panel lifecycle | startup and resume reconciliation | ready/resume reconciliation reloads persisted music channel configs and best-effort ensures the stored panel without failing bot startup |
| 5A | Music panel lifecycle | deleted panel recreation and forbidden identity retention | unknown stored messages recreate a new panel and replace the stored ID, while forbidden/unknown-channel fetch failures retain the stored ID and do not create duplicates |
| 5A | Music panel interactions | add modal, keyword replacement, raw URL ingress, and shared admission | add button opens a modal, keyword modal submit defers then follows up, raw URL failures consume the original URL message, send requester-visible same-channel notices before deleting it for missing voice (`먼저 음성 채널에 입장해 주세요.`), admission failures such as queue full (`대기열이 가득 찼습니다.`), and unplayable URL notices for country restriction (`풀봇 서버가 위치한 국가에서 재생 불가능한 영상입니다.`), playlist-only links (`플레이리스트 링크는 아직 지원하지 않습니다.`), live tracks (`라이브 음악은 재생할 수 없습니다.`), and bot-verification raw URL notices (`YouTube에서 자동화된 요청으로 판단해 노래 정보를 차단했습니다. 다른 영상이나 검색어를 시도해 주세요.`), schedules raw URL failure notices for dedicated TTL deletion independent of cleanup channel config, treats already-deleted notices as successful cleanup, and ensures raw provider details stay hidden, keyword change deletes the stale search ephemeral before searching when possible, sends a loading ephemeral before replacement search on delete success, updates the original response to disabled loading before searching on delete failure, final results replace the loading state, and panel add owns the add/search admission path including pre-metadata queue-full rejection, classified search/delivery failure logs, queue-item-scoped playback failure ephemerals with sanitized failure reasons, and notifier cleanup when users remove, skip, restart, or stop queued panel tracks |
| 5A | Music panel interactions | queue select stale generation and display-only behavior | queue select values encode snapshot generation plus stable queue item ID; stale generations return `음악 패널 상태가 변경되었습니다. 다시 시도해 주세요.` and selecting a queue item never reorders playback |
| 5A | Music panel interactions | unauthorized and wrong-panel rejection | controls fail closed unless the user is an Administrator or in the active music voice channel, and wrong-channel or stale panel message IDs are rejected ephemerally |
| 5A | Music command routing | channel-only slash command surface | `/풀봇 음악 채널` remains the only music slash subcommand; removed playback/control/status leaves fall through to the unknown music command response for stale invocations |
| 5A | Music panel admission policy | live and unsafe URL rejection | panel-based music add rejects live tracks, non-YouTube URLs, local/private URL hosts, and resolved non-YouTube metadata before enqueue while allowing finite long tracks |
| 5A | Music queue/session | queue capacity, previous, pause/resume, stop, skip, and voice lock | guild music sessions enforce exactly 25 pending tracks, stable queue IDs/generation, previous restart/history semantics, pause by frame backpressure, stop/next controls, same-guild voice-channel conflict rejection, and voice lock release after queue drain |
| 5A | Music panel refresh | session and message-create driven refresh | session events and music channel configuration changes schedule coalesced panel refreshes, and newer non-bot messages in the configured music channel schedule a debounced recreate to keep the panel latest without bot-authored loops |
| 5B | Music runtime | yt-dlp, Deno JavaScript runtime, YTDLP_PROXY, ffmpeg, active spool quota, and music voice adapter path | `yt-dlp` and the Deno JavaScript runtime are installed in the runtime image, proxy args come from credential-free `YTDLP_PROXY`, finite single-video long tracks are admitted without a duration cap, playback timeout is track duration plus `MUSIC_PLAYBACK_TIMEOUT_GRACE` when known, pending queue entries do not spool temp files, active per-guild download spool bytes are limited by `MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD`, and the bot-path canary drives `yt-dlp -> ffmpeg -> voice` with non-header Opus frames |
| 5B | Music log privacy | yt-dlp and music playback failures | yt-dlp metadata command failures return sentinel plus bounded context only; music admission/playback logs include bounded error class, sanitized `error_detail`, `error_status` when present, and `error_fingerprint`, and raw query, title, URL, path, and token details stay out of logs |
| 5B | Music/TTS interaction | separate Discord bot account | music playback uses `MUSIC_DISCORD_TOKEN` and a separate voice manager from TTS, so active TTS and active music no longer block each other across features |
| 5B | Music shutdown | bot stop cancels active music playback | `Bot.Stop` shuts down the music session manager, cancels active playback contexts, clears queued tracks, releases music voice ownership, and cancels pending panel refresh workers |
| 3 | Logger lifecycle | invalid level | `Init` falls back to info level |
| 3 | Logger lifecycle | log directory failure | `Init` falls back to stdout when log dir creation fails |
| 3 | Logger lifecycle | nil close | `Close` succeeds with nil rotator |
| 3 | Database lifecycle | unreachable DB | `New` returns ping failure |
| 3 | Database lifecycle | nil close | `Close` succeeds with nil DB |
