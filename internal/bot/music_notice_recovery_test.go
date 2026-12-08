package bot

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"poolbot/internal/database"
	"poolbot/internal/models"
)

type recoveryTestRuntime struct {
	discordRuntime
	t    *testing.T
	read func(context.Context, string, string, string, string) (string, string, error)
}

func (r recoveryTestRuntime) ReadMarkedMusicNoticePage(ctx context.Context, channel, bot, marker, before string, allowDispatch func() bool) (string, string, error) {
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > musicNoticeHistoryBudget {
		r.t.Errorf("read deadline %v, want a bounded context", deadline)
	}
	if r.read == nil {
		r.t.Error("unexpected history read")
		return "", "", nil
	}
	if allowDispatch == nil || !allowDispatch() {
		return "", "", errMusicNoticeDiscordDispatchRefused
	}
	return r.read(ctx, channel, bot, marker, before)
}

func (r recoveryTestRuntime) MusicNoticeBotUserID() string { return testRecoveryIntent().BotUserID }

func (r recoveryTestRuntime) VerifyMusicNoticeHistory(context.Context, string, func() bool) error {
	r.t.Error("recovery must not use the send preflight")
	return nil
}

func (r recoveryTestRuntime) CreateMarkedMusicNotice(context.Context, string, string, commandMessageSpec, string, func() bool) (string, error) {
	r.t.Error("recovery must not post a marked message")
	return "", nil
}

func (r recoveryTestRuntime) CreateChannelMessage(string, discordMessageSpec) (*discordMessage, error) {
	r.t.Error("recovery must not post a channel message")
	return nil, nil
}

func (r recoveryTestRuntime) ChannelMessageDelete(string, string) error {
	r.t.Error("recovery must not delete a channel message directly")
	return nil
}

func (r recoveryTestRuntime) ChannelMessagesBulkDelete(string, []string) error {
	r.t.Error("recovery must not bulk delete messages")
	return nil
}

func (r recoveryTestRuntime) Close(context.Context) error { return nil }

type recoveryTestStore struct {
	t               *testing.T
	guildID         string
	topologyVersion database.CleanupTopologyVersion
	readTopology    func(context.Context, string, string) (database.CleanupTopologyVersion, bool, error)
	claim           func(context.Context) (*models.MusicNoticeIntent, error)
	reschedule      func(context.Context, string, string, string, time.Duration) (bool, error)
	promote         func(context.Context, string, string, string, time.Time, time.Time) (bool, error)
	retire          func(context.Context, string, string) (bool, error)
	settlementWait  func()
}

func (s recoveryTestStore) ReadCleanupTopology(ctx context.Context, guild, channel string) (database.CleanupTopologyVersion, bool, error) {
	if s.readTopology != nil {
		return s.readTopology(ctx, guild, channel)
	}
	return s.topologyVersion, true, nil
}

func (s recoveryTestStore) ArmMusicNoticeIntent(context.Context, string, string, string, string, int64, database.CleanupTopologyVersion) (bool, error) {
	s.t.Error("recovery must not arm an intent")
	return false, nil
}

func (s recoveryTestStore) AbandonMusicNoticeIntent(context.Context, string) (bool, error) {
	s.t.Error("recovery must not abandon an uncertain intent")
	return false, nil
}

func (s recoveryTestStore) RetireClaimedMusicNoticeIntent(ctx context.Context, marker, token string, stillCurrent func() bool) (bool, error) {
	if s.retire == nil {
		s.t.Error("unexpected terminal retirement")
		return false, nil
	}
	if !s.settlementCurrent(stillCurrent) {
		return false, nil
	}
	return s.retire(ctx, marker, token)
}

func (s recoveryTestStore) ClaimDueMusicNoticeIntent(ctx context.Context, confirmedGuildIDs []string) (*models.MusicNoticeIntent, database.CleanupTopologyVersion, error) {
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > musicNoticeRecoveryBudget {
		s.t.Errorf("claim deadline %v, want a bounded context", deadline)
	}
	wantGuild := s.guildID
	if wantGuild == "" {
		wantGuild = testRecoveryIntent().GuildID
	}
	if len(confirmedGuildIDs) != 1 || confirmedGuildIDs[0] != wantGuild {
		s.t.Errorf("claim guilds = %q, want [%q]", confirmedGuildIDs, wantGuild)
	}
	if s.claim == nil {
		s.t.Fatal("unexpected claim")
	}
	intent, err := s.claim(ctx)
	return intent, s.topologyVersion, err
}

func (s recoveryTestStore) RescheduleMusicNoticeIntent(ctx context.Context, marker, token, before string, delay time.Duration, stillCurrent func() bool) (bool, error) {
	if s.reschedule == nil {
		s.t.Error("unexpected reschedule")
		return false, nil
	}
	if !s.settlementCurrent(stillCurrent) {
		return false, nil
	}
	return s.reschedule(ctx, marker, token, before, delay)
}

func (s recoveryTestStore) PromoteMusicNoticeIntent(ctx context.Context, marker, token, id string, createdAt, expiresAt time.Time, expectedTopology database.CleanupTopologyVersion, stillCurrent func() bool) (bool, error) {
	if expectedTopology != s.topologyVersion {
		s.t.Errorf("promotion topology = %+v, want %+v", expectedTopology, s.topologyVersion)
	}
	if s.promote == nil {
		s.t.Error("unexpected promotion without an exact match")
		return false, nil
	}
	if !s.settlementCurrent(stillCurrent) {
		return false, nil
	}
	return s.promote(ctx, marker, token, id, createdAt, expiresAt)
}

func (s recoveryTestStore) settlementCurrent(stillCurrent func() bool) bool {
	if stillCurrent == nil || !stillCurrent() {
		s.t.Error("settlement did not enter the store with a current witness")
		return false
	}
	if s.settlementWait != nil {
		s.settlementWait()
	}
	return stillCurrent()
}

func testRecoveryIntent() models.MusicNoticeIntent {
	return models.MusicNoticeIntent{
		GuildID: "100", ChannelID: "200", BotUserID: "300",
		Marker: "1234567890abcdef1234567890abcdef", LeaseToken: "test-lease-token", Attempts: 1,
	}
}

func newRecoveryTestBot(t *testing.T, store recoveryTestStore, read func(context.Context, string, string, string, string) (string, string, error)) *Bot {
	t.Helper()
	b := newTestBot()
	t.Cleanup(b.Stop)
	store.t = t
	b.musicNoticeIntentStoreOverride = store
	b.runtime = recoveryTestRuntime{discordRuntime: b.runtime, t: t, read: read}
	settleMusicNoticeTestTopology(t, b, testRecoveryIntent().GuildID, false)
	return b
}

func settleMusicNoticeTestTopology(t *testing.T, b *Bot, guild string, removed bool) {
	t.Helper()
	scope := cleanupTopologyScope{guildID: guild}
	if !b.publishCleanupTopology(scope, removed) {
		t.Fatal("topology receipt was not published")
	}
	settleMusicNoticeTestReceipt(t, b, scope, removed)
}

func settleMusicNoticeTestReceipt(t *testing.T, b *Bot, scope cleanupTopologyScope, removed bool) {
	t.Helper()
	receipt := requireCleanupTopologyHead(t, &b.cleanupTopology.inbox, time.Now(), scope, removed)
	b.settleCleanupTopologyReceipt(receipt, time.Time{})
}

func TestMusicNoticeRecoveryPersistsCursorAcrossRestartAndRediscoversDelayedNotice(t *testing.T) {
	intent := testRecoveryIntent()
	// Use a large attempt count to exercise bounded backoff at the end of history.
	intent.Attempts = 1 << 40
	intent.ArmedAt = time.Date(2026, time.November, 18, 12, 0, 0, 0, time.UTC)
	createdAt := intent.ArmedAt.Add(100 * time.Millisecond)
	now := createdAt.Add(2 * time.Hour)
	intent.AvailableAt = now
	matchedID, cursor := snowflakeID(createdAt), snowflakeID(createdAt.Add(-time.Minute))
	claimCalls, readCalls, reschedules, promotions := 0, 0, 0, 0
	store := recoveryTestStore{
		claim: func(context.Context) (*models.MusicNoticeIntent, error) {
			claimCalls++
			if now.Before(intent.AvailableAt) {
				return nil, nil
			}
			claimed := intent
			return &claimed, nil
		},
		reschedule: func(_ context.Context, marker, token, before string, delay time.Duration) (bool, error) {
			reschedules++
			if marker != intent.Marker || token != intent.LeaseToken || delay <= 0 {
				t.Fatalf("unexpected reschedule scope or delay: %q/%q %v", marker, token, delay)
			}
			intent.BeforeMessageID, intent.AvailableAt = before, now.Add(delay)
			return true, nil
		},
		promote: func(_ context.Context, marker, token, id string, gotCreated, expires time.Time) (bool, error) {
			promotions++
			if marker != intent.Marker || token != intent.LeaseToken || id != matchedID || !gotCreated.Equal(createdAt) || !expires.Equal(createdAt.Add(time.Minute)) {
				t.Fatalf("promotion = %q/%q/%q created=%v expires=%v", marker, token, id, gotCreated, expires)
			}
			return true, nil
		},
	}
	read := func(_ context.Context, channel, bot, marker, before string) (string, string, error) {
		readCalls++
		if channel != intent.ChannelID || bot != intent.BotUserID || marker != intent.Marker {
			t.Fatalf("history scope = %q/%q/%q, want armed scope", channel, bot, marker)
		}
		switch readCalls {
		case 1:
			if before != "" {
				t.Fatalf("first page should start at head, got %q", before)
			}
			return "", cursor, nil
		case 2:
			if before != cursor {
				t.Fatalf("new process read from %q, want durable cursor %q", before, cursor)
			}
			return "", "", nil
		case 3:
			if before != "" {
				t.Fatalf("later sweep should restart at head, got %q", before)
			}
			return matchedID, "", nil
		default:
			t.Fatal("unexpected extra page")
			return "", "", nil
		}
	}

	first := newRecoveryTestBot(t, store, read)
	first.recoverMusicNoticePage(t.Context())
	if intent.BeforeMessageID != cursor || readCalls != 1 || reschedules != 1 || promotions != 0 {
		t.Fatalf("after first page: cursor=%q reads=%d reschedules=%d promotions=%d", intent.BeforeMessageID, readCalls, reschedules, promotions)
	}
	first.Stop()
	now = intent.AvailableAt
	intent.LeaseToken = "lease-after-restart"
	restarted := newRecoveryTestBot(t, store, read)
	restarted.recoverMusicNoticePage(t.Context())
	if intent.BeforeMessageID != "" || readCalls != 2 || reschedules != 2 || promotions != 0 || intent.AvailableAt.Sub(now) != ExpiryRetryMaxDelay {
		t.Fatalf("after empty page: cursor=%q reads=%d reschedules=%d promotions=%d due=%v", intent.BeforeMessageID, readCalls, reschedules, promotions, intent.AvailableAt)
	}
	restarted.recoverMusicNoticePage(t.Context())
	if readCalls != 2 || claimCalls != 3 {
		t.Fatalf("retry before due time: claims=%d reads=%d", claimCalls, readCalls)
	}
	now = intent.AvailableAt
	restarted.recoverMusicNoticePage(t.Context())
	if readCalls != 3 || reschedules != 2 || promotions != 1 {
		t.Fatalf("after delayed appearance: reads=%d reschedules=%d promotions=%d", readCalls, reschedules, promotions)
	}
}

func TestMusicNoticeRecoveryDoesNotRetrySettlementAfterLeaseMiss(t *testing.T) {
	intent := testRecoveryIntent()
	matchedID := snowflakeID(time.Date(2026, time.November, 18, 12, 0, 0, 0, time.UTC))
	for _, match := range []bool{false, true} {
		t.Run(fmt.Sprint(match), func(t *testing.T) {
			settlements := 0
			store := recoveryTestStore{claim: func(context.Context) (*models.MusicNoticeIntent, error) { return &intent, nil }}
			if match {
				store.promote = func(_ context.Context, marker, token, id string, _, _ time.Time) (bool, error) {
					if marker != intent.Marker || token != intent.LeaseToken || id != matchedID {
						t.Fatal("promotion did not use claimed lease and exact match")
					}
					settlements++
					return false, nil
				}
			} else {
				store.reschedule = func(_ context.Context, marker, token, before string, _ time.Duration) (bool, error) {
					if marker != intent.Marker || token != intent.LeaseToken || before != "next" {
						t.Fatal("reschedule did not use claimed lease and cursor")
					}
					settlements++
					return false, nil
				}
			}
			b := newRecoveryTestBot(t, store, func(context.Context, string, string, string, string) (string, string, error) {
				if match {
					return matchedID, "", nil
				}
				return "", "next", nil
			})
			if delay := b.recoverMusicNoticePage(t.Context()); settlements != 1 || delay <= 0 {
				t.Fatalf("lease miss: settlements=%d delay=%v", settlements, delay)
			}
		})
	}
}

func TestMusicNoticeRecoveryRetiresOnlyTheClaimAfterTypedUnknownChannel(t *testing.T) {
	const secret = "raw-database-credentials"
	for _, tt := range []struct {
		name      string
		retired   bool
		retireErr error
		wantDelay time.Duration
	}{
		{name: "retired", retired: true, wantDelay: musicNoticeRecoveryPagePace},
		{name: "lost lease", wantDelay: musicNoticeRecoveryPagePace},
		{name: "store failure", retireErr: errors.New(secret), wantDelay: musicNoticeRecoveryIdlePoll},
	} {
		t.Run(tt.name, func(t *testing.T) {
			intent := testRecoveryIntent()
			intent.BeforeMessageID = "existing-cursor"
			var reads, retires int
			store := recoveryTestStore{
				claim: func(context.Context) (*models.MusicNoticeIntent, error) { return &intent, nil },
				retire: func(ctx context.Context, marker, token string) (bool, error) {
					retires++
					if marker != intent.Marker || token != intent.LeaseToken {
						t.Errorf("retirement scope = %q/%q, want exact claim", marker, token)
					}
					if deadline, ok := ctx.Deadline(); ctx.Err() != nil || !ok || time.Until(deadline) > musicNoticeRecoveryBudget {
						t.Errorf("retirement context: deadline=%v err=%v, want live and bounded", deadline, ctx.Err())
					}
					return tt.retired, tt.retireErr
				},
			}
			b := newRecoveryTestBot(t, store, func(_ context.Context, channel, bot, marker, before string) (string, string, error) {
				reads++
				if channel != intent.ChannelID || bot != intent.BotUserID || marker != intent.Marker || before != intent.BeforeMessageID {
					t.Error("history did not use the claimed intent scope and cursor")
				}
				return "", "", fmt.Errorf("history: %w", disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel"))
			})
			logs := captureBotLogsAtLevel(t, "warn", func() {
				if delay := b.recoverMusicNoticePage(t.Context()); delay != tt.wantDelay {
					t.Errorf("poll delay = %v, want %v", delay, tt.wantDelay)
				}
			})
			if reads != 1 || retires != 1 {
				t.Errorf("history reads = %d, retirements = %d; want one each", reads, retires)
			}
			if !strings.Contains(logs, `outcome="channel_unavailable"`) ||
				strings.Contains(logs, `outcome="retire_failed"`) != (tt.retireErr != nil) || strings.Contains(logs, secret) {
				t.Error("retirement did not log only the expected safe outcome categories")
			}
		})
	}
}

func TestMusicNoticeRecoveryKeepsCursorAndLogsOnlySafeErrorCategories(t *testing.T) {
	secret := "raw-rest-body-and-db-credentials"
	matchedID := snowflakeID(time.Date(2026, time.November, 18, 12, 0, 0, 0, time.UTC))
	tests := []struct {
		name, category          string
		historyErr              error
		claimErr, settlementErr error
		match                   string
		minDelay                time.Duration
		panicOnRead, noLease    bool
	}{
		{name: "transport failure", category: "discord_request_failed", historyErr: errors.New(secret)},
		{name: "missing history permissions", category: "access_denied", historyErr: disgoRESTError(http.StatusForbidden, discordErrCodeMissingPermissions, secret)},
		{name: "bare 404", category: "channel_unavailable", historyErr: disgoRESTError(http.StatusNotFound, 0, secret)},
		{name: "404 with a different Discord code", category: "discord_request_failed", historyErr: disgoRESTError(http.StatusNotFound, discordErrCodeUnknownMessage, secret)},
		{name: "unknown channel without 404", category: "channel_unavailable", historyErr: disgoRESTError(http.StatusBadGateway, discordErrCodeUnknownChannel, secret)},
		{name: "lookalike error", category: "channel_unavailable", historyErr: terminalChannelLookupError(http.StatusNotFound, discordErrCodeUnknownChannel, secret)},
		{name: "long rate limit", category: "rate_limited", historyErr: disgoRateLimitError("42"), minDelay: 42 * time.Second},
		{name: "claim error", category: "claim_failed", claimErr: errors.New(secret)},
		{name: "reschedule error", category: "reschedule_failed", historyErr: errors.New(secret), settlementErr: errors.New(secret)},
		{name: "promotion error", category: "promote_failed", match: matchedID, settlementErr: errors.New(secret)},
		{name: "malformed match", category: "invalid_match_id", match: secret},
		{name: "dependency panic", category: "panic", panicOnRead: true},
		{name: "missing recovery lease", category: "missing_lease", noLease: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			intent := testRecoveryIntent()
			intent.BeforeMessageID = "existing-cursor"
			if tt.noLease {
				intent.LeaseToken = ""
			}
			reads, reschedules, promotions := 0, 0, 0
			store := recoveryTestStore{
				claim: func(context.Context) (*models.MusicNoticeIntent, error) { return &intent, tt.claimErr },
				reschedule: func(_ context.Context, marker, token, before string, delay time.Duration) (bool, error) {
					reschedules++
					if marker != intent.Marker || token != intent.LeaseToken || before != intent.BeforeMessageID || delay <= 0 || delay < tt.minDelay {
						t.Errorf("reschedule = %q/%q cursor=%q delay=%v", marker, token, before, delay)
					}
					return tt.settlementErr == nil, tt.settlementErr
				},
				promote: func(context.Context, string, string, string, time.Time, time.Time) (bool, error) {
					promotions++
					return false, tt.settlementErr
				},
			}
			b := newRecoveryTestBot(t, store, func(context.Context, string, string, string, string) (string, string, error) {
				reads++
				if tt.panicOnRead {
					panic(secret)
				}
				return tt.match, "untrusted-new-cursor", tt.historyErr
			})
			logs := captureBotLogsAtLevel(t, "warn", func() {
				if delay := b.recoverMusicNoticePage(t.Context()); delay <= 0 || delay < tt.minDelay {
					t.Fatalf("poll delay = %v, want a positive delay of at least %v", delay, tt.minDelay)
				}
			})
			if !strings.Contains(logs, fmt.Sprintf(`outcome=%q`, tt.category)) {
				t.Fatalf("missing category %q in logs: %s", tt.category, logs)
			}
			for _, hidden := range []string{secret, intent.Marker, intent.LeaseToken, intent.BeforeMessageID} {
				if hidden != "" && strings.Contains(logs, hidden) {
					t.Error("recovery log exposes sensitive error or intent contents")
				}
			}
			wantReads, wantReschedules, wantPromotions := 1, 1, 0
			switch {
			case tt.claimErr != nil || tt.noLease:
				wantReads, wantReschedules = 0, 0
			case tt.panicOnRead:
				wantReschedules = 0
			case tt.match == matchedID:
				wantReschedules, wantPromotions = 0, 1
			}
			if reads != wantReads || reschedules != wantReschedules || promotions != wantPromotions {
				t.Errorf("reads=%d reschedules=%d promotions=%d, want %d/%d/%d", reads, reschedules, promotions, wantReads, wantReschedules, wantPromotions)
			}
		})
	}
}

func TestMusicNoticeRecoveryRequiresCurrentTopologyAfterClaim(t *testing.T) {
	const secret = "durable-topology-credentials"
	const readFailure = `outcome="topology_read_failed"`
	claimed := database.CleanupTopologyVersion{Guild: 4, Channel: 2}
	for _, tc := range []struct {
		name       string
		current    database.CleanupTopologyVersion
		active     bool
		readErr    error
		closeClaim bool
	}{
		{name: "durable read failed", readErr: errors.New(secret)},
		{name: "durable scope inactive", current: claimed},
		{name: "durable guild changed", current: database.CleanupTopologyVersion{Guild: 5, Channel: 2}, active: true},
		{name: "durable channel changed", current: database.CleanupTopologyVersion{Guild: 4, Channel: 3}, active: true},
		{name: "local scope closed at claim", closeClaim: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			intent := testRecoveryIntent()
			var b *Bot
			var claims, topologyReads int
			b = newRecoveryTestBot(t, recoveryTestStore{
				topologyVersion: claimed,
				claim: func(context.Context) (*models.MusicNoticeIntent, error) {
					claims++
					if tc.closeClaim {
						b.publishCleanupTopology(cleanupTopologyScope{guildID: intent.GuildID}, true)
					}
					return &intent, nil
				},
				readTopology: func(_ context.Context, guild, channel string) (database.CleanupTopologyVersion, bool, error) {
					topologyReads++
					if guild != intent.GuildID || channel != intent.ChannelID {
						t.Fatalf("topology read used wrong scope %s/%s", guild, channel)
					}
					return tc.current, tc.active, tc.readErr
				},
			}, nil)
			logs := captureBotLogsAtLevel(t, "warn", func() {
				if delay := b.recoverMusicNoticePage(t.Context()); delay != musicNoticeRecoveryIdlePoll {
					t.Errorf("poll delay = %v, want idle poll", delay)
				}
			})
			wantReads := 1
			if tc.closeClaim {
				wantReads = 0
			}
			if claims != 1 || topologyReads != wantReads {
				t.Errorf("claims=%d topology reads=%d, want 1/%d", claims, topologyReads, wantReads)
			}
			if strings.Contains(logs, secret) || strings.Contains(logs, readFailure) != (tc.readErr != nil) {
				t.Errorf("unexpected durable topology failure log: %s", logs)
			}
		})
	}
}

func TestMusicNoticeRecoveryDoesNotSettleAfterLocalTopologyChanges(t *testing.T) {
	const secret = "raw-discord-error-details"
	for _, tc := range []struct {
		name        string
		match, next string
		err         error
	}{
		{name: "exact match", match: snowflakeID(time.Date(2026, time.November, 18, 12, 0, 0, 0, time.UTC))},
		{name: "next cursor", next: "next-cursor"},
		{name: "typed unknown channel", err: disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, secret)},
		{name: "transport failure", err: errors.New(secret)},
		{name: "local veto", err: fmt.Errorf("history: %w", errMusicNoticeDiscordDispatchRefused)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			intent := testRecoveryIntent()
			var b *Bot
			var reads int
			b = newRecoveryTestBot(t, recoveryTestStore{
				claim: func(context.Context) (*models.MusicNoticeIntent, error) { return &intent, nil },
			}, func(context.Context, string, string, string, string) (string, string, error) {
				reads++
				if !errors.Is(tc.err, errMusicNoticeDiscordDispatchRefused) {
					settleMusicNoticeTestTopology(t, b, intent.GuildID, true)
					settleMusicNoticeTestTopology(t, b, intent.GuildID, false)
				}
				return tc.match, tc.next, tc.err
			})
			logs := captureBotLogsAtLevel(t, "warn", func() {
				if delay := b.recoverMusicNoticePage(t.Context()); delay != musicNoticeRecoveryIdlePoll {
					t.Errorf("poll delay = %v, want idle poll", delay)
				}
			})
			if reads != 1 || strings.Contains(logs, "music_notice_recovery") {
				t.Errorf("reads=%d, logs=%q; want one read and no retry log for stale result", reads, logs)
			}
		})
	}
}

func TestMusicNoticeRecoveryPublicationVetoesSettlementDuringStoreWait(t *testing.T) {
	for _, tc := range []struct {
		name        string
		match, next string
		err         error
	}{
		{name: "promote", match: snowflakeID(time.Date(2026, time.November, 18, 12, 0, 0, 0, time.UTC))},
		{name: "reschedule", next: "next-cursor"},
		{name: "retire", err: disgoRESTError(http.StatusNotFound, discordErrCodeUnknownChannel, "Unknown Channel")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			intent := testRecoveryIntent()
			var b *Bot
			var claims, reads, waits, writes int
			store := recoveryTestStore{
				topologyVersion: database.CleanupTopologyVersion{Guild: 4, Channel: 2},
				claim: func(context.Context) (*models.MusicNoticeIntent, error) {
					claims++
					return &intent, nil
				},
				settlementWait: func() {
					waits++
					// Close only the local witness while durable topology still matches.
					if !b.publishCleanupTopology(cleanupTopologyScope{guildID: intent.GuildID}, true) {
						t.Fatal("guild removal was not published during settlement")
					}
				},
			}
			commit := func() (bool, error) {
				writes++
				return true, nil
			}
			switch tc.name {
			case "promote":
				store.promote = func(context.Context, string, string, string, time.Time, time.Time) (bool, error) { return commit() }
			case "reschedule":
				store.reschedule = func(context.Context, string, string, string, time.Duration) (bool, error) { return commit() }
			case "retire":
				store.retire = func(context.Context, string, string) (bool, error) { return commit() }
			}
			b = newRecoveryTestBot(t, store, func(context.Context, string, string, string, string) (string, string, error) {
				reads++
				return tc.match, tc.next, tc.err
			})
			if delay := b.recoverMusicNoticePage(t.Context()); delay != musicNoticeRecoveryPagePace {
				t.Errorf("poll delay = %v, want %v", delay, musicNoticeRecoveryPagePace)
			}
			if claims != 1 || reads != 1 || waits != 1 || writes != 0 {
				t.Errorf("claims=%d reads=%d settlement waits=%d writes=%d, want 1/1/1/0", claims, reads, waits, writes)
			}
		})
	}
}

func TestMusicNoticeRecoveryWorkerWaitsWhenNoIntentIsDue(t *testing.T) {
	claims, waits := 0, 0
	b := newRecoveryTestBot(t, recoveryTestStore{claim: func(context.Context) (*models.MusicNoticeIntent, error) {
		claims++
		return nil, nil
	}}, nil)
	b.cleanupWaitFn = func(_ context.Context, delay time.Duration) bool {
		waits++
		if delay <= 0 || claims != waits {
			t.Fatalf("claims=%d waits=%d delay=%v, want a positive wait after each claim", claims, waits, delay)
		}
		return waits < 3
	}
	b.runMusicNoticeRecoveryWorker(t.Context())
	if claims != 3 || waits != 3 {
		t.Fatalf("claims=%d waits=%d, want three of each", claims, waits)
	}
}

func TestMusicNoticeRecoveryWorkerStartsOnceAndDoesNotBlockExpiryClaims(t *testing.T) {
	intent := testRecoveryIntent()
	historyStarted, historyStopped := make(chan struct{}, 2), make(chan struct{}, 2)
	b := newRecoveryTestBot(t, recoveryTestStore{claim: func(context.Context) (*models.MusicNoticeIntent, error) {
		return &intent, nil
	}}, func(ctx context.Context, _, _, _, _ string) (string, string, error) {
		historyStarted <- struct{}{}
		<-ctx.Done()
		historyStopped <- struct{}{}
		return "", "", ctx.Err()
	})
	wireNoopExpiryWorkerProcessingHooks(b)
	due := time.Date(2026, time.November, 18, 12, 0, 0, 0, time.UTC)
	b.nextPendingMessageExpiryDueAtFn = func(context.Context) (*time.Time, error) { return &due, nil }
	expiryClaimed := make(chan struct{}, 1)
	b.claimDueMessageExpiriesFn = func(context.Context, string) ([]*models.MessageExpiry, error) {
		select {
		case expiryClaimed <- struct{}{}:
		default:
		}
		return nil, nil
	}
	b.reapExpiredMessageExpiryLeasesFn = func(context.Context) (int64, error) { return 0, nil }

	b.startMusicNoticeRecoveryWorker()
	select {
	case <-historyStarted:
	case <-time.After(time.Second):
		t.Fatal("history did not start")
	}
	b.startMusicNoticeRecoveryWorker()
	b.backgroundWork.mu.Lock()
	tracked := b.backgroundWork.running
	b.backgroundWork.mu.Unlock()
	if tracked != 1 {
		t.Fatalf("tracked workers = %d, want exactly one recovery worker", tracked)
	}
	b.startExpiryWorker()
	select {
	case <-expiryClaimed:
	case <-time.After(time.Second):
		t.Fatal("blocked history prevented the ordinary expiry worker from claiming")
	}
	select {
	case <-historyStopped:
		t.Fatal("history returned before shutdown")
	case <-historyStarted:
		t.Fatal("started a second recovery worker")
	default:
	}
	b.Stop()
	select {
	case <-historyStopped:
	default:
		t.Fatal("Stop did not cancel and join the tracked recovery worker")
	}
}
