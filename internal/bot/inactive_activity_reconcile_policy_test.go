package bot

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"poolbot/internal/models"
)

type inactiveActivityReconcileContextKey struct{}

func inactiveActivityReconcileFixture() (*Bot, inactiveActivitySnapshot, models.Channel) {
	target, config := inactiveActivityPersistenceFixture()
	config.ConfigGeneration = 7
	b := &Bot{cleanupNowFn: func() time.Time { return *config.LastActivity }}
	s := inactiveActivitySnapshot{
		cell:       &inactiveActivityCell{channelID: target.ID},
		guildID:    target.GuildID,
		registered: true,
	}
	return b, s, config
}

func TestInactiveActivityReconcileUsesReturnedExactArm(t *testing.T) {
	for _, name := range []string{"current owner", "permission held without owner", "policy moved after persistence", "ambiguous crossed clear"} {
		t.Run(name, func(t *testing.T) {
			b, s, config := inactiveActivityReconcileFixture()
			ctx := context.WithValue(t.Context(), inactiveActivityReconcileContextKey{}, s.cell)
			s.exact = inactiveActivityEvidence{humanAt: config.LastActivity.Add(-time.Second), repair: true}
			key := (cleanupChannelTarget{GuildID: s.guildID, ID: s.cell.channelID}).taskKey()
			owner := newInactiveCleanupTaskFromConfig(s.cell.channelID, &config, nil)
			if name == "permission held without owner" {
				config.PermissionSuspendedAt = config.LastActivity
			} else {
				b.cleanupTasks = map[string]*CleanupTask{key: owner}
			}
			if name == "ambiguous crossed clear" {
				token := &inactiveActivityFinalization{expected: config, err: errors.New("clear response lost"), done: make(chan struct{})}
				close(token.done)
				s.exact.crossings.human = token
			}
			reads := 0
			b.getInactiveCleanupChannelConfigFn = func(got context.Context, guildID, channelID string) (*models.Channel, error) {
				if got.Value(inactiveActivityReconcileContextKey{}) != s.cell || got.Err() != nil || guildID != s.guildID || channelID != s.cell.channelID {
					t.Fatalf("wrong policy read: %v %s/%s", got, guildID, channelID)
				}
				reads++
				current := config
				if reads == 3 && name == "policy moved after persistence" {
					current.PolicyRevision++
				}
				return &current, nil
			}
			exact, overflow, retryAt, err := b.reconcileInactiveActivity(ctx, s)
			var want inactiveActivityMask
			wantReads := 3
			if name == "current owner" || name == "permission held without owner" {
				want = inactiveActivityHuman | inactiveActivityTimerRepair
			}
			if name == "ambiguous crossed clear" {
				wantReads = 2
				if err == nil || !strings.Contains(err.Error(), "persistence requires a database") {
					t.Fatalf("crossed clear should force a CAS instead of accepting an older receipt as covered: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if exact != want || overflow != 0 || !retryAt.IsZero() || reads != wantReads {
				t.Fatalf("got masks %v/%v retryAt=%v reads=%d; want exact=%v reads=%d", exact, overflow, retryAt, reads, want, wantReads)
			}
			if name == "permission held without owner" && b.currentCleanupTask(key) != nil {
				t.Fatal("activity started a permission-suspended task")
			}
		})
	}
}

func TestInactiveActivityReconcileGuildHistoryNeedsFreshPassAfterLowerBound(t *testing.T) {
	b, s, config := inactiveActivityReconcileFixture()
	s.overflow = inactiveActivityEvidence{humanAt: *config.LastActivity, repair: true}
	until := s.overflow.humanAt.Add(time.Duration(config.Interval) * time.Second)
	now := until.Add(-time.Nanosecond)
	b.cleanupNowFn = func() time.Time { return now }
	live := config
	b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
		current := live
		return &current, nil
	}
	fetches := 0
	b.fetchChannelMessagesPageTargetFn = func(target cleanupChannelTarget, before string) ([]*discordMessage, error) {
		if target.GuildID != s.guildID || target.ID != s.cell.channelID || before != "" {
			t.Fatalf("unexpected history target: %+v before=%q", target, before)
		}
		fetches++
		if fetches == 2 {
			live.PolicyRevision++ // The page is no longer authoritative.
		}
		return []*discordMessage{
			{ID: snowflakeID(*config.LastActivity), Author: &discordUser{ID: "bot", Bot: true}},
		}, nil
	}

	exact, overflow, retryAt, err := b.reconcileInactiveActivity(t.Context(), s)
	if exact != 0 || overflow != inactiveActivityTimerRepair || retryAt != until || err != nil || fetches != 1 {
		t.Fatalf("negative history must defer only human evidence: %v/%v retryAt=%v err=%v fetches=%d", exact, overflow, retryAt, err, fetches)
	}
	now = until
	exact, overflow, _, err = b.reconcileInactiveActivity(t.Context(), s)
	if exact != 0 || overflow != 0 || err == nil || fetches != 2 {
		t.Fatalf("elapsed bound must not settle an interrupted fresh history check: %v/%v err=%v fetches=%d", exact, overflow, err, fetches)
	}
	exact, overflow, retryAt, err = b.reconcileInactiveActivity(t.Context(), s)
	if exact != 0 || overflow != inactiveActivityTimerRepair|inactiveActivityHuman || !retryAt.IsZero() || err != nil || fetches != 3 {
		t.Fatalf("fresh stable check should honor elapsed lower bound: %v/%v retryAt=%v err=%v fetches=%d", exact, overflow, retryAt, err, fetches)
	}
}

func TestInactiveActivityReconcileGuildScopedHumanAccountsForOverflow(t *testing.T) {
	b, s, config := inactiveActivityReconcileFixture()
	s.overflow.humanAt = config.LastActivity.Add(-time.Second)
	b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) { return &config, nil }
	key := (cleanupChannelTarget{GuildID: s.guildID, ID: s.cell.channelID}).taskKey()
	b.cleanupTasks = map[string]*CleanupTask{key: newInactiveCleanupTask(s.cell.channelID, config.Interval, config.LastActivity, config.ConfigGeneration, nil)}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return []*discordMessage{{ID: snowflakeID(*config.LastActivity), Author: &discordUser{ID: "human"}}}, nil
	}
	exact, overflow, retryAt, err := b.reconcileInactiveActivity(t.Context(), s)
	if exact != 0 || overflow != inactiveActivityHuman || !retryAt.IsZero() || err != nil {
		t.Fatalf("scoped positive history covered by durable arm: %v/%v retryAt=%v err=%v", exact, overflow, retryAt, err)
	}
}

func TestInactiveActivityReconcilePolicyClassification(t *testing.T) {
	for _, name := range []string{"absent", "disabled", "invalid", "wrong target", "read error", "canceled during read"} {
		t.Run(name, func(t *testing.T) {
			b, s, config := inactiveActivityReconcileFixture()
			s.exact = inactiveActivityEvidence{humanAt: *config.LastActivity, repair: true}
			s.overflow.repair = true
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			readErr := errors.New("ambiguous policy read")
			b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
				switch name {
				case "absent":
					return nil, nil
				case "disabled":
					config.Enabled = false
				case "invalid":
					config.Interval = 0
				case "wrong target":
					config.ChannelID = "other-channel"
				case "read error":
					return nil, readErr
				case "canceled during read":
					cancel()
					return nil, nil
				}
				return &config, nil
			}
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				t.Fatal("classification must not fetch Discord history")
				return nil, nil
			}
			exact, overflow, retryAt, err := b.reconcileInactiveActivity(ctx, s)
			switch name {
			case "absent", "disabled", "invalid":
				if exact != inactiveActivityHuman|inactiveActivityTimerRepair || overflow != inactiveActivityTimerRepair || !retryAt.IsZero() || err != nil {
					t.Fatalf("fresh irrelevant policy should settle captured evidence: %v/%v retryAt=%v err=%v", exact, overflow, retryAt, err)
				}
			default:
				if exact != 0 || overflow != 0 || err == nil {
					t.Fatalf("ambiguous/canceled read should not settle evidence: %v/%v err=%v", exact, overflow, err)
				}
				if name == "read error" && !errors.Is(err, readErr) || name == "canceled during read" && !errors.Is(err, context.Canceled) {
					t.Fatalf("original error lost: %v", err)
				}
			}
		})
	}
}

func TestInactiveActivityReconcileTimerRequiresCompletedExactScan(t *testing.T) {
	for _, name := range []string{"completed", "nil interrupted by policy replacement", "permission held"} {
		t.Run(name, func(t *testing.T) {
			b, s, config := inactiveActivityReconcileFixture()
			config.Option = CleanupModeTimer
			s.exact.repair, s.overflow.repair = true, true
			s.exact.humanAt = *config.LastActivity
			ctx := context.WithValue(t.Context(), inactiveActivityReconcileContextKey{}, s.cell)
			var wantRetry time.Time
			if name == "permission held" {
				wantRetry = b.cleanupNow().Add(time.Minute)
				config.DeniedRetryAt = &wantRetry
			}
			b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) { return &config, nil }
			scoped := config
			b.getScopedTimerChannelConfigFn = func(got context.Context, guildID, channelID string) (*models.Channel, error) {
				if got.Value(inactiveActivityReconcileContextKey{}) != s.cell || got.Err() != nil || guildID != s.guildID || channelID != s.cell.channelID {
					t.Fatalf("timer scanner used wrong read: %v %s/%s", got, guildID, channelID)
				}
				current := scoped
				return &current, nil
			}
			fetches := 0
			b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
				fetches++
				if name == "nil interrupted by policy replacement" {
					scoped.PolicyRevision++ // Internal page validation exits nil before ensuring this ID.
					return []*discordMessage{{ID: snowflakeID(*config.LastActivity)}}, nil
				}
				return nil, nil
			}
			exact, overflow, retryAt, err := b.reconcileInactiveActivity(ctx, s)
			var wantExact, wantOverflow inactiveActivityMask
			wantFetches := 1
			switch name {
			case "completed":
				wantExact, wantOverflow = inactiveActivityHuman|inactiveActivityTimerRepair, inactiveActivityTimerRepair
			case "permission held":
				wantFetches = 0
			}
			if exact != wantExact || overflow != wantOverflow || retryAt != wantRetry || err != nil || fetches != wantFetches {
				t.Fatalf("got %v/%v retryAt=%v err=%v fetches=%d, want %v/%v retryAt=%v fetches=%d", exact, overflow, retryAt, err, fetches, wantExact, wantOverflow, wantRetry, wantFetches)
			}
		})
	}
}

func TestInactiveActivityReconcileRetriesDeniedWriteWithoutAnotherRequest(t *testing.T) {
	b, s, config := inactiveActivityReconcileFixture()
	s.overflow.humanAt = *config.LastActivity
	b.getInactiveCleanupChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
		current := config
		return &current, nil
	}
	fetches := 0
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		fetches++
		return nil, missingPermissionsError()
	}
	ctx := context.WithValue(t.Context(), inactiveActivityReconcileContextKey{}, s.cell)
	writes := 0
	writeErr := errors.New("permission CAS response lost")
	b.recordCleanupPermissionDenialFn = func(got context.Context, guildID, channelID string, revision int64, attempts int, retryAt time.Time) (*models.Channel, error) {
		if got.Value(inactiveActivityReconcileContextKey{}) != s.cell || got.Err() != nil || guildID != s.guildID || channelID != s.cell.channelID || revision != config.PolicyRevision || attempts != 0 || fetches != 1 {
			t.Fatalf("denial write changed scope: %v %s/%s revision=%d attempts=%d fetches=%d", got, guildID, channelID, revision, attempts, fetches)
		}
		writes++
		if writes == 1 {
			return nil, writeErr
		}
		config.DeniedAttempts++
		config.DeniedRetryAt = &retryAt
		return &config, nil
	}
	exact, overflow, _, err := b.reconcileInactiveActivity(ctx, s)
	var block *inactiveActivityReconcileBlocked
	if exact != 0 || overflow != 0 || !errors.As(err, &block) || !errors.Is(err, writeErr) || fetches != 1 || writes != 1 {
		t.Fatalf("ambiguous write lost its outstanding denial: %v/%v err=%v fetches=%d writes=%d", exact, overflow, err, fetches, writes)
	}
	blocked, retryAt, err := b.retryInactiveActivityReconcileBlock(ctx, block)
	wantRetry := b.cleanupNow().Add(computeTimerRetryDelay(0))
	if blocked || retryAt != wantRetry || err != nil || fetches != 1 || writes != 2 {
		t.Fatalf("retry should settle only the old denial and respect its hold: blocked=%v retryAt=%v err=%v fetches=%d writes=%d", blocked, retryAt, err, fetches, writes)
	}
	exact, overflow, retryAt, err = b.reconcileInactiveActivity(ctx, s)
	if exact != 0 || overflow != 0 || retryAt != wantRetry || err != nil || fetches != 1 || writes != 2 {
		t.Fatalf("held policy must do no Discord I/O: %v/%v retryAt=%v err=%v fetches=%d writes=%d", exact, overflow, retryAt, err, fetches, writes)
	}
}
