package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestReplaceChannelConfigClearsLastActivity(t *testing.T) {
	t.Run("inactive to timer clears stale timestamp", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 123000000, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &stored)

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "timer",
			Interval:  300,
		}, time.Date(2026, time.March, 11, 17, 30, 0, 456789123, time.UTC), CleanupTopologyVersion{})
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		assertChannelRow(t, db.db, &channelRow{
			Enabled:      true,
			Option:       "timer",
			Interval:     300,
			LastActivity: nil,
		})
	})

	t.Run("off removes inactive row", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &stored)

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   false,
			Option:    "off",
		}, time.Now(), CleanupTopologyVersion{})
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		assertChannelRow(t, db.db, nil)
	})

	t.Run("off removes timer row", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 300, nil)

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "off",
		}, time.Now(), CleanupTopologyVersion{})
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		assertChannelRow(t, db.db, nil)
	})
}

func TestTimerModeClearsLastActivity(t *testing.T) {
	db := newTestDatabase(t)

	err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Enabled:   true,
		Option:    "timer",
		Interval:  600,
	}, time.Date(2026, time.March, 11, 18, 0, 0, 987654321, time.UTC), CleanupTopologyVersion{})
	if err != nil {
		t.Fatalf("ReplaceChannelConfig returned error: %v", err)
	}

	assertChannelRow(t, db.db, &channelRow{
		Enabled:      true,
		Option:       "timer",
		Interval:     600,
		LastActivity: nil,
	})
}

func TestTimerTTLChangeKeepsLastActivityNil(t *testing.T) {
	db := newTestDatabase(t)
	insertChannel(t, db.db, "timer", 600, nil)

	err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Enabled:   true,
		Option:    "timer",
		Interval:  300,
	}, time.Date(2026, time.March, 11, 18, 15, 0, 321654987, time.UTC), CleanupTopologyVersion{})
	if err != nil {
		t.Fatalf("ReplaceChannelConfig returned error: %v", err)
	}

	assertChannelRow(t, db.db, &channelRow{
		Enabled:      true,
		Option:       "timer",
		Interval:     300,
		LastActivity: nil,
	})
}

func TestReplaceChannelConfigRejectsInvalidIntervals(t *testing.T) {
	tests := []struct {
		name        string
		option      string
		interval    int
		wantMessage string
	}{
		{name: "inactive requires positive interval", option: "inactive", interval: 0, wantMessage: "inactive cleanup interval must be greater than 0"},
		{name: "timer requires minimum ttl", option: "timer", interval: models.TimerCleanupMinimumIntervalSeconds - 1, wantMessage: fmt.Sprintf("timer cleanup interval must be at least %d seconds", models.TimerCleanupMinimumIntervalSeconds)},
		{name: "timer requires maximum ttl", option: "timer", interval: models.TimerCleanupMaximumIntervalSeconds + 1, wantMessage: fmt.Sprintf("timer cleanup interval must be at most %d seconds", models.TimerCleanupMaximumIntervalSeconds)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db := newTestDatabase(t)

			err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
				GuildID:   "guild-1",
				ChannelID: "channel-1",
				Enabled:   true,
				Option:    test.option,
				Interval:  test.interval,
			}, time.Now(), CleanupTopologyVersion{})
			if err == nil {
				t.Fatal("expected ReplaceChannelConfig to reject invalid interval")
			}
			if !strings.Contains(err.Error(), test.wantMessage) {
				t.Fatalf("expected error containing %q, got %v", test.wantMessage, err)
			}

			assertChannelRow(t, db.db, nil)
		})
	}
}

func TestReplaceTimerConfigAndRequeueMessageExpiriesRollsBackOnRequeueFailure(t *testing.T) {
	db := newTestDatabase(t)
	insertChannel(t, db.db, "timer", 600, nil)

	if _, err := db.db.Exec(`ALTER TABLE message_expiries RENAME TO message_expiries_hidden`); err != nil {
		t.Fatalf("failed to hide message_expiries table: %v", err)
	}
	defer func() {
		if _, err := db.db.Exec(`ALTER TABLE message_expiries_hidden RENAME TO message_expiries`); err != nil {
			t.Fatalf("failed to restore message_expiries table: %v", err)
		}
	}()

	err := db.ReplaceTimerConfigAndRequeueMessageExpiries(t.Context(), &models.ChannelConfig{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Enabled:   true,
		Option:    "timer",
		Interval:  300,
	}, CleanupTopologyVersion{})
	if err == nil {
		t.Fatal("expected atomic timer config requeue to fail when message_expiries is unavailable")
	}

	assertChannelRow(t, db.db, &channelRow{
		Enabled:          true,
		Option:           "timer",
		Interval:         600,
		LastActivity:     nil,
		ConfigGeneration: int64Ptr(1),
	})
}

func TestReplaceTimerConfigAndRequeueMessageExpiriesUpdatesConfigAndRequeuesRows(t *testing.T) {
	db := newTestDatabase(t)
	insertChannel(t, db.db, "timer", 600, nil)

	createdAt := time.Date(2026, time.March, 11, 18, 0, 0, 0, time.UTC)
	leaseToken := "lease-token"
	workerID := "worker-1"
	lastError := "temporary failure"
	leaseUntil := createdAt.Add(5 * time.Minute)

	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "pending-row",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdAt,
		ExpiresAt:        createdAt.Add(10 * time.Minute),
		AvailableAt:      createdAt.Add(10 * time.Minute),
		ConfigGeneration: 1,
		Attempts:         2,
		State:            models.MessageExpiryStatePending,
		LastError:        &lastError,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "leased-row",
		Source:           models.MessageExpirySourceBotFollowup,
		CreatedAt:        createdAt.Add(time.Minute),
		ExpiresAt:        createdAt.Add(11 * time.Minute),
		AvailableAt:      createdAt.Add(11 * time.Minute),
		ConfigGeneration: 1,
		Attempts:         3,
		State:            models.MessageExpiryStateLeased,
		LeaseToken:       &leaseToken,
		LeaseUntil:       &leaseUntil,
		WorkerID:         &workerID,
		LastError:        &lastError,
	})
	deletingToken := "deleting-token"
	deletingWorker := "worker-deleting"
	deletingLeaseUntil := createdAt.Add(6 * time.Minute)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "deleting-row",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdAt.Add(2 * time.Minute),
		ExpiresAt:        createdAt.Add(12 * time.Minute),
		AvailableAt:      createdAt.Add(12 * time.Minute),
		ConfigGeneration: 1,
		Attempts:         4,
		State:            models.MessageExpiryStateDeleting,
		LeaseToken:       &deletingToken,
		LeaseUntil:       &deletingLeaseUntil,
		WorkerID:         &deletingWorker,
		LastError:        &lastError,
	})
	noticeExpiresAt := createdAt.Add(90 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "timer-replace-notice",
		Source:           models.MessageExpirySourceMusicURLNotice,
		CreatedAt:        createdAt.Add(3 * time.Minute),
		ExpiresAt:        noticeExpiresAt,
		AvailableAt:      noticeExpiresAt,
		ConfigGeneration: 0,
		State:            models.MessageExpiryStatePending,
	})

	config := &models.ChannelConfig{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Enabled:   true,
		Option:    "timer",
		Interval:  300,
	}
	if err := db.ReplaceTimerConfigAndRequeueMessageExpiries(t.Context(), config, CleanupTopologyVersion{}); err != nil {
		t.Fatalf("ReplaceTimerConfigAndRequeueMessageExpiries returned error: %v", err)
	}

	assertChannelRow(t, db.db, &channelRow{
		Enabled:          true,
		Option:           "timer",
		Interval:         300,
		LastActivity:     nil,
		ConfigGeneration: int64Ptr(2),
	})
	if config.ConfigGeneration == nil || *config.ConfigGeneration != 2 {
		t.Fatalf("expected config generation 2 after atomic timer update, got %+v", config)
	}

	pending := queryMessageExpiryByMessageID(t, db.db, "pending-row")
	if pending == nil {
		t.Fatal("expected pending row to remain queued")
	}
	if pending.State != models.MessageExpiryStatePending || pending.ConfigGeneration != 2 {
		t.Fatalf("expected pending row to be requeued with generation 2, got %+v", pending)
	}
	if pending.ExpiresAt != pending.CreatedAt.Add(5*time.Minute) || pending.AvailableAt != pending.CreatedAt.Add(5*time.Minute) {
		t.Fatalf("expected pending row due time to be recomputed from created_at, got %+v", pending)
	}
	if pending.Attempts != 2 || pending.LastError == nil || *pending.LastError != lastError {
		t.Fatalf("expected pending row to preserve attempts/error metadata, got %+v", pending)
	}

	leased := queryMessageExpiryByMessageID(t, db.db, "leased-row")
	if leased == nil {
		t.Fatal("expected leased row to remain queued")
	}
	if leased.State != models.MessageExpiryStatePending || leased.ConfigGeneration != 2 {
		t.Fatalf("expected leased row to return to pending with generation 2, got %+v", leased)
	}
	if leased.ExpiresAt != leased.CreatedAt.Add(5*time.Minute) || leased.AvailableAt != leased.CreatedAt.Add(5*time.Minute) {
		t.Fatalf("expected leased row due time to be recomputed from created_at, got %+v", leased)
	}
	if leased.Attempts != 0 || leased.LeaseToken != nil || leased.LeaseUntil != nil || leased.WorkerID != nil || leased.LastError != nil {
		t.Fatalf("expected leased row to clear lease state on requeue, got %+v", leased)
	}

	deleting := queryMessageExpiryByMessageID(t, db.db, "deleting-row")
	if deleting == nil {
		t.Fatal("expected deleting row to remain queued")
	}
	if deleting.State != models.MessageExpiryStatePending || deleting.ConfigGeneration != 2 {
		t.Fatalf("expected deleting row to be safely requeued with generation 2, got %+v", deleting)
	}
	if deleting.ExpiresAt != deleting.CreatedAt.Add(5*time.Minute) || deleting.AvailableAt != deleting.CreatedAt.Add(5*time.Minute) {
		t.Fatalf("expected deleting row due time to be recomputed from created_at, got %+v", deleting)
	}
	if deleting.Attempts != 0 || deleting.LeaseToken != nil || deleting.LeaseUntil != nil || deleting.WorkerID != nil || deleting.LastError != nil {
		t.Fatalf("expected deleting row to clear stale delete lease state on requeue, got %+v", deleting)
	}

	notice := queryMessageExpiryByMessageID(t, db.db, "timer-replace-notice")
	if notice == nil {
		t.Fatal("expected music URL notice row to remain queued")
	}
	if notice.Source != models.MessageExpirySourceMusicURLNotice || !notice.ExpiresAt.Equal(noticeExpiresAt) || notice.ConfigGeneration != 0 {
		t.Fatalf("expected music URL notice expiry to remain timer-independent, got %+v", notice)
	}
}

func TestRemoveTimerPolicyDeletesConfigAndQueueTogether(t *testing.T) {
	db := newTestDatabase(t)
	now := time.Now().Add(-time.Minute)
	insertChannel(t, db.db, "timer", 600, nil)
	leaseToken := "atomic-disable-lease"
	workerID := "worker-1"
	leaseUntil := time.Now().Add(10 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "atomic-disable-pending",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "atomic-disable-other-state",
		Source:           models.MessageExpirySourceBotFollowup,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		State:            models.MessageExpiryStateDeleting,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "atomic-disable-leased",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		Attempts:         1,
		State:            models.MessageExpiryStateLeased,
		LeaseToken:       &leaseToken,
		LeaseUntil:       &leaseUntil,
		WorkerID:         &workerID,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "atomic-disable-notice",
		Source:           models.MessageExpirySourceMusicURLNotice,
		CreatedAt:        now,
		ExpiresAt:        now.Add(time.Minute),
		AvailableAt:      now.Add(time.Minute),
		ConfigGeneration: 0,
		State:            models.MessageExpiryStatePending,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-2",
		MessageID:        "atomic-disable-other-channel",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})

	stored := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
	if removed, err := db.RemoveTimerPolicyIfMatchesAndInvalidateMessageExpiries(t.Context(), stored.GuildID, stored.ChannelID, stored.Interval, stored.ConfigGeneration, stored.PolicyRevision); err != nil || !removed {
		t.Fatalf("exact timer teardown: removed=%t, err=%v", removed, err)
	}
	assertChannelRow(t, db.db, nil)
	if row := queryMessageExpiryByMessageID(t, db.db, "atomic-disable-pending"); row != nil {
		t.Fatalf("expected pending row to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "atomic-disable-other-state"); row != nil {
		t.Fatalf("expected deleting row to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "atomic-disable-leased"); row != nil {
		t.Fatalf("expected leased row to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "atomic-disable-notice"); row == nil || row.Source != models.MessageExpirySourceMusicURLNotice {
		t.Fatalf("expected music URL notice row to remain queued after timer config removal, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "atomic-disable-other-channel"); row == nil {
		t.Fatal("expected other channel row to remain")
	}
}

func TestRemoveTimerPolicyRequiresExactRevisionBeforeInvalidatingExpiry(t *testing.T) {
	db := newTestDatabase(t)
	insertChannel(t, db.db, "timer", 600, nil)
	// A replacement may keep the timer generation and interval unchanged.
	if _, err := db.db.Exec(`UPDATE channels SET policy_revision = 2 WHERE guild_id = $1 AND channel_id = $2`, "guild-1", "channel-1"); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(-time.Minute)
	for _, row := range []*models.MessageExpiry{
		{MessageID: "same-generation-timer", Source: models.MessageExpirySourceUserMessage, ConfigGeneration: 1},
		{MessageID: "same-generation-notice", Source: models.MessageExpirySourceMusicURLNotice},
	} {
		row.GuildID, row.ChannelID = "guild-1", "channel-1"
		row.CreatedAt, row.ExpiresAt, row.AvailableAt = now, now, now
		row.State = models.MessageExpiryStatePending
		insertMessageExpiryRow(t, db.db, row)
	}

	removed, err := db.RemoveTimerPolicyIfMatchesAndInvalidateMessageExpiries(t.Context(), "guild-1", "channel-1", 600, 1, 1)
	if err != nil || removed {
		t.Fatalf("stale revision removed = %v, err = %v; want false, nil", removed, err)
	}
	assertChannelRow(t, db.db, &channelRow{Enabled: true, Option: "timer", Interval: 600, ConfigGeneration: int64Ptr(1)})
	if row := queryMessageExpiryByMessageID(t, db.db, "same-generation-timer"); row == nil || row.ConfigGeneration != 1 || row.State != models.MessageExpiryStatePending {
		t.Fatalf("stale teardown disturbed the successor expiry: %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "same-generation-notice"); row == nil || row.Source != models.MessageExpirySourceMusicURLNotice {
		t.Fatalf("stale teardown disturbed the notice: %+v", row)
	}

	removed, err = db.RemoveTimerPolicyIfMatchesAndInvalidateMessageExpiries(t.Context(), "guild-1", "channel-1", 600, 1, 2)
	if err != nil || !removed {
		t.Fatalf("current revision removed = %v, err = %v; want true, nil", removed, err)
	}
	assertChannelRow(t, db.db, nil)
	if row := queryMessageExpiryByMessageID(t, db.db, "same-generation-timer"); row != nil {
		t.Fatalf("current teardown left a timer expiry: %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "same-generation-notice"); row == nil || row.Source != models.MessageExpirySourceMusicURLNotice {
		t.Fatalf("current teardown disturbed the notice: %+v", row)
	}
}

func TestRemoveTimerPolicyIfMatchesAndInvalidateMessageExpiries(t *testing.T) {
	t.Run("stale generation or interval removes neither config nor queue", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Now().Add(-time.Minute)
		insertChannel(t, db.db, "timer", 600, nil)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-disable-stale",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        now,
			ExpiresAt:        now,
			AvailableAt:      now,
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})

		stored := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
		expiry := queryMessageExpiryByMessageID(t, db.db, "guarded-disable-stale")
		if expiry == nil {
			t.Fatal("expected fixture expiry row to be stored")
		}
		for _, tc := range []struct {
			name       string
			interval   int
			generation int64
		}{
			{name: "stale generation", interval: stored.Interval, generation: stored.ConfigGeneration + 1},
			{name: "stale interval", interval: stored.Interval - 300, generation: stored.ConfigGeneration},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if removed, err := db.RemoveTimerPolicyIfMatchesAndInvalidateMessageExpiries(t.Context(), stored.GuildID, stored.ChannelID, tc.interval, tc.generation, stored.PolicyRevision); err != nil || removed {
					t.Fatalf("timer teardown on stale snapshot: removed=%t, err=%v", removed, err)
				}
				if got := mustReadCleanupPolicy(t, db, stored.GuildID, stored.ChannelID); !reflect.DeepEqual(got, stored) {
					t.Fatalf("guarded miss changed policy: got %+v, want %+v", got, stored)
				}
				if got := queryMessageExpiryByMessageID(t, db.db, expiry.MessageID); !reflect.DeepEqual(got, expiry) {
					t.Fatalf("guarded miss changed queued expiry: got %+v, want %+v", got, expiry)
				}
			})
		}
	})

	t.Run("matching config rolls back when expiry delete fails", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-disable-rollback",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        time.Now().Add(-time.Minute),
			ExpiresAt:        time.Now().Add(-time.Minute),
			AvailableAt:      time.Now().Add(-time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})

		stored := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
		if _, err := db.db.Exec(`ALTER TABLE message_expiries RENAME TO message_expiries_hidden`); err != nil {
			t.Fatalf("failed to hide message_expiries table: %v", err)
		}
		defer func() {
			if _, err := db.db.Exec(`ALTER TABLE message_expiries_hidden RENAME TO message_expiries`); err != nil {
				t.Fatalf("failed to restore message_expiries table: %v", err)
			}
		}()

		removed, err := db.RemoveTimerPolicyIfMatchesAndInvalidateMessageExpiries(t.Context(), stored.GuildID, stored.ChannelID, stored.Interval, stored.ConfigGeneration, stored.PolicyRevision)
		if removed || !isPostgresError(err, "42P01") || !strings.Contains(err.Error(), "failed to atomically invalidate message expiries") {
			t.Fatalf("want false and the missing expiry table error, got removed=%t, err=%v", removed, err)
		}

		if got := mustReadCleanupPolicy(t, db, stored.GuildID, stored.ChannelID); !reflect.DeepEqual(got, stored) {
			t.Fatalf("rollback changed policy: got %+v, want %+v", got, stored)
		}
		var count int
		if err := db.db.QueryRow(`SELECT COUNT(*) FROM message_expiries_hidden WHERE guild_id = $1 AND channel_id = $2 AND message_id = $3`, stored.GuildID, stored.ChannelID, "guarded-disable-rollback").Scan(&count); err != nil {
			t.Fatalf("failed to count hidden guarded rollback rows: %v", err)
		}
		if count != 1 {
			t.Fatalf("expected hidden guarded rollback rows to remain after rollback, got %d", count)
		}
	})
}

func TestInactiveEnableSetsCurrentLastActivity(t *testing.T) {
	t.Run("fresh inactive enable writes normalized current timestamp", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Date(2026, time.March, 11, 18, 30, 0, 987654321, time.FixedZone("KST", 9*60*60))
		expected := now.UTC().Truncate(time.Microsecond)

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "inactive",
			Interval:  600,
		}, now, CleanupTopologyVersion{})
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		assertChannelRow(t, db.db, &channelRow{
			Enabled:      true,
			Option:       "inactive",
			Interval:     600,
			LastActivity: &expected,
		})
	})

	t.Run("inactive interval change refreshes timestamp", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &stored)
		now := time.Date(2026, time.March, 11, 19, 0, 0, 111222333, time.UTC)
		expected := now.UTC().Truncate(time.Microsecond)

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "inactive",
			Interval:  1200,
		}, now, CleanupTopologyVersion{})
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		assertChannelRow(t, db.db, &channelRow{
			Enabled:      true,
			Option:       "inactive",
			Interval:     1200,
			LastActivity: &expected,
		})
	})

	t.Run("timer to inactive sets current timestamp", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		now := time.Date(2026, time.March, 11, 20, 0, 0, 444555666, time.UTC)
		expected := now.UTC().Truncate(time.Microsecond)

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "inactive",
			Interval:  300,
		}, now, CleanupTopologyVersion{})
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		assertChannelRow(t, db.db, &channelRow{
			Enabled:      true,
			Option:       "inactive",
			Interval:     300,
			LastActivity: &expected,
		})
	})

	t.Run("replace-path timestamp clears with normalized snapshot", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Date(2026, time.March, 11, 18, 30, 0, 987654321, time.UTC)

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "inactive",
			Interval:  600,
		}, now, CleanupTopologyVersion{})
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		snapshot := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
		expected := time.Date(2026, time.March, 12, 3, 30, 0, 987654999, time.FixedZone("KST", 9*60*60))
		snapshot.LastActivity = &expected
		cleared, err := db.ClearInactiveActivityIfCurrent(t.Context(), *snapshot)
		if err != nil {
			t.Fatalf("ClearInactiveActivityIfCurrent returned error: %v", err)
		}
		if !cleared {
			t.Fatal("expected replace-path timestamp to clear with normalized snapshot")
		}

		assertLastActivity(t, db.db, nil)
	})

	t.Run("replace-path timestamp advances with newer normalized activity", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Date(2026, time.March, 11, 18, 30, 0, 987654321, time.UTC)

		err := db.ReplaceChannelConfig(t.Context(), &models.ChannelConfig{
			GuildID:   "guild-1",
			ChannelID: "channel-1",
			Enabled:   true,
			Option:    "inactive",
			Interval:  600,
		}, now, CleanupTopologyVersion{})
		if err != nil {
			t.Fatalf("ReplaceChannelConfig returned error: %v", err)
		}

		updatedAt := time.Date(2026, time.March, 11, 18, 31, 0, 123456789, time.UTC)
		snapshot := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
		advanced, err := db.AdvanceInactiveActivity(t.Context(), *snapshot, updatedAt, false)
		if err != nil || advanced == nil {
			t.Fatalf("expected replace-path timestamp to advance with newer activity, got %+v, %v", advanced, err)
		}
		if advanced.Option != "inactive" || advanced.ConfigGeneration != 2 {
			t.Fatalf("expected inactive row at generation 2, got %+v", advanced)
		}

		expected := updatedAt.UTC().Truncate(time.Microsecond)
		if advanced.LastActivity == nil || !advanced.LastActivity.Equal(expected) || advanced.LastActivity.Location() != time.UTC {
			t.Fatalf("returned last activity = %v, want normalized UTC timestamp %v", advanced.LastActivity, expected)
		}
		assertLastActivity(t, db.db, &expected)
	})
}

func TestAdvanceInactiveActivity(t *testing.T) {
	const guildID, channelID = "guild-1", "channel-1"
	t.Run("updates nil last activity", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Date(2026, time.March, 11, 17, 0, 0, 123456000, time.UTC)
		insertChannel(t, db.db, "inactive", 600, nil)

		snapshot := mustReadCleanupPolicy(t, db, guildID, channelID)
		advanced, err := db.AdvanceInactiveActivity(t.Context(), *snapshot, now, false)
		if err != nil || advanced == nil {
			t.Fatalf("expected nil last_activity to be updated, got %+v, %v", advanced, err)
		}
		if advanced.Option != "inactive" || advanced.Interval != 600 || advanced.ConfigGeneration != 2 {
			t.Fatalf("expected inactive row at generation 2 with interval 600, got %+v", advanced)
		}

		assertLastActivity(t, db.db, &now)
	})

	t.Run("updates active inactive row and returns advanced generation", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
		updatedAt := time.Date(2026, time.March, 11, 17, 0, 0, 123456000, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &stored)
		const startingGeneration int64 = 7
		if _, err := db.db.Exec(`
				UPDATE channels
				SET config_generation = $3
				WHERE guild_id = $1 AND channel_id = $2
			`, "guild-1", "channel-1", startingGeneration); err != nil {
			t.Fatalf("failed to seed inactive config_generation: %v", err)
		}

		snapshot := mustReadCleanupPolicy(t, db, guildID, channelID)
		advanced, err := db.AdvanceInactiveActivity(t.Context(), *snapshot, updatedAt, false)
		if err != nil || advanced == nil {
			t.Fatalf("expected conditional inactive update to succeed, got %+v, %v", advanced, err)
		}
		if advanced.Option != "inactive" || advanced.Interval != 600 || advanced.ConfigGeneration != startingGeneration+1 {
			t.Fatalf("expected inactive row at generation %d with interval 600, got %+v", startingGeneration+1, advanced)
		}

		assertChannelRow(t, db.db, &channelRow{
			Enabled:          true,
			Option:           "inactive",
			Interval:         600,
			LastActivity:     &updatedAt,
			ConfigGeneration: int64Ptr(startingGeneration + 1),
		})
	})

	t.Run("skips equal timestamp", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 17, 0, 0, 123456000, time.UTC)
		insertChannel(t, db.db, "inactive", 600, &stored)

		snapshot := mustReadCleanupPolicy(t, db, guildID, channelID)
		if advanced, err := db.AdvanceInactiveActivity(t.Context(), *snapshot, stored, false); err != nil || advanced != nil {
			t.Fatalf("expected equal timestamp not to update, got %+v, %v", advanced, err)
		}
		if persisted := mustReadCleanupPolicy(t, db, guildID, channelID); !reflect.DeepEqual(persisted, snapshot) {
			t.Fatalf("equal timestamp changed row: got %+v, want %+v", persisted, snapshot)
		}

		assertLastActivity(t, db.db, &stored)
	})

	t.Run("skips older timestamp", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 17, 0, 0, 123456000, time.UTC)
		older := stored.Add(-time.Minute)
		insertChannel(t, db.db, "inactive", 600, &stored)

		snapshot := mustReadCleanupPolicy(t, db, guildID, channelID)
		if advanced, err := db.AdvanceInactiveActivity(t.Context(), *snapshot, older, false); err != nil || advanced != nil {
			t.Fatalf("expected older timestamp not to update, got %+v, %v", advanced, err)
		}
		if persisted := mustReadCleanupPolicy(t, db, guildID, channelID); !reflect.DeepEqual(persisted, snapshot) {
			t.Fatalf("older timestamp changed row: got %+v, want %+v", persisted, snapshot)
		}

		assertLastActivity(t, db.db, &stored)
	})

	t.Run("skips same effective timestamp after normalization", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 17, 0, 0, 123456000, time.UTC)
		incoming := time.Date(2026, time.March, 12, 2, 0, 0, 123456789, time.FixedZone("KST", 9*60*60))
		insertChannel(t, db.db, "inactive", 600, &stored)

		snapshot := mustReadCleanupPolicy(t, db, guildID, channelID)
		if advanced, err := db.AdvanceInactiveActivity(t.Context(), *snapshot, incoming, false); err != nil || advanced != nil {
			t.Fatalf("expected normalized equal timestamp not to update, got %+v, %v", advanced, err)
		}
		if persisted := mustReadCleanupPolicy(t, db, guildID, channelID); !reflect.DeepEqual(persisted, snapshot) {
			t.Fatalf("normalized equal timestamp changed row: got %+v, want %+v", persisted, snapshot)
		}

		assertLastActivity(t, db.db, &stored)
	})

	t.Run("skips timer row", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		now := time.Date(2026, time.March, 11, 18, 0, 0, 0, time.UTC)

		snapshot := mustReadCleanupPolicy(t, db, guildID, channelID)
		if advanced, err := db.AdvanceInactiveActivity(t.Context(), *snapshot, now, false); err != nil || advanced != nil {
			t.Fatalf("expected timer row not to be updated, got %+v, %v", advanced, err)
		}
		if persisted := mustReadCleanupPolicy(t, db, guildID, channelID); !reflect.DeepEqual(persisted, snapshot) {
			t.Fatalf("advance changed timer row: got %+v, want %+v", persisted, snapshot)
		}

		assertLastActivity(t, db.db, nil)
	})

	t.Run("supports legacy periodic rows", func(t *testing.T) {
		db := newTestDatabase(t)
		stored := time.Date(2026, time.March, 11, 16, 0, 0, 0, time.UTC)
		now := time.Date(2026, time.March, 11, 18, 0, 0, 0, time.UTC)
		insertChannel(t, db.db, "periodic", 600, &stored)

		snapshot := mustReadCleanupPolicy(t, db, guildID, channelID)
		advanced, err := db.AdvanceInactiveActivity(t.Context(), *snapshot, now, false)
		if err != nil || advanced == nil {
			t.Fatalf("expected legacy periodic row to be updated, got %+v, %v", advanced, err)
		}
		// The returned channel retains the persisted option, not a canonical rearm decision.
		if advanced.Option != "periodic" || advanced.Interval != 600 || advanced.ConfigGeneration != 2 {
			t.Fatalf("expected periodic row at generation 2 with interval 600, got %+v", advanced)
		}

		assertLastActivity(t, db.db, &now)
	})

	t.Run("skips disabled row", func(t *testing.T) {
		db := newTestDatabase(t)
		insertPostgresChannel(t, db.db, false, "inactive", 600, nil)
		now := time.Date(2026, time.March, 11, 18, 0, 0, 0, time.UTC)

		snapshot := mustReadCleanupPolicy(t, db, guildID, channelID)
		if advanced, err := db.AdvanceInactiveActivity(t.Context(), *snapshot, now, false); err != nil || advanced != nil {
			t.Fatalf("expected disabled row not to be updated, got %+v, %v", advanced, err)
		}
		if persisted := mustReadCleanupPolicy(t, db, guildID, channelID); !reflect.DeepEqual(persisted, snapshot) {
			t.Fatalf("advance changed disabled row: got %+v, want %+v", persisted, snapshot)
		}

		assertLastActivity(t, db.db, nil)
	})

	t.Run("skips missing row", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Date(2026, time.March, 11, 18, 0, 0, 0, time.UTC)
		insertChannel(t, db.db, "inactive", 600, nil)
		snapshot := mustReadCleanupPolicy(t, db, guildID, channelID)
		if _, err := db.db.ExecContext(t.Context(), `DELETE FROM channels WHERE guild_id = $1 AND channel_id = $2`, guildID, channelID); err != nil {
			t.Fatalf("failed to remove observed inactive policy: %v", err)
		}

		if advanced, err := db.AdvanceInactiveActivity(t.Context(), *snapshot, now, false); err != nil || advanced != nil {
			t.Fatalf("expected missing row not to be updated, got %+v, %v", advanced, err)
		}
		assertChannelRow(t, db.db, nil)
	})
}

func TestRemoveInactivePolicyRequiresMatchingGeneration(t *testing.T) {
	db := newTestDatabase(t)
	armedAt := time.Date(2026, time.March, 11, 16, 10, 0, 123456000, time.UTC)
	insertChannel(t, db.db, "inactive", 600, &armedAt)
	const guildID, channelID = "guild-1", "channel-1"
	if _, err := db.db.ExecContext(t.Context(), `
		UPDATE channels SET config_generation = 7 WHERE guild_id = $1 AND channel_id = $2
	`, guildID, channelID); err != nil {
		t.Fatalf("failed to seed inactive config generation: %v", err)
	}

	stored := mustReadCleanupPolicy(t, db, guildID, channelID)
	stale := *stored
	stale.ConfigGeneration--
	if removed, err := db.RemoveInactivePolicyIfCurrent(t.Context(), stale); err != nil || removed {
		t.Fatalf("stale inactive teardown: removed=%t, err=%v", removed, err)
	}
	if got := mustReadCleanupPolicy(t, db, guildID, channelID); !reflect.DeepEqual(got, stored) {
		t.Fatalf("guarded miss changed inactive policy: got %+v, want %+v", got, stored)
	}
	if removed, err := db.RemoveInactivePolicyIfCurrent(t.Context(), *stored); err != nil || !removed {
		t.Fatalf("exact inactive teardown: removed=%t, err=%v", removed, err)
	}
	assertChannelRow(t, db.db, nil)
}

func TestRemoveInactivePolicySkipsDisabledRow(t *testing.T) {
	db := newTestDatabase(t)
	insertPostgresChannel(t, db.db, false, "inactive", 600, nil)
	stored := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
	expected := *stored
	expected.Enabled = true
	if removed, err := db.RemoveInactivePolicyIfCurrent(t.Context(), expected); err != nil || removed {
		t.Fatalf("inactive teardown on a disabled row: removed=%t, err=%v", removed, err)
	}
	if got := mustReadCleanupPolicy(t, db, stored.GuildID, stored.ChannelID); !reflect.DeepEqual(got, stored) {
		t.Fatalf("guarded miss changed disabled policy: got %+v, want %+v", got, stored)
	}
}

func TestRemoveChannelConfigIfVersionMatches(t *testing.T) {
	const guildID, channelID = "guild-1", "channel-1"
	t.Run("enabled invalid policy requires an exact version", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "mystery", 900, nil)
		stored := mustReadCleanupPolicy(t, db, guildID, channelID)
		if stored.ConfigGeneration != 1 || stored.PolicyRevision <= 0 {
			t.Fatalf("invalid policy must start at generation 1 with a durable revision: %+v", stored)
		}
		for _, tc := range []struct {
			name                 string
			generation, revision int64
		}{
			{"different generation", stored.ConfigGeneration + 1, stored.PolicyRevision},
			{"zero generation is not defaulted", 0, stored.PolicyRevision},
			{"different revision", stored.ConfigGeneration, stored.PolicyRevision + 1},
			{"missing revision is not a wildcard", stored.ConfigGeneration, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if removed, err := db.RemoveChannelConfigIfVersionMatches(guildID, channelID, tc.generation, tc.revision); err != nil || removed {
					t.Fatalf("remove channel config = %t, %v; want false, nil", removed, err)
				}
				if got := mustReadCleanupPolicy(t, db, guildID, channelID); !reflect.DeepEqual(got, stored) {
					t.Fatalf("version miss changed policy: got %+v, want %+v", got, stored)
				}
			})
		}

		const messageID = "invalid-policy-expiry"
		seedDueMessageExpiry(t, db.db, messageID)
		expiry := queryMessageExpiryByMessageID(t, db.db, messageID)
		if removed, err := db.RemoveChannelConfigIfVersionMatches(guildID, channelID, stored.ConfigGeneration, stored.PolicyRevision); err != nil || !removed {
			t.Fatalf("remove exact invalid policy = %t, %v; want true, nil", removed, err)
		}
		assertChannelRow(t, db.db, nil)
		if got := queryMessageExpiryByMessageID(t, db.db, messageID); got == nil || !reflect.DeepEqual(got, expiry) {
			t.Fatalf("exact remove changed queued expiry: got %+v, want %+v", got, expiry)
		}
		if removed, err := db.RemoveChannelConfigIfVersionMatches(guildID, channelID, stored.ConfigGeneration, stored.PolicyRevision); err != nil || removed {
			t.Fatalf("remove absent config = %t, %v; want false, nil", removed, err)
		}
	})

	t.Run("skips disabled row even with an exact version", func(t *testing.T) {
		db := newTestDatabase(t)
		insertPostgresChannel(t, db.db, false, "mystery", 900, nil)
		stored := mustReadCleanupPolicy(t, db, guildID, channelID)

		if removed, err := db.RemoveChannelConfigIfVersionMatches(guildID, channelID, stored.ConfigGeneration, stored.PolicyRevision); err != nil || removed {
			t.Fatalf("remove disabled config = %t, %v; want false, nil", removed, err)
		}
		if got := mustReadCleanupPolicy(t, db, guildID, channelID); !reflect.DeepEqual(got, stored) {
			t.Fatalf("remove changed disabled policy: got %+v, want %+v", got, stored)
		}
	})
}

func TestPostgresInvalidCleanupStopFencesPreviousGuildLifetime(t *testing.T) {
	t.Parallel()
	db := newTestDatabase(t)
	ctx := t.Context()
	const guildID, channelID = "guild-1", "channel-1"

	// Capture the durable version an invalid stop would have observed before the guild left.
	insertChannel(t, db.db, "mystery", 900, nil)
	oldPolicy := mustReadCleanupPolicy(t, db, guildID, channelID)
	current := func() bool { return true }
	retired, deleted, err := db.RetireCleanupTopology(ctx, guildID, "", CleanupTopologyVersion{}, current)
	if err != nil || !retired || len(deleted) != 1 || deleted[0].PolicyRevision != oldPolicy.PolicyRevision {
		t.Fatalf("retire guild = %t, %+v, %v; want deleted policy revision %d", retired, deleted, err, oldPolicy.PolicyRevision)
	}
	assertChannelRow(t, db.db, nil)
	if activated, err := db.ActivateCleanupTopologyGuild(ctx, guildID, current); err != nil || !activated {
		t.Fatalf("activate guild = %t, %v; want true, nil", activated, err)
	}

	freshTopology := CleanupTopologyVersion{Guild: 2}
	config := &models.ChannelConfig{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: "timer", Interval: 600}
	if err := db.ReplaceTimerConfigAndRequeueMessageExpiries(ctx, config, freshTopology); err != nil {
		t.Fatalf("configure timer after rejoin: %v", err)
	}
	successor := mustReadCleanupPolicy(t, db, guildID, channelID)
	if oldPolicy.ConfigGeneration != 1 || oldPolicy.PolicyRevision <= 0 ||
		successor.ConfigGeneration != oldPolicy.ConfigGeneration || successor.PolicyRevision <= oldPolicy.PolicyRevision {
		t.Fatalf("rejoin must reuse initial generation and advance the revision: old=%+v successor=%+v", oldPolicy, successor)
	}

	const messageID = "successor-expiry"
	seedDueMessageExpiry(t, db.db, messageID)
	expiry := queryMessageExpiryByMessageID(t, db.db, messageID)
	if expiry == nil || expiry.ConfigGeneration != successor.ConfigGeneration {
		t.Fatalf("queued expiry does not belong to successor: %+v", expiry)
	}
	music, err := db.UpsertMusicChannelID(guildID, channelID)
	if err != nil {
		t.Fatalf("configure music channel after rejoin: %v", err)
	}
	if armed, err := db.ArmMusicNoticeIntent(ctx, guildID, channelID, "bot", "successor-notice", music.ConfigGeneration, freshTopology); err != nil || !armed {
		t.Fatalf("arm successor notice = %t, %v; want true, nil", armed, err)
	}

	if removed, err := db.RemoveChannelConfigIfVersionMatches(guildID, channelID, oldPolicy.ConfigGeneration, oldPolicy.PolicyRevision); err != nil || removed {
		t.Fatalf("stale invalid stop = %t, %v; want false, nil", removed, err)
	}
	if got := mustReadCleanupPolicy(t, db, guildID, channelID); !reflect.DeepEqual(got, successor) {
		t.Fatalf("stale invalid stop changed successor policy: got %+v, want %+v", got, successor)
	}
	if got := queryMessageExpiryByMessageID(t, db.db, messageID); !reflect.DeepEqual(got, expiry) {
		t.Fatalf("stale invalid stop changed successor expiry: got %+v, want %+v", got, expiry)
	}
	assertCleanupTopologyRows(t, db, guildID, channelID, [3]int{1, 1, 1})
}

func TestUpsertMusicChannelIDCreatesGuildScopedRow(t *testing.T) {
	db := newTestDatabase(t)

	stored, err := db.UpsertMusicChannelID("guild-1", " music-channel-1 ")
	if err != nil {
		t.Fatalf("UpsertMusicChannelID returned error: %v", err)
	}
	if stored.GuildID != "guild-1" || stored.ChannelID == nil || *stored.ChannelID != "music-channel-1" {
		t.Fatalf("unexpected stored music channel: %+v", stored)
	}
	if stored.ConfigGeneration != 1 || !stored.Enabled {
		t.Fatalf("unexpected stored music channel metadata: %+v", stored)
	}

	loaded, err := db.GetMusicChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetMusicChannelConfig returned error: %v", err)
	}
	if loaded == nil || loaded.ChannelID == nil || *loaded.ChannelID != "music-channel-1" {
		t.Fatalf("unexpected loaded music channel: %+v", loaded)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	loaded, err = db.GetMusicChannelConfigContext(ctx, "guild-1")
	if loaded != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup returned config=%+v, error=%v; want nil and context.Canceled", loaded, err)
	}
}

func TestUpsertMusicChannelIDIncrementsGenerationOnlyWhenChanged(t *testing.T) {
	db := newTestDatabase(t)

	first, err := db.UpsertMusicChannelID("guild-1", "music-channel-1")
	if err != nil {
		t.Fatalf("first UpsertMusicChannelID returned error: %v", err)
	}
	same, err := db.UpsertMusicChannelID("guild-1", "music-channel-1")
	if err != nil {
		t.Fatalf("same UpsertMusicChannelID returned error: %v", err)
	}
	changed, err := db.UpsertMusicChannelID("guild-1", "music-channel-2")
	if err != nil {
		t.Fatalf("changed UpsertMusicChannelID returned error: %v", err)
	}

	if same.ConfigGeneration != first.ConfigGeneration {
		t.Fatalf("same channel generation = %d, want %d", same.ConfigGeneration, first.ConfigGeneration)
	}
	if changed.ConfigGeneration != first.ConfigGeneration+1 {
		t.Fatalf("changed channel generation = %d, want %d", changed.ConfigGeneration, first.ConfigGeneration+1)
	}
}

func TestMusicPanelMessageIDCASAndChannelChange(t *testing.T) {
	db := newTestDatabase(t)

	stored, err := db.UpsertMusicChannelID("guild-1", "music-channel-1")
	if err != nil {
		t.Fatalf("UpsertMusicChannelID returned error: %v", err)
	}
	panelMessageID := "panel-message-1"
	swapped, err := db.CompareAndSwapMusicPanelMessageID("guild-1", "music-channel-1", stored.ConfigGeneration, nil, &panelMessageID, nil)
	if err != nil {
		t.Fatalf("CompareAndSwapMusicPanelMessageID returned error: %v", err)
	}
	if !swapped {
		t.Fatal("expected initial panel message CAS to succeed")
	}

	loaded, err := db.GetMusicChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetMusicChannelConfig returned error: %v", err)
	}
	if loaded.PanelMessageID == nil || *loaded.PanelMessageID != panelMessageID {
		t.Fatalf("loaded panel message ID = %v, want %q", loaded.PanelMessageID, panelMessageID)
	}

	same, err := db.UpsertMusicChannelID("guild-1", "music-channel-1")
	if err != nil {
		t.Fatalf("same-channel UpsertMusicChannelID returned error: %v", err)
	}
	if same.ConfigGeneration != stored.ConfigGeneration {
		t.Fatalf("same-channel generation = %d, want %d", same.ConfigGeneration, stored.ConfigGeneration)
	}
	if same.PanelMessageID == nil || *same.PanelMessageID != panelMessageID {
		t.Fatalf("same-channel panel message ID = %v, want %q", same.PanelMessageID, panelMessageID)
	}

	newPanelMessageID := "panel-message-2"
	staleExpected := "different-panel"
	swapped, err = db.CompareAndSwapMusicPanelMessageID("guild-1", "music-channel-1", stored.ConfigGeneration, &staleExpected, &newPanelMessageID, nil)
	if err != nil {
		t.Fatalf("stale CompareAndSwapMusicPanelMessageID returned error: %v", err)
	}
	if swapped {
		t.Fatal("expected stale panel message CAS to fail")
	}
	loaded, err = db.GetMusicChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("GetMusicChannelConfig after stale CAS returned error: %v", err)
	}
	if loaded.PanelMessageID == nil || *loaded.PanelMessageID != panelMessageID {
		t.Fatalf("stale CAS changed panel message ID to %v", loaded.PanelMessageID)
	}

	changed, err := db.UpsertMusicChannelID("guild-1", "music-channel-2")
	if err != nil {
		t.Fatalf("changed-channel UpsertMusicChannelID returned error: %v", err)
	}
	if changed.PanelMessageID != nil {
		t.Fatalf("changed channel preserved stale panel message ID: %v", *changed.PanelMessageID)
	}
	if changed.ConfigGeneration != stored.ConfigGeneration+1 {
		t.Fatalf("changed-channel generation = %d, want %d", changed.ConfigGeneration, stored.ConfigGeneration+1)
	}
}

func TestListAllMusicChannelConfigsReturnsEnabledConfiguredRows(t *testing.T) {
	db := newTestDatabase(t)

	if _, err := db.UpsertMusicChannelID("guild-enabled", "music-channel-1"); err != nil {
		t.Fatalf("failed to insert enabled music channel: %v", err)
	}
	if _, err := db.UpsertMusicChannelID("guild-disabled", "music-channel-2"); err != nil {
		t.Fatalf("failed to insert disabled candidate music channel: %v", err)
	}
	if _, err := db.DB().Exec(`UPDATE music_channels SET enabled = FALSE WHERE guild_id = $1`, "guild-disabled"); err != nil {
		t.Fatalf("failed to disable music channel: %v", err)
	}
	if _, err := db.DB().Exec(`INSERT INTO music_channels (guild_id, channel_id, enabled) VALUES ($1, NULL, TRUE)`, "guild-empty"); err != nil {
		t.Fatalf("failed to insert empty music channel config: %v", err)
	}

	configs, err := db.ListAllMusicChannelConfigs()
	if err != nil {
		t.Fatalf("ListAllMusicChannelConfigs returned error: %v", err)
	}
	if len(configs) != 1 {
		t.Fatalf("expected one enabled configured music channel, got %d: %+v", len(configs), configs)
	}
	if configs[0].GuildID != "guild-enabled" || configs[0].ChannelID == nil || *configs[0].ChannelID != "music-channel-1" {
		t.Fatalf("unexpected listed music channel: %+v", configs[0])
	}
}

type channelRow struct {
	Enabled          bool
	Option           string
	Interval         int
	LastActivity     *time.Time
	ConfigGeneration *int64
}

func insertChannel(t *testing.T, db *sql.DB, option string, interval int, lastActivity *time.Time) {
	t.Helper()

	insertPostgresChannel(t, db, true, option, interval, lastActivity)
}

func assertChannelRow(t *testing.T, db *sql.DB, expected *channelRow) {
	t.Helper()

	var (
		enabled          bool
		option           string
		interval         int
		configGeneration int64
		lastActivity     sql.NullTime
	)

	err := db.QueryRow(`
		SELECT enabled, option, interval, config_generation, last_activity
		FROM channels
		WHERE guild_id = $1 AND channel_id = $2
	`, "guild-1", "channel-1").Scan(&enabled, &option, &interval, &configGeneration, &lastActivity)
	if expected == nil {
		if err == sql.ErrNoRows {
			return
		}
		if err != nil {
			t.Fatalf("failed to query channel row: %v", err)
		}
		t.Fatal("expected channel row to be removed")
	}
	if err != nil {
		t.Fatalf("failed to query channel row: %v", err)
	}

	if enabled != expected.Enabled {
		t.Fatalf("expected enabled=%t, got %t", expected.Enabled, enabled)
	}
	if option != expected.Option {
		t.Fatalf("expected option=%q, got %q", expected.Option, option)
	}
	if interval != expected.Interval {
		t.Fatalf("expected interval=%d, got %d", expected.Interval, interval)
	}
	if expected.ConfigGeneration != nil && configGeneration != *expected.ConfigGeneration {
		t.Fatalf("expected config_generation=%d, got %d", *expected.ConfigGeneration, configGeneration)
	}

	if expected.LastActivity == nil {
		if lastActivity.Valid {
			t.Fatalf("expected nil last_activity, got %v", lastActivity.Time.UTC())
		}
		return
	}
	if !lastActivity.Valid {
		t.Fatal("expected non-nil last_activity, got nil")
	}
	if !lastActivity.Time.UTC().Equal(expected.LastActivity.UTC()) {
		t.Fatalf("expected last_activity %v, got %v", expected.LastActivity.UTC(), lastActivity.Time.UTC())
	}
}

func assertLastActivity(t *testing.T, db *sql.DB, expected *time.Time) {
	t.Helper()

	var lastActivity sql.NullTime
	if err := db.QueryRow(`SELECT last_activity FROM channels WHERE guild_id = $1 AND channel_id = $2`, "guild-1", "channel-1").Scan(&lastActivity); err != nil {
		t.Fatalf("failed to query last_activity: %v", err)
	}

	if expected == nil {
		if lastActivity.Valid {
			t.Fatalf("expected nil last_activity, got %v", lastActivity.Time)
		}
		return
	}

	if !lastActivity.Valid {
		t.Fatal("expected non-nil last_activity, got nil")
	}
	if !lastActivity.Time.UTC().Equal(expected.UTC()) {
		t.Fatalf("expected last_activity %v, got %v", expected.UTC(), lastActivity.Time.UTC())
	}
}
