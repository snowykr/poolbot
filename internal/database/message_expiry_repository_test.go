package database

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestUpsertMessageExpiry(t *testing.T) {
	t.Run("initial insert persists expected row values", func(t *testing.T) {
		db := newTestDatabase(t)
		createdAt := time.Date(2026, time.March, 14, 12, 0, 0, 123456000, time.UTC)
		expiresAt := createdAt.Add(5 * time.Minute)
		availableAt := expiresAt
		expiry := &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "upsert-insert",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      availableAt,
			ConfigGeneration: 7,
		}

		if err := db.UpsertMessageExpiry(expiry); err != nil {
			t.Fatalf("UpsertMessageExpiry returned error: %v", err)
		}

		if expiry.ID == 0 {
			t.Fatalf("expected inserted row id to be populated, got %+v", expiry)
		}
		if expiry.State != models.MessageExpiryStatePending {
			t.Fatalf("expected inserted row state pending, got %+v", expiry)
		}
		if expiry.Attempts != 0 {
			t.Fatalf("expected inserted row attempts=0, got %+v", expiry)
		}
		if expiry.LeaseToken != nil || expiry.LeaseUntil != nil || expiry.WorkerID != nil || expiry.LastError != nil {
			t.Fatalf("expected inserted row to have cleared lease/error fields, got %+v", expiry)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "upsert-insert")
		if stored == nil {
			t.Fatal("expected inserted row to be persisted")
		}
		if stored.GuildID != expiry.GuildID || stored.ChannelID != expiry.ChannelID || stored.MessageID != expiry.MessageID {
			t.Fatalf("expected persisted row identity to match insert, got %+v", stored)
		}
		if stored.Source != expiry.Source || !stored.CreatedAt.Equal(createdAt) || !stored.ExpiresAt.Equal(expiresAt) || !stored.AvailableAt.Equal(availableAt) {
			t.Fatalf("expected persisted timing fields to match insert, got %+v", stored)
		}
		if stored.ConfigGeneration != 7 {
			t.Fatalf("expected persisted config_generation=7, got %+v", stored)
		}
		if stored.State != models.MessageExpiryStatePending || stored.Attempts != 0 {
			t.Fatalf("expected persisted row to be pending with attempts=0, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil || stored.LastError != nil {
			t.Fatalf("expected persisted row to have no stale lease/error fields, got %+v", stored)
		}
	})

	t.Run("conflict on message id resets stale state back to pending", func(t *testing.T) {
		db := newTestDatabase(t)
		createdAt := time.Date(2026, time.March, 14, 13, 0, 0, 0, time.UTC)
		originalExpiresAt := createdAt.Add(10 * time.Minute)
		originalAvailableAt := originalExpiresAt
		leaseToken := "stale-lease-token"
		workerID := "worker-stale"
		leaseUntil := time.Date(2026, time.March, 14, 13, 0, 20, 0, time.UTC)
		lastError := "transient delete failure"
		originalID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "upsert-conflict",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        originalExpiresAt,
			AvailableAt:      originalAvailableAt,
			ConfigGeneration: 3,
			Attempts:         4,
			State:            models.MessageExpiryStateLeased,
			LeaseToken:       &leaseToken,
			LeaseUntil:       &leaseUntil,
			WorkerID:         &workerID,
			LastError:        &lastError,
		})

		updatedCreatedAt := createdAt.Add(30 * time.Second)
		updatedExpiresAt := updatedCreatedAt.Add(5 * time.Minute)
		updatedAvailableAt := updatedCreatedAt.Add(2 * time.Minute)
		expiry := &models.MessageExpiry{
			GuildID:          "guild-2",
			ChannelID:        "channel-2",
			MessageID:        "upsert-conflict",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        updatedCreatedAt,
			ExpiresAt:        updatedExpiresAt,
			AvailableAt:      updatedAvailableAt,
			ConfigGeneration: 11,
		}

		if err := db.UpsertMessageExpiry(expiry); err != nil {
			t.Fatalf("UpsertMessageExpiry returned error: %v", err)
		}

		if expiry.ID != originalID {
			t.Fatalf("expected conflict upsert to keep row id %d, got %+v", originalID, expiry)
		}
		if expiry.State != models.MessageExpiryStatePending || expiry.Attempts != 0 {
			t.Fatalf("expected conflict upsert to reset to pending attempts=0, got %+v", expiry)
		}
		if expiry.LeaseToken != nil || expiry.LeaseUntil != nil || expiry.WorkerID != nil || expiry.LastError != nil {
			t.Fatalf("expected conflict upsert to clear stale lease/error fields, got %+v", expiry)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "upsert-conflict")
		if stored == nil {
			t.Fatal("expected conflict row to remain persisted")
		}
		if stored.ID != originalID {
			t.Fatalf("expected conflict row id to remain %d, got %+v", originalID, stored)
		}
		if stored.GuildID != "guild-2" || stored.ChannelID != "channel-2" || stored.Source != models.MessageExpirySourceBotFollowup {
			t.Fatalf("expected conflict upsert to replace identifying fields, got %+v", stored)
		}
		if !stored.CreatedAt.Equal(updatedCreatedAt) || !stored.ExpiresAt.Equal(updatedExpiresAt) || !stored.AvailableAt.Equal(updatedAvailableAt) {
			t.Fatalf("expected conflict upsert to replace timing fields, got %+v", stored)
		}
		if stored.ConfigGeneration != 11 {
			t.Fatalf("expected conflict upsert to replace config_generation=11, got %+v", stored)
		}
		if stored.State != models.MessageExpiryStatePending || stored.Attempts != 0 {
			t.Fatalf("expected conflict upsert to reset state and attempts, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil || stored.LastError != nil {
			t.Fatalf("expected conflict upsert to clear stale lease and error fields, got %+v", stored)
		}
	})
}

func TestInsertMissingMessageExpiry(t *testing.T) {
	t.Run("inserts pending row when message id is missing", func(t *testing.T) {
		db := newTestDatabase(t)
		createdAt := time.Date(2026, time.March, 14, 14, 0, 0, 123456000, time.UTC)
		expiresAt := createdAt.Add(5 * time.Minute)
		expiry := &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "insert-missing-new",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      expiresAt,
			ConfigGeneration: 5,
		}

		inserted, err := db.InsertMissingMessageExpiry(expiry)
		if err != nil {
			t.Fatalf("InsertMissingMessageExpiry returned error: %v", err)
		}
		if !inserted {
			t.Fatal("expected missing message expiry row to be inserted")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "insert-missing-new")
		if stored == nil {
			t.Fatal("expected inserted row to be persisted")
		}
		if stored.State != models.MessageExpiryStatePending || stored.Attempts != 0 {
			t.Fatalf("expected inserted row to start pending with attempts=0, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil || stored.LastError != nil {
			t.Fatalf("expected inserted row to have empty lease/error fields, got %+v", stored)
		}
	})

	for _, tc := range []struct {
		name       string
		state      string
		attempts   int
		leaseToken *string
		leaseUntil *time.Time
		workerID   *string
		lastError  *string
	}{
		{name: "pending row remains unchanged", state: models.MessageExpiryStatePending, attempts: 2, lastError: stringPtr("pending retry")},
		{name: "leased row remains unchanged", state: models.MessageExpiryStateLeased, attempts: 3, leaseToken: stringPtr("lease-token"), leaseUntil: timePtr(time.Date(2026, time.March, 14, 15, 0, 30, 0, time.UTC)), workerID: stringPtr("worker-a"), lastError: stringPtr("transient failure")},
		{name: "failed row remains unchanged", state: models.MessageExpiryStateFailed, attempts: 4, lastError: stringPtr("missing access")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDatabase(t)
			createdAt := time.Date(2026, time.March, 14, 15, 0, 0, 0, time.UTC)
			expiresAt := createdAt.Add(10 * time.Minute)
			availableAt := createdAt.Add(2 * time.Minute)
			insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
				GuildID:          "guild-original",
				ChannelID:        "channel-original",
				MessageID:        "insert-missing-existing",
				Source:           models.MessageExpirySourceBotFollowup,
				CreatedAt:        createdAt,
				ExpiresAt:        expiresAt,
				AvailableAt:      availableAt,
				ConfigGeneration: 9,
				Attempts:         tc.attempts,
				State:            tc.state,
				LeaseToken:       tc.leaseToken,
				LeaseUntil:       tc.leaseUntil,
				WorkerID:         tc.workerID,
				LastError:        tc.lastError,
			})

			inserted, err := db.InsertMissingMessageExpiry(&models.MessageExpiry{
				GuildID:          "guild-new",
				ChannelID:        "channel-new",
				MessageID:        "insert-missing-existing",
				Source:           models.MessageExpirySourceUserMessage,
				CreatedAt:        createdAt.Add(time.Minute),
				ExpiresAt:        createdAt.Add(20 * time.Minute),
				AvailableAt:      createdAt.Add(20 * time.Minute),
				ConfigGeneration: 12,
			})
			if err != nil {
				t.Fatalf("InsertMissingMessageExpiry returned error: %v", err)
			}
			if inserted {
				t.Fatal("expected existing row not to be replaced by insert-missing helper")
			}

			stored := queryMessageExpiryByMessageID(t, db.db, "insert-missing-existing")
			if stored == nil {
				t.Fatal("expected existing row to remain persisted")
			}
			if stored.GuildID != "guild-original" || stored.ChannelID != "channel-original" || stored.Source != models.MessageExpirySourceBotFollowup {
				t.Fatalf("expected existing identity/source fields to remain unchanged, got %+v", stored)
			}
			if !stored.CreatedAt.Equal(createdAt) || !stored.ExpiresAt.Equal(expiresAt) || !stored.AvailableAt.Equal(availableAt) {
				t.Fatalf("expected existing timing fields to remain unchanged, got %+v", stored)
			}
			if stored.ConfigGeneration != 9 || stored.Attempts != tc.attempts || stored.State != tc.state {
				t.Fatalf("expected existing state metadata to remain unchanged, got %+v", stored)
			}
			if !stringPtrsEqual(stored.LeaseToken, tc.leaseToken) || !timePtrsEqual(stored.LeaseUntil, tc.leaseUntil) || !stringPtrsEqual(stored.WorkerID, tc.workerID) || !stringPtrsEqual(stored.LastError, tc.lastError) {
				t.Fatalf("expected existing lease/error fields to remain unchanged, got %+v", stored)
			}
		})
	}
}

func TestEnsureMessageExpiryIfTimerConfigMatches(t *testing.T) {
	t.Run("ensures a new row when timer config snapshot still matches", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		const generation int64 = 7
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", generation); err != nil {
			t.Fatalf("failed to seed timer config_generation: %v", err)
		}

		createdAt := time.Date(2026, time.March, 14, 16, 0, 0, 0, time.UTC)
		expiresAt := createdAt.Add(10 * time.Minute)
		ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-match",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      expiresAt,
			ConfigGeneration: generation,
		}, 600, generation)
		if err != nil {
			t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
		}
		if !ensured {
			t.Fatal("expected guarded ensure to succeed for matching timer config snapshot")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-match")
		if stored == nil {
			t.Fatal("expected guarded ensure row to persist")
		}
	})

	t.Run("rejects mismatched payload generation", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		const generation int64 = 7
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", generation); err != nil {
			t.Fatalf("failed to seed timer config_generation: %v", err)
		}

		createdAt := time.Date(2026, time.March, 14, 16, 30, 0, 0, time.UTC)
		expiresAt := createdAt.Add(10 * time.Minute)
		ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-normalized-generation",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      expiresAt,
			ConfigGeneration: generation + 10,
		}, 600, generation)
		if err == nil {
			t.Fatal("expected guarded ensure to reject mismatched payload generation")
		}
		if ensured {
			t.Fatal("expected guarded ensure to fail for mismatched payload generation")
		}
		if !strings.Contains(err.Error(), "does not match expected timer config generation") {
			t.Fatalf("expected explicit generation mismatch error, got %v", err)
		}

		if row := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-normalized-generation"); row != nil {
			t.Fatalf("expected mismatched guarded ensure not to persist a row, got %+v", row)
		}
	})

	t.Run("accepts normalized default generation when payload and expectation agree", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)

		createdAt := time.Date(2026, time.March, 14, 16, 35, 0, 0, time.UTC)
		expiresAt := createdAt.Add(10 * time.Minute)
		ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-default-generation",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      expiresAt,
			ConfigGeneration: 0,
		}, 600, 1)
		if err != nil {
			t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
		}
		if !ensured {
			t.Fatal("expected guarded ensure to accept normalized default generation")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-default-generation")
		if stored == nil {
			t.Fatal("expected normalized guarded ensure row to persist")
		}
		if stored.ConfigGeneration != 1 {
			t.Fatalf("expected stored config generation 1 after normalization, got %+v", stored)
		}
	})

	t.Run("revives failed row when timer config snapshot still matches", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		const generation int64 = 7
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", generation); err != nil {
			t.Fatalf("failed to seed timer config_generation: %v", err)
		}

		originalCreatedAt := time.Date(2026, time.March, 14, 16, 45, 0, 0, time.UTC)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-revive-failed",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        originalCreatedAt,
			ExpiresAt:        originalCreatedAt.Add(10 * time.Minute),
			AvailableAt:      originalCreatedAt.Add(20 * time.Minute),
			ConfigGeneration: generation,
			Attempts:         4,
			State:            models.MessageExpiryStateFailed,
			LastError:        stringPtr("missing access"),
		})

		revivedCreatedAt := time.Date(2026, time.March, 14, 17, 0, 0, 0, time.UTC)
		revivedExpiresAt := revivedCreatedAt.Add(10 * time.Minute)
		ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-revive-failed",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        revivedCreatedAt,
			ExpiresAt:        revivedExpiresAt,
			AvailableAt:      revivedExpiresAt,
			ConfigGeneration: generation,
		}, 600, generation)
		if err != nil {
			t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
		}
		if !ensured {
			t.Fatal("expected guarded ensure to revive failed row for matching timer config snapshot")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-revive-failed")
		if stored == nil {
			t.Fatal("expected revived guarded ensure row to persist")
		}
		if stored.State != models.MessageExpiryStatePending || stored.Attempts != 0 {
			t.Fatalf("expected revived row to reset to pending with attempts=0, got %+v", stored)
		}
		if stored.LastError != nil || stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil {
			t.Fatalf("expected revived row to clear failure and lease fields, got %+v", stored)
		}
		if stored.Source != models.MessageExpirySourceBotFollowup {
			t.Fatalf("expected revived row source to update, got %+v", stored)
		}
		if !stored.CreatedAt.Equal(revivedCreatedAt) || !stored.ExpiresAt.Equal(revivedExpiresAt) || !stored.AvailableAt.Equal(revivedExpiresAt) {
			t.Fatalf("expected revived row timing fields to update, got %+v", stored)
		}
	})

	t.Run("rewrites stale pending row when current timer snapshot matches", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 300, nil)
		const currentGeneration int64 = 8
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", currentGeneration); err != nil {
			t.Fatalf("failed to seed current timer config_generation: %v", err)
		}

		staleCreatedAt := time.Date(2026, time.March, 14, 16, 50, 0, 0, time.UTC)
		staleExpiresAt := staleCreatedAt.Add(10 * time.Minute)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-rewrite-stale-pending",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        staleCreatedAt,
			ExpiresAt:        staleExpiresAt,
			AvailableAt:      staleExpiresAt,
			ConfigGeneration: currentGeneration - 1,
			Attempts:         2,
			State:            models.MessageExpiryStatePending,
			LastError:        stringPtr("stale pending"),
		})

		freshCreatedAt := time.Date(2026, time.March, 14, 17, 5, 0, 0, time.UTC)
		freshExpiresAt := freshCreatedAt.Add(5 * time.Minute)
		ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-rewrite-stale-pending",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        freshCreatedAt,
			ExpiresAt:        freshExpiresAt,
			AvailableAt:      freshExpiresAt,
			ConfigGeneration: currentGeneration,
		}, 300, currentGeneration)
		if err != nil {
			t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
		}
		if !ensured {
			t.Fatal("expected guarded ensure to rewrite stale pending row for current timer snapshot")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-rewrite-stale-pending")
		if stored == nil {
			t.Fatal("expected rewritten stale pending row to persist")
		}
		if stored.ConfigGeneration != currentGeneration || stored.State != models.MessageExpiryStatePending || stored.Attempts != 0 {
			t.Fatalf("expected rewritten row to reset to current pending state, got %+v", stored)
		}
		if stored.LastError != nil || stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil {
			t.Fatalf("expected rewritten row to clear failure and lease metadata, got %+v", stored)
		}
		if stored.Source != models.MessageExpirySourceBotFollowup {
			t.Fatalf("expected rewritten row source to update, got %+v", stored)
		}
		if !stored.CreatedAt.Equal(freshCreatedAt) || !stored.ExpiresAt.Equal(freshExpiresAt) || !stored.AvailableAt.Equal(freshExpiresAt) {
			t.Fatalf("expected rewritten row timing fields to update, got %+v", stored)
		}
	})

	t.Run("does not rewrite music URL notice row on timer message id conflict", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		const generation int64 = 7
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", generation); err != nil {
			t.Fatalf("failed to seed timer config_generation: %v", err)
		}

		noticeCreatedAt := time.Date(2026, time.July, 7, 9, 30, 0, 0, time.UTC)
		noticeExpiresAt := noticeCreatedAt.Add(time.Minute)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-notice-conflict",
			Source:           models.MessageExpirySourceMusicURLNotice,
			CreatedAt:        noticeCreatedAt,
			ExpiresAt:        noticeExpiresAt,
			AvailableAt:      noticeExpiresAt,
			ConfigGeneration: 0,
			State:            models.MessageExpiryStatePending,
		})

		timerCreatedAt := noticeCreatedAt
		timerExpiresAt := timerCreatedAt.Add(10 * time.Minute)
		ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-notice-conflict",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        timerCreatedAt,
			ExpiresAt:        timerExpiresAt,
			AvailableAt:      timerExpiresAt,
			ConfigGeneration: generation,
		}, 600, generation)
		if err != nil {
			t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
		}
		if ensured {
			t.Fatal("expected timer ensure not to rewrite music URL notice ownership")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-notice-conflict")
		if stored == nil {
			t.Fatal("expected music URL notice row to remain persisted")
		}
		if stored.Source != models.MessageExpirySourceMusicURLNotice {
			t.Fatalf("expected music URL notice source to remain unchanged, got %+v", stored)
		}
		if !stored.ExpiresAt.Equal(noticeExpiresAt) || !stored.AvailableAt.Equal(noticeExpiresAt) || stored.ConfigGeneration != 0 {
			t.Fatalf("expected music URL notice TTL/generation to remain unchanged, got %+v", stored)
		}
	})

	t.Run("returns false when current row is already up to date", func(t *testing.T) {
		db := newTestDatabase(t)
		insertChannel(t, db.db, "timer", 600, nil)
		const generation int64 = 7
		if _, err := db.db.Exec(`
			UPDATE channels
			SET config_generation = $3
			WHERE guild_id = $1 AND channel_id = $2
		`, "guild-1", "channel-1", generation); err != nil {
			t.Fatalf("failed to seed timer config_generation: %v", err)
		}

		createdAt := time.Date(2026, time.March, 14, 17, 10, 0, 0, time.UTC)
		expiresAt := createdAt.Add(10 * time.Minute)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-current-row",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      expiresAt,
			ConfigGeneration: generation,
			Attempts:         0,
			State:            models.MessageExpiryStatePending,
		})

		changed, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "guarded-insert-current-row",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        createdAt.Add(5 * time.Minute),
			ExpiresAt:        expiresAt.Add(5 * time.Minute),
			AvailableAt:      expiresAt.Add(5 * time.Minute),
			ConfigGeneration: generation,
		}, 600, generation)
		if err != nil {
			t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
		}
		if changed {
			t.Fatal("expected guarded ensure to report no change when the current row is already up to date")
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-current-row")
		if stored == nil {
			t.Fatal("expected existing current row to remain present")
		}
		if stored.Source != models.MessageExpirySourceUserMessage {
			t.Fatalf("expected existing current row to remain unchanged, got %+v", stored)
		}
		if !stored.CreatedAt.Equal(createdAt) || !stored.ExpiresAt.Equal(expiresAt) || !stored.AvailableAt.Equal(expiresAt) {
			t.Fatalf("expected existing current row timing fields to remain unchanged, got %+v", stored)
		}
		if stored.ConfigGeneration != generation || stored.State != models.MessageExpiryStatePending || stored.Attempts != 0 {
			t.Fatalf("expected existing current row state to remain unchanged, got %+v", stored)
		}
	})

	for _, tc := range []struct {
		name        string
		mutate      func(t *testing.T, db *Database)
		expectedRow *channelRow
	}{
		{
			name: "generation advanced",
			mutate: func(t *testing.T, db *Database) {
				if _, err := db.db.Exec(`
					UPDATE channels
					SET config_generation = $3
					WHERE guild_id = $1 AND channel_id = $2
				`, "guild-1", "channel-1", int64(8)); err != nil {
					t.Fatalf("failed to advance timer config_generation: %v", err)
				}
			},
			expectedRow: &channelRow{Enabled: true, Option: "timer", Interval: 600, LastActivity: nil, ConfigGeneration: int64Ptr(8)},
		},
		{
			name: "disabled config",
			mutate: func(t *testing.T, db *Database) {
				if _, err := db.db.Exec(`
					UPDATE channels
					SET enabled = false
					WHERE guild_id = $1 AND channel_id = $2
				`, "guild-1", "channel-1"); err != nil {
					t.Fatalf("failed to disable timer config: %v", err)
				}
			},
			expectedRow: &channelRow{Enabled: false, Option: "timer", Interval: 600, LastActivity: nil, ConfigGeneration: int64Ptr(7)},
		},
		{
			name: "interval changed",
			mutate: func(t *testing.T, db *Database) {
				if _, err := db.db.Exec(`
					UPDATE channels
					SET interval = $3
					WHERE guild_id = $1 AND channel_id = $2
				`, "guild-1", "channel-1", 300); err != nil {
					t.Fatalf("failed to change timer interval: %v", err)
				}
			},
			expectedRow: &channelRow{Enabled: true, Option: "timer", Interval: 300, LastActivity: nil, ConfigGeneration: int64Ptr(7)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDatabase(t)
			insertChannel(t, db.db, "timer", 600, nil)
			const snapshotGeneration int64 = 7
			if _, err := db.db.Exec(`
				UPDATE channels
				SET config_generation = $3
				WHERE guild_id = $1 AND channel_id = $2
			`, "guild-1", "channel-1", snapshotGeneration); err != nil {
				t.Fatalf("failed to seed timer config_generation: %v", err)
			}
			tc.mutate(t, db)

			createdAt := time.Date(2026, time.March, 14, 17, 0, 0, 0, time.UTC)
			expiresAt := createdAt.Add(10 * time.Minute)
			ensured, err := db.EnsureMessageExpiryIfTimerConfigMatches(&models.MessageExpiry{
				GuildID:          "guild-1",
				ChannelID:        "channel-1",
				MessageID:        "guarded-insert-stale",
				Source:           models.MessageExpirySourceUserMessage,
				CreatedAt:        createdAt,
				ExpiresAt:        expiresAt,
				AvailableAt:      expiresAt,
				ConfigGeneration: snapshotGeneration,
			}, 600, snapshotGeneration)
			if err != nil {
				t.Fatalf("EnsureMessageExpiryIfTimerConfigMatches returned error: %v", err)
			}
			if ensured {
				t.Fatal("expected guarded ensure to skip stale startup snapshot")
			}

			if row := queryMessageExpiryByMessageID(t, db.db, "guarded-insert-stale"); row != nil {
				t.Fatalf("expected stale guarded ensure not to persist a row, got %+v", row)
			}
			assertChannelRow(t, db.db, tc.expectedRow)
		})
	}
}

func TestClaimDueMessageExpiries(t *testing.T) {
	t.Run("claims due rows in due_at and id order", func(t *testing.T) {
		db := newTestDatabase(t)
		base := time.Date(2026, time.March, 12, 12, 0, 0, 0, time.UTC)
		dbNow := queryDatabaseClock(t, db.db)

		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "future-message",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        base.Add(-1 * time.Minute),
			ExpiresAt:        dbNow.Add(10 * time.Minute),
			AvailableAt:      dbNow.Add(-1 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})
		firstID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "due-first-by-due-at",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        base,
			ExpiresAt:        dbNow.Add(-4 * time.Minute),
			AvailableAt:      dbNow.Add(-7 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})
		secondID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "due-second-by-due-at",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        base.Add(10 * time.Second),
			ExpiresAt:        dbNow.Add(-8 * time.Minute),
			AvailableAt:      dbNow.Add(-3 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "delayed-retry",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        base.Add(20 * time.Second),
			ExpiresAt:        dbNow.Add(-8 * time.Minute),
			AvailableAt:      dbNow.Add(10 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})

		claimed, err := db.ClaimDueMessageExpiries("worker-a")
		if err != nil {
			t.Fatalf("ClaimDueMessageExpiries returned error: %v", err)
		}
		if len(claimed) != 2 {
			t.Fatalf("expected 2 claimed rows, got %d", len(claimed))
		}
		if claimed[0].ID != firstID || claimed[1].ID != secondID {
			t.Fatalf("expected claim order [%d %d], got [%d %d]", firstID, secondID, claimed[0].ID, claimed[1].ID)
		}
		for _, expiry := range claimed {
			afterClaim := queryDatabaseClock(t, db.db)
			if expiry.State != models.MessageExpiryStateLeased {
				t.Fatalf("expected claimed state leased, got %+v", expiry)
			}
			if expiry.Attempts != 1 {
				t.Fatalf("expected attempts=1, got %+v", expiry)
			}
			if expiry.LeaseToken == nil || *expiry.LeaseToken == "" {
				t.Fatalf("expected lease token to be populated, got %+v", expiry)
			}
			if expiry.WorkerID == nil || *expiry.WorkerID != "worker-a" {
				t.Fatalf("expected worker_id=worker-a, got %+v", expiry)
			}
			if expiry.LeaseUntil == nil || !expiry.LeaseUntil.After(afterClaim) {
				t.Fatalf("expected lease_until in the future, got %+v", expiry)
			}
			if !expiry.LeaseUntil.After(afterClaim.Add(time.Minute)) {
				t.Fatalf("expected lease_until to provide at least one minute of headroom, got %+v", expiry)
			}
		}
		if claimed[0].LeaseToken == nil || claimed[1].LeaseToken == nil || *claimed[0].LeaseToken != *claimed[1].LeaseToken {
			t.Fatalf("expected claim batch to share one lease token, got %+v and %+v", claimed[0].LeaseToken, claimed[1].LeaseToken)
		}

		future := queryMessageExpiryByMessageID(t, db.db, "future-message")
		if future == nil || future.State != models.MessageExpiryStatePending {
			t.Fatalf("expected future row to remain pending, got %+v", future)
		}
		delayed := queryMessageExpiryByMessageID(t, db.db, "delayed-retry")
		if delayed == nil || delayed.State != models.MessageExpiryStatePending {
			t.Fatalf("expected delayed retry row to remain pending, got %+v", delayed)
		}
	})

	t.Run("breaks due time ties by id", func(t *testing.T) {
		db := newTestDatabase(t)
		dbNow := queryDatabaseClock(t, db.db)

		firstID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "same-due-first-id",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        dbNow.Add(-10 * time.Minute),
			ExpiresAt:        dbNow.Add(-5 * time.Minute),
			AvailableAt:      dbNow.Add(-7 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})
		secondID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "same-due-second-id",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        dbNow.Add(-9 * time.Minute),
			ExpiresAt:        dbNow.Add(-6 * time.Minute),
			AvailableAt:      dbNow.Add(-5 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})

		claimed, err := db.ClaimDueMessageExpiries("worker-a")
		if err != nil {
			t.Fatalf("ClaimDueMessageExpiries returned error: %v", err)
		}
		if len(claimed) != 2 {
			t.Fatalf("expected 2 claimed rows, got %d", len(claimed))
		}
		if claimed[0].ID != firstID || claimed[1].ID != secondID {
			t.Fatalf("expected equal due times to claim in id order [%d %d], got [%d %d]", firstID, secondID, claimed[0].ID, claimed[1].ID)
		}
	})

	t.Run("concurrent workers do not receive duplicate rows", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Now().Add(-1 * time.Minute)
		for i := range 8 {
			insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
				GuildID:          "guild-1",
				ChannelID:        "channel-1",
				MessageID:        fmt.Sprintf("concurrent-%d", i),
				Source:           models.MessageExpirySourceUserMessage,
				CreatedAt:        now.Add(time.Duration(i) * time.Second),
				ExpiresAt:        now.Add(time.Duration(i) * time.Second),
				AvailableAt:      now.Add(time.Duration(i) * time.Second),
				ConfigGeneration: 1,
				State:            models.MessageExpiryStatePending,
			})
		}

		start := make(chan struct{})
		type claimResult struct {
			rows []*models.MessageExpiry
			err  error
		}
		results := make(chan claimResult, 2)

		go func() {
			<-start
			rows, err := db.ClaimDueMessageExpiries("worker-a")
			results <- claimResult{rows: rows, err: err}
		}()
		go func() {
			<-start
			rows, err := db.ClaimDueMessageExpiries("worker-b")
			results <- claimResult{rows: rows, err: err}
		}()

		close(start)
		ctx, cancel := context.WithTimeout(t.Context(), conditionWaitTimeout)
		defer cancel()
		receive := func() claimResult {
			t.Helper()
			select {
			case result := <-results:
				return result
			case <-ctx.Done():
				return claimResult{err: ctx.Err()}
			}
		}
		first := receive()
		second := receive()
		if first.err != nil {
			t.Fatalf("first ClaimDueMessageExpiries returned error: %v", first.err)
		}
		if second.err != nil {
			t.Fatalf("second ClaimDueMessageExpiries returned error: %v", second.err)
		}

		seen := make(map[int64]string)
		total := 0
		for _, result := range []claimResult{first, second} {
			for _, expiry := range result.rows {
				total++
				worker := ""
				if expiry.WorkerID != nil {
					worker = *expiry.WorkerID
				}
				if previous, ok := seen[expiry.ID]; ok {
					t.Fatalf("message expiry %d was claimed by both %q and %q", expiry.ID, previous, worker)
				}
				seen[expiry.ID] = worker
			}
		}

		if total != 8 {
			t.Fatalf("expected all 8 rows to be claimed once, got %d", total)
		}
	})

	t.Run("limits each claim call to one hundred rows", func(t *testing.T) {
		db := newTestDatabase(t)
		now := time.Now().Add(-2 * time.Minute)
		for i := range 101 {
			insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
				GuildID:          "guild-1",
				ChannelID:        "channel-1",
				MessageID:        fmt.Sprintf("limited-%03d", i),
				Source:           models.MessageExpirySourceUserMessage,
				CreatedAt:        now.Add(time.Duration(i) * time.Millisecond),
				ExpiresAt:        now.Add(time.Duration(i) * time.Millisecond),
				AvailableAt:      now.Add(time.Duration(i) * time.Millisecond),
				ConfigGeneration: 1,
				State:            models.MessageExpiryStatePending,
			})
		}

		claimed, err := db.ClaimDueMessageExpiries("worker-a")
		if err != nil {
			t.Fatalf("ClaimDueMessageExpiries returned error: %v", err)
		}
		if len(claimed) != 100 {
			t.Fatalf("expected first claim to return 100 rows, got %d", len(claimed))
		}

		remainder, err := db.ClaimDueMessageExpiries("worker-b")
		if err != nil {
			t.Fatalf("second ClaimDueMessageExpiries returned error: %v", err)
		}
		if len(remainder) != 1 {
			t.Fatalf("expected second claim to return 1 row, got %d", len(remainder))
		}
	})
}

func TestClaimDueMessageExpiriesSkipsLockedRow(t *testing.T) {
	target := newMigratedTestDatabase(t)
	db := target.connect(t, "lock_timeout=250")
	lockedID := seedDueMessageExpiry(t, db.db, "locked")
	freeID := seedDueMessageExpiry(t, db.db, "free")

	ctx, cancel := context.WithTimeout(t.Context(), conditionWaitTimeout)
	defer cancel()
	holder, err := target.open(t).BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("failed to begin row-lock holder transaction: %v", err)
	}
	defer func() { _ = holder.Rollback() }()
	if _, err := holder.ExecContext(ctx, `SELECT id FROM message_expiries WHERE id = $1 FOR UPDATE`, lockedID); err != nil {
		t.Fatalf("failed to hold message expiry row lock: %v", err)
	}

	claimed, err := db.ClaimDueMessageExpiries("worker-a")
	if err != nil || len(claimed) != 1 || claimed[0].ID != freeID {
		t.Fatalf("expected only unlocked row %d to be claimed, got %+v: %v", freeID, claimed, err)
	}
	if err := holder.Rollback(); err != nil {
		t.Fatalf("failed to release message expiry row lock: %v", err)
	}
	claimed, err = db.ClaimDueMessageExpiries("worker-b")
	if err != nil || len(claimed) != 1 || claimed[0].ID != lockedID {
		t.Fatalf("expected released row %d to be claimed next, got %+v: %v", lockedID, claimed, err)
	}
}

func TestTimerExpiryEnsureAndReactivationLockOrdering(t *testing.T) {
	t.Parallel()
	for _, ensureFirst := range []bool{true, false} {
		name := "reactivation wins before stale ensure"
		if ensureFirst {
			name = "reactivation sees expiry committed by ensure"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			target := newMigratedTestDatabase(t)
			ensurer, resumer := target.connect(t), target.connect(t)
			raw := target.open(t)
			const id = "racing-expiry"
			seedDueMessageExpiry(t, raw, id)
			if _, err := raw.Exec(`UPDATE message_expiries SET state = 'failed', attempts = 2 WHERE message_id = $1`, id); err != nil {
				t.Fatalf("seed a failed expiry eligible for ensure: %v", err)
			}
			expiry := queryMessageExpiryByMessageID(t, raw, id)
			now := queryDatabaseClock(t, raw)
			original := mustReadCleanupPolicy(t, resumer, expiry.GuildID, expiry.ChannelID)
			suspended := mustSuspendCleanupPolicy(t, resumer, original, now)
			ctx, cancel := context.WithTimeout(t.Context(), postgresProofTimeout)
			defer cancel()
			ensurePID, resumePID := singleSessionPID(ctx, t, ensurer), singleSessionPID(ctx, t, resumer)

			ensureDone, resumeDone := make(chan error, 1), make(chan error, 1)
			var changed bool
			var resumed *models.Channel
			ensure := func() {
				var err error
				changed, err = ensurer.EnsureMessageExpiryIfTimerConfigMatches(expiry, original.Interval, original.ConfigGeneration)
				ensureDone <- err
			}
			resume := func() {
				var err error
				resumed, err = resumer.ReactivateCleanupPermissionSuspension(ctx, suspended.GuildID, suspended.ChannelID, suspended.PolicyRevision, now)
				resumeDone <- err
			}
			firstPID, secondPID, barrierTable := resumePID, ensurePID, "channels"
			first, second, firstDone, secondDone := resume, ensure, resumeDone, ensureDone
			if ensureFirst {
				firstPID, secondPID, barrierTable = ensurePID, resumePID, "message_expiries"
				first, second, firstDone, secondDone = ensure, resume, ensureDone, resumeDone
			}
			holder := holdPostgresRowUpdate(ctx, t, raw, firstPID, barrierTable)
			defer func() { _, _ = holder.ExecContext(t.Context(), `SELECT pg_advisory_unlock_all()`) }()
			holderPID := backendPID(ctx, t, holder)
			go first()
			waitForPostgresBlock(ctx, t, raw, firstDone, firstPID, holderPID)
			if ensureFirst {
				// A non-key channel writer conflicts with SHARE, but not KEY SHARE.
				var rowID int64
				err := raw.QueryRowContext(ctx, `SELECT id FROM channels WHERE id = $1 FOR NO KEY UPDATE NOWAIT`, original.ID).Scan(&rowID)
				if !isPostgresError(err, postgresLockNotAvailable) {
					t.Fatalf("ensure did not lock out a non-key channel write: %v", err)
				}
			}
			go second()
			waitForPostgresBlock(ctx, t, raw, secondDone, secondPID, firstPID)
			unlockPostgresRowUpdate(ctx, t, holder)
			if err := awaitPostgresResult(ctx, t, firstDone); err != nil {
				t.Fatalf("first operation failed: %v", err)
			}
			if err := awaitPostgresResult(ctx, t, secondDone); err != nil {
				t.Fatalf("second operation failed: %v", err)
			}

			assertResumedCleanupPolicy(t, suspended, resumed)
			if changed != ensureFirst {
				t.Fatalf("ensure changed = %t, want %t", changed, ensureFirst)
			}
			stored := queryMessageExpiryByMessageID(t, raw, id)
			if stored == nil || stored.ID != expiry.ID || !stored.ExpiresAt.Equal(expiry.ExpiresAt) || !stored.AvailableAt.Equal(expiry.AvailableAt) {
				t.Fatalf("expiry identity or schedule changed: got %+v, before %+v", stored, expiry)
			}
			if ensureFirst {
				if stored.State != models.MessageExpiryStatePending || stored.ConfigGeneration != resumed.ConfigGeneration || stored.Attempts != 0 {
					t.Fatalf("expiry revived while resume waited was not transferred: %+v", stored)
				}
			} else if stored.State != models.MessageExpiryStateFailed || stored.ConfigGeneration != original.ConfigGeneration || stored.Attempts != expiry.Attempts || !stored.UpdatedAt.Equal(expiry.UpdatedAt) {
				t.Fatalf("stale ensure changed the old failed expiry: %+v", stored)
			}
		})
	}
}

func TestNextPendingMessageExpiryDueAtQuery(t *testing.T) {
	t.Run("returns nil for empty queue", func(t *testing.T) {
		db := newTestDatabase(t)

		dueAt := queryNextPendingMessageExpiryDueAt(t, db)
		if dueAt != nil {
			t.Fatalf("expected nil due time for empty queue, got %v", *dueAt)
		}
	})

	t.Run("orders by greatest available and expires", func(t *testing.T) {
		db := newTestDatabase(t)
		base := time.Date(2026, time.March, 12, 12, 0, 0, 0, time.UTC)

		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "later-retry",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        base,
			ExpiresAt:        base.Add(2 * time.Minute),
			AvailableAt:      base.Add(7 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "next-due",
			Source:           models.MessageExpirySourceBotFollowup,
			CreatedAt:        base.Add(time.Minute),
			ExpiresAt:        base.Add(3 * time.Minute),
			AvailableAt:      base.Add(4 * time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStatePending,
		})
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			MessageID:        "failed-row",
			Source:           models.MessageExpirySourceUserMessage,
			CreatedAt:        base.Add(2 * time.Minute),
			ExpiresAt:        base.Add(time.Minute),
			AvailableAt:      base.Add(time.Minute),
			ConfigGeneration: 1,
			State:            models.MessageExpiryStateFailed,
		})

		dueAt := queryNextPendingMessageExpiryDueAt(t, db)
		if dueAt == nil {
			t.Fatal("expected pending queue to return next due time")
		}
		expected := base.Add(4 * time.Minute).UTC().Truncate(time.Microsecond)
		if !dueAt.Equal(expected) {
			t.Fatalf("expected next due time %v, got %v", expected, *dueAt)
		}
	})

	t.Run("prefers the earliest effective retry and ignores retrying channels without pending rows", func(t *testing.T) {
		db := newTestDatabase(t)
		base := queryDatabaseClock(t, db.db)
		for _, fixture := range []struct {
			channel string
			due     time.Duration
			retry   time.Duration
		}{
			{channel: "healthy", due: 40 * time.Minute},
			{channel: "retry-delays-early-row", due: 10 * time.Minute, retry: 45 * time.Minute},
			{channel: "row-later-than-retry", due: 30 * time.Minute, retry: 20 * time.Minute},
			{channel: "empty-retrying-channel", retry: time.Minute},
		} {
			config := &models.ChannelConfig{GuildID: "guild-1", ChannelID: fixture.channel, Enabled: true, Option: "timer", Interval: 600}
			if err := db.ReplaceTimerConfigAndRequeueMessageExpiries(t.Context(), config); err != nil {
				t.Fatalf("configure timer: %v", err)
			}
			if fixture.retry > 0 {
				policy := mustReadCleanupPolicy(t, db, config.GuildID, config.ChannelID)
				mustRecordCleanupDenial(t, db, policy, base.Add(fixture.retry))
			}
			if fixture.due > 0 {
				insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
					GuildID: config.GuildID, ChannelID: config.ChannelID, MessageID: fixture.channel,
					CreatedAt: base, ExpiresAt: base.Add(10 * time.Minute), AvailableAt: base.Add(fixture.due),
					ConfigGeneration: *config.ConfigGeneration,
				})
			}
		}
		want := base.Add(30 * time.Minute)
		if dueAt := queryNextPendingMessageExpiryDueAt(t, db); !timePtrsEqual(dueAt, &want) {
			t.Fatalf("next due = %v, want %v", dueAt, want)
		}
	})
}

func TestTimerMessageExpiriesRespectCleanupPermissionHold(t *testing.T) {
	t.Parallel()
	for _, suspended := range []bool{false, true} {
		name := "waiting for retry"
		if suspended {
			name = "suspended"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newTestDatabase(t)
			const guildID, channelID, healthyChannelID = "guild-1", "channel-1", "healthy"
			for _, id := range []string{channelID, healthyChannelID} {
				config := &models.ChannelConfig{GuildID: guildID, ChannelID: id, Enabled: true, Option: "timer", Interval: 600}
				if err := db.ReplaceTimerConfigAndRequeueMessageExpiries(t.Context(), config); err != nil {
					t.Fatalf("configure timer: %v", err)
				}
			}
			policy := mustReadCleanupPolicy(t, db, guildID, channelID)
			healthyPolicy := mustReadCleanupPolicy(t, db, guildID, healthyChannelID)
			now := queryDatabaseClock(t, db.db)
			createdAt := now.Add(-20 * time.Minute)
			base := &models.MessageExpiry{
				GuildID: guildID, ChannelID: channelID, Source: models.MessageExpirySourceUserMessage,
				CreatedAt: createdAt, ExpiresAt: createdAt.Add(10 * time.Minute), AvailableAt: now.Add(-5 * time.Minute),
				ConfigGeneration: policy.ConfigGeneration, State: models.MessageExpiryStatePending,
			}
			seed := func(row *models.MessageExpiry, id string) {
				t.Helper()
				row.MessageID = id
				row.ID = insertMessageExpiryRow(t, db.db, row)
			}
			heldLease := *base
			heldLease.State, heldLease.Attempts = models.MessageExpiryStateLeased, 1
			leaseToken, worker, lastError := "held-lease", "old-worker", "prior retry"
			leaseUntil := now.Add(time.Minute)
			heldLease.LeaseToken, heldLease.WorkerID, heldLease.LastError = &leaseToken, &worker, &lastError
			heldLease.LeaseUntil = &leaseUntil
			seed(&heldLease, "held-lease")
			heldDeleting := heldLease
			heldDeleting.State = models.MessageExpiryStateDeleting
			seed(&heldDeleting, "held-deleting")

			seed(base, "held-pending")
			later := *base
			later.AvailableAt = now.Add(2 * time.Hour)
			seed(&later, "held-later")
			staleGeneration := *base
			staleGeneration.ConfigGeneration++
			seed(&staleGeneration, "stale-generation")
			staleInterval := *base
			staleInterval.ExpiresAt = staleInterval.ExpiresAt.Add(time.Second)
			seed(&staleInterval, "stale-interval")
			// Use matching generation and duration so only the source exemption lets the notice through.
			notice := *base
			notice.Source = models.MessageExpirySourceMusicURLNotice
			seed(&notice, "notice")
			healthy := *base
			healthy.ChannelID, healthy.ConfigGeneration = healthyChannelID, healthyPolicy.ConfigGeneration
			seed(&healthy, "healthy")

			retryAt := now.Add(time.Hour)
			if suspended {
				mustSuspendCleanupPolicy(t, db, policy, retryAt)
			} else {
				mustRecordCleanupDenial(t, db, policy, retryAt)
			}
			if dueAt := queryNextPendingMessageExpiryDueAt(t, db); !timePtrsEqual(dueAt, &base.AvailableAt) {
				t.Fatalf("next due must include unrelated work: got %v, want %v", dueAt, base.AvailableAt)
			}

			claimed, err := db.ClaimDueMessageExpiries("new-worker")
			if err != nil || len(claimed) != 4 {
				t.Fatalf("claim should include healthy, stale and notice rows only: got %d, %v", len(claimed), err)
			}
			for i, id := range []int64{staleGeneration.ID, staleInterval.ID, notice.ID, healthy.ID} {
				if claimed[i].ID != id {
					t.Fatalf("claimed row %d = %d, want %d", i, claimed[i].ID, id)
				}
			}

			// The dispatch check must release a deleting row even if the hold starts
			// after it passed the ordinary worker preflight.
			if authorized, err := db.AuthorizeClaimedTimerMessageExpiriesForDelete(t.Context(), []*models.MessageExpiry{&heldDeleting}, policy.PolicyRevision); err != nil || len(authorized) != 0 {
				t.Fatalf("scoped dispatch authorized held deleting row: got %d, %v", len(authorized), err)
			}
			if affected, err := db.ReleaseClaimedMessageExpiries([]*models.MessageExpiry{&heldDeleting}, 0, "dispatch rejected"); err != nil || affected != 0 {
				t.Fatalf("worker release must not overwrite the held row's schedule: affected=%d err=%v", affected, err)
			}
			authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete(append(claimed, &heldLease))
			if err != nil || len(authorized) != 2 || authorized[0].ID != notice.ID || authorized[1].ID != healthy.ID {
				t.Fatalf("authorization should include only notice and healthy rows: got %d, %v", len(authorized), err)
			}
			for _, expected := range []*models.MessageExpiry{base, &later, &heldLease, &heldDeleting} {
				stored := queryMessageExpiryByMessageID(t, db.db, expected.MessageID)
				if stored == nil || stored.State != models.MessageExpiryStatePending || stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil ||
					!stored.AvailableAt.Equal(expected.AvailableAt) || !stored.ExpiresAt.Equal(expected.ExpiresAt) || stored.Attempts != expected.Attempts ||
					(expected.LastError != nil && (stored.LastError == nil || *stored.LastError != *expected.LastError)) {
					t.Fatalf("permission hold did not preserve pending row %q: %+v", expected.MessageID, stored)
				}
			}
			if affected, err := db.DeleteClaimedMessageExpiries(claimed[:2]); err != nil || affected != 2 {
				t.Fatalf("stale leases should remain settleable: affected=%d, err=%v", affected, err)
			}
			if affected, err := db.DeleteClaimedMessageExpiries([]*models.MessageExpiry{&heldLease, &heldDeleting}); err != nil || affected != 0 {
				t.Fatalf("old leases must not delete paused rows: affected=%d, err=%v", affected, err)
			}
			var wantDueAt *time.Time
			if !suspended {
				wantDueAt = &retryAt
			}
			if dueAt := queryNextPendingMessageExpiryDueAt(t, db); !timePtrsEqual(dueAt, wantDueAt) {
				t.Fatalf("next due with only held rows = %v, want %v", dueAt, wantDueAt)
			}
			if claimed, err := db.ClaimDueMessageExpiries("new-worker"); err != nil || len(claimed) != 0 {
				t.Fatalf("held rows should not be reclaimed: got %d, %v", len(claimed), err)
			}
			if suspended {
				return
			}

			// Move the stored deadline into the database clock's past without waiting on wall time.
			if _, err := db.db.Exec(`UPDATE channels SET denied_retry_at = clock_timestamp() - interval '1 second' WHERE id = $1`, policy.ID); err != nil {
				t.Fatalf("advance past retry time: %v", err)
			}
			claimed, err = db.ClaimDueMessageExpiries("retry-worker")
			if err != nil || len(claimed) != 3 {
				t.Fatalf("expected three rows to be reclaimed after retry deadline: got %d, %v", len(claimed), err)
			}
			authorized, err = db.AuthorizeClaimedTimerMessageExpiriesForDelete(t.Context(), claimed, policy.PolicyRevision)
			if err != nil || len(authorized) != 3 {
				t.Fatalf("expected three eligible timer rows to authorize past the DB retry deadline: got %d, %v", len(authorized), err)
			}
			if dueAt := queryNextPendingMessageExpiryDueAt(t, db); !timePtrsEqual(dueAt, &later.AvailableAt) {
				t.Fatalf("next due must honor later availability: got %v, want %v", dueAt, later.AvailableAt)
			}
		})
	}
}

func TestDeleteClaimedMessageExpiries(t *testing.T) {
	t.Run("deletes matching claimed rows", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "delete-success")

		claimed := claimSingleMessageExpiry(t, db, "worker-delete")
		authorized := authorizeSingleMessageExpiryForDelete(t, db, claimed)
		affected, err := db.DeleteClaimedMessageExpiries([]*models.MessageExpiry{authorized})
		if err != nil {
			t.Fatalf("DeleteClaimedMessageExpiries returned error: %v", err)
		}
		if affected != 1 {
			t.Fatalf("expected 1 deleted row, got %d", affected)
		}
		if row := queryMessageExpiryByMessageID(t, db.db, "delete-success"); row != nil {
			t.Fatalf("expected claimed row to be deleted, got %+v", row)
		}
	})

	t.Run("lease token mismatch affects zero rows", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "delete-mismatch")

		claimed := claimSingleMessageExpiry(t, db, "worker-delete")
		_ = authorizeSingleMessageExpiryForDelete(t, db, claimed)
		staleToken := "stale-token"
		staleClaim := *claimed
		staleClaim.LeaseToken = &staleToken

		affected, err := db.DeleteClaimedMessageExpiries([]*models.MessageExpiry{&staleClaim})
		if err != nil {
			t.Fatalf("DeleteClaimedMessageExpiries returned error: %v", err)
		}
		if affected != 0 {
			t.Fatalf("expected 0 deleted rows for stale token, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "delete-mismatch")
		if stored == nil || stored.State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected row to remain deleting after stale delete, got %+v", stored)
		}
	})

	t.Run("returns zero after timer teardown removes authorized row", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "delete-removed")

		claimed := claimSingleMessageExpiry(t, db, "worker-delete")
		authorized := authorizeSingleMessageExpiryForDelete(t, db, claimed)
		affected, err := db.InvalidateMessageExpiriesForChannel("guild-1", "channel-1")
		if err != nil {
			t.Fatalf("InvalidateMessageExpiriesForChannel returned error: %v", err)
		}
		if affected != 1 {
			t.Fatalf("expected timer teardown to remove 1 authorized row, got %d", affected)
		}

		deleted, err := db.DeleteClaimedMessageExpiries([]*models.MessageExpiry{authorized})
		if err != nil {
			t.Fatalf("DeleteClaimedMessageExpiries returned error after teardown: %v", err)
		}
		if deleted != 0 {
			t.Fatalf("expected delete finalization to become a no-op after teardown, got %d", deleted)
		}
		if row := queryMessageExpiryByMessageID(t, db.db, "delete-removed"); row != nil {
			t.Fatalf("expected teardown-removed row to stay absent, got %+v", row)
		}
	})
}

func TestAuthorizeClaimedMessageExpiriesForDelete(t *testing.T) {
	t.Run("marks matching leased rows deleting", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "authorize-success")

		claimed := claimSingleMessageExpiry(t, db, "worker-authorize")
		authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete([]*models.MessageExpiry{claimed})
		if err != nil {
			t.Fatalf("AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
		}
		if len(authorized) != 1 || authorized[0].ID != claimed.ID {
			t.Fatalf("expected matching claim to authorize, got %+v", authorized)
		}
		if authorized[0].State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected authorized row state deleting, got %+v", authorized[0])
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "authorize-success")
		if stored == nil || stored.State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected stored row to transition to deleting, got %+v", stored)
		}
		if stored.LeaseUntil == nil || stored.LeaseUntil.Before(time.Now().Add(9*time.Minute)) {
			t.Fatalf("expected authorize to refresh deleting lease into the future, got %+v", stored)
		}
	})

	t.Run("refreshes lease so reaper cannot reclaim an in-flight deleting row", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "authorize-refresh")

		claimed := claimSingleMessageExpiry(t, db, "worker-authorize")
		if _, err := db.db.Exec(`
			UPDATE message_expiries
			SET lease_until = clock_timestamp() - interval '1 second'
			WHERE id = $1
		`, claimed.ID); err != nil {
			t.Fatalf("failed to force near-expired lease: %v", err)
		}

		authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete([]*models.MessageExpiry{claimed})
		if err != nil {
			t.Fatalf("AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
		}
		if len(authorized) != 1 {
			t.Fatalf("expected 1 authorized row, got %+v", authorized)
		}
		if authorized[0].LeaseUntil == nil || authorized[0].LeaseUntil.Before(time.Now().Add(9*time.Minute)) {
			t.Fatalf("expected authorize to extend lease for in-flight delete, got %+v", authorized[0])
		}

		affected, err := db.ReapExpiredMessageExpiryLeases()
		if err != nil {
			t.Fatalf("ReapExpiredMessageExpiryLeases returned error: %v", err)
		}
		if affected != 0 {
			t.Fatalf("expected refreshed deleting lease not to be reaped, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "authorize-refresh")
		if stored == nil || stored.State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected refreshed row to remain deleting after reap, got %+v", stored)
		}
	})

	t.Run("re-authorizes still-owned deleting rows", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "authorize-revalidate")

		claimed := claimSingleMessageExpiry(t, db, "worker-authorize")
		authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete([]*models.MessageExpiry{claimed})
		if err != nil {
			t.Fatalf("first AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
		}
		if len(authorized) != 1 || authorized[0].ID != claimed.ID {
			t.Fatalf("expected first authorize to return claimed row, got %+v", authorized)
		}

		reauthorized, err := db.AuthorizeClaimedMessageExpiriesForDelete(authorized)
		if err != nil {
			t.Fatalf("second AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
		}
		if len(reauthorized) != 1 || reauthorized[0].ID != claimed.ID {
			t.Fatalf("expected re-authorization to keep owned deleting row, got %+v", reauthorized)
		}
		if reauthorized[0].State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected re-authorized row state deleting, got %+v", reauthorized[0])
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "authorize-revalidate")
		if stored == nil || stored.State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected stored row to remain deleting after re-authorization, got %+v", stored)
		}
	})

	t.Run("authorizes music URL notice rows without timer channel config", func(t *testing.T) {
		db := newTestDatabase(t)
		createdAt := queryDatabaseClock(t, db.db).Add(-2 * time.Minute)
		expiresAt := createdAt.Add(time.Minute)
		insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
			GuildID:          "guild-1",
			ChannelID:        "music-text",
			MessageID:        "authorize-music-url-notice",
			Source:           models.MessageExpirySourceMusicURLNotice,
			CreatedAt:        createdAt,
			ExpiresAt:        expiresAt,
			AvailableAt:      expiresAt,
			ConfigGeneration: 0,
			State:            models.MessageExpiryStatePending,
		})

		claimed := claimSingleMessageExpiry(t, db, "worker-authorize")
		authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete([]*models.MessageExpiry{claimed})
		if err != nil {
			t.Fatalf("AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
		}
		if len(authorized) != 1 || authorized[0].ID != claimed.ID {
			t.Fatalf("expected music URL notice claim to authorize, got %+v", authorized)
		}
		if authorized[0].State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected authorized notice row state deleting, got %+v", authorized[0])
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "authorize-music-url-notice")
		if stored == nil || stored.State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected stored notice row to transition to deleting, got %+v", stored)
		}
	})

	t.Run("returns only currently owned subset", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "authorize-owned")
		seedDueMessageExpiry(t, db.db, "authorize-stale")

		claimed, err := db.ClaimDueMessageExpiries("worker-authorize")
		if err != nil {
			t.Fatalf("ClaimDueMessageExpiries returned error: %v", err)
		}
		if len(claimed) != 2 {
			t.Fatalf("expected 2 claimed rows, got %d", len(claimed))
		}

		staleToken := "stale-token"
		mixed := []*models.MessageExpiry{claimed[0], {ID: claimed[1].ID, LeaseToken: &staleToken}}
		authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete(mixed)
		if err != nil {
			t.Fatalf("AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
		}
		if len(authorized) != 1 || authorized[0].ID != claimed[0].ID {
			t.Fatalf("expected only owned subset to authorize, got %+v", authorized)
		}

		owned := queryMessageExpiryByMessageID(t, db.db, "authorize-owned")
		if owned == nil || owned.State != models.MessageExpiryStateDeleting {
			t.Fatalf("expected owned row to transition to deleting, got %+v", owned)
		}
		stale := queryMessageExpiryByMessageID(t, db.db, "authorize-stale")
		if stale == nil || stale.State != models.MessageExpiryStateLeased {
			t.Fatalf("expected stale row to remain leased, got %+v", stale)
		}
	})

	t.Run("rejects claims when live config no longer authorizes timer delete", func(t *testing.T) {
		tests := []struct {
			name        string
			updateQuery string
			args        []any
		}{
			{
				name:        "disabled config",
				updateQuery: `UPDATE channels SET enabled = false, updated_at = CURRENT_TIMESTAMP WHERE guild_id = $1 AND channel_id = $2`,
				args:        []any{"guild-1", "channel-1"},
			},
			{
				name:        "mode switched away from timer",
				updateQuery: `UPDATE channels SET option = 'inactive', interval = 300, last_activity = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP WHERE guild_id = $1 AND channel_id = $2`,
				args:        []any{"guild-1", "channel-1"},
			},
			{
				name:        "generation advanced",
				updateQuery: `UPDATE channels SET config_generation = config_generation + 1, updated_at = CURRENT_TIMESTAMP WHERE guild_id = $1 AND channel_id = $2`,
				args:        []any{"guild-1", "channel-1"},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				db := newTestDatabase(t)
				seedDueMessageExpiry(t, db.db, "authorize-rejected")

				claimed := claimSingleMessageExpiry(t, db, "worker-authorize")
				if _, err := db.db.Exec(tc.updateQuery, tc.args...); err != nil {
					t.Fatalf("failed to update live config for %s: %v", tc.name, err)
				}

				authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete([]*models.MessageExpiry{claimed})
				if err != nil {
					t.Fatalf("AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
				}
				if len(authorized) != 0 {
					t.Fatalf("expected no authorization after %s, got %+v", tc.name, authorized)
				}

				stored := queryMessageExpiryByMessageID(t, db.db, "authorize-rejected")
				if stored == nil || stored.State != models.MessageExpiryStateLeased {
					t.Fatalf("expected claimed row to remain leased after %s, got %+v", tc.name, stored)
				}
			})
		}
	})
}

func TestAuthorizeClaimedTimerMessageExpiriesForDeleteChecksLiveRevisionAndOwnership(t *testing.T) {
	db := newTestDatabase(t)
	seedDueMessageExpiry(t, db.db, "dispatch-owned")
	seedDueMessageExpiry(t, db.db, "dispatch-retokened")
	seedDueMessageExpiry(t, db.db, "dispatch-notice")
	policy := mustReadCleanupPolicy(t, db, "guild-1", "channel-1")
	ctx := t.Context()
	update := func(query string, args ...any) {
		t.Helper()
		if _, err := db.db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	update(`UPDATE message_expiries SET source = 'music_url_notice' WHERE message_id = 'dispatch-notice'`)
	claims, err := db.ClaimDueMessageExpiries("dispatch-worker")
	if err != nil || len(claims) != 3 {
		t.Fatalf("claimed %d rows, want all three: %v", len(claims), err)
	}
	preflight, err := db.AuthorizeClaimedMessageExpiriesForDeleteContext(ctx, claims)
	if err != nil || len(preflight) != 3 {
		t.Fatalf("preflight authorized %d rows, want both timers and the notice: %v", len(preflight), err)
	}
	byMessage := make(map[string]*models.MessageExpiry)
	for _, row := range preflight {
		byMessage[row.MessageID] = row
	}
	owned, retokened := byMessage["dispatch-owned"], byMessage["dispatch-retokened"]
	originalToken := *owned.LeaseToken
	update(`UPDATE message_expiries SET lease_until = clock_timestamp() + interval '1 minute'`)
	update(`UPDATE message_expiries SET lease_token = 'new-owner' WHERE id = $1`, retokened.ID)
	before := queryMessageExpiryByMessageID(t, db.db, owned.MessageID)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if rows, err := db.AuthorizeClaimedTimerMessageExpiriesForDelete(canceled, preflight, policy.PolicyRevision); !errors.Is(err, context.Canceled) || len(rows) != 0 {
		t.Fatalf("canceled dispatch authorization: rows=%d err=%v", len(rows), err)
	}
	afterCancel := queryMessageExpiryByMessageID(t, db.db, owned.MessageID)
	if !timePtrsEqual(afterCancel.LeaseUntil, before.LeaseUntil) {
		t.Fatalf("canceled dispatch refreshed the lease before=%v after=%v", before.LeaseUntil, afterCancel.LeaseUntil)
	}

	rows, err := db.AuthorizeClaimedTimerMessageExpiriesForDelete(ctx, preflight, policy.PolicyRevision)
	if err != nil || len(rows) != 1 || rows[0].ID != owned.ID || rows[0].State != models.MessageExpiryStateDeleting ||
		rows[0].LeaseToken == nil || *rows[0].LeaseToken != originalToken || rows[0].LeaseUntil == nil || !rows[0].LeaseUntil.After(*before.LeaseUntil) {
		t.Fatalf("scoped authorization should refresh only the still-owned timer: rows=%v err=%v", rows, err)
	}
	update(`UPDATE channels SET policy_revision = nextval('channels_policy_revision_seq') WHERE id = $1`, policy.ID)
	replacement := mustReadCleanupPolicy(t, db, policy.GuildID, policy.ChannelID)
	if replacement.PolicyRevision == policy.PolicyRevision || replacement.ConfigGeneration != policy.ConfigGeneration {
		t.Fatalf("fixture must change only policy identity: before=%+v after=%+v", policy, replacement)
	}
	if rows, err := db.AuthorizeClaimedTimerMessageExpiriesForDelete(ctx, preflight, policy.PolicyRevision); err != nil || len(rows) != 0 {
		t.Fatalf("superseded same-generation policy authorized rows=%d err=%v", len(rows), err)
	}
	update(`UPDATE channels SET config_generation = config_generation + 1 WHERE id = $1`, policy.ID)
	if rows, err := db.AuthorizeClaimedTimerMessageExpiriesForDelete(ctx, preflight, replacement.PolicyRevision); err != nil || len(rows) != 0 {
		t.Fatalf("stale-generation timer authorized rows=%d err=%v", len(rows), err)
	}

	if released, err := db.ReleaseClaimedMessageExpiries([]*models.MessageExpiry{owned, retokened}, 0, "dispatch rejected"); err != nil || released != 1 {
		t.Fatalf("release must touch only the still-owned rejected row: affected=%d err=%v", released, err)
	}
	stored := queryMessageExpiryByMessageID(t, db.db, retokened.MessageID)
	if stored == nil || stored.State != models.MessageExpiryStateDeleting || stored.LeaseToken == nil || *stored.LeaseToken != "new-owner" {
		t.Fatalf("dispatch and release disturbed the new owner: %+v", stored)
	}
	stored = queryMessageExpiryByMessageID(t, db.db, owned.MessageID)
	if stored == nil || stored.State != models.MessageExpiryStatePending || stored.LeaseToken != nil {
		t.Fatalf("dispatch release must retain the still-owned expiry pending: %+v", stored)
	}
}

func TestReleaseClaimedMessageExpiries(t *testing.T) {
	t.Run("returns claimed rows to pending with retry delay and error", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "release-success")

		claimed := claimSingleMessageExpiry(t, db, "worker-release")
		before := queryDatabaseClock(t, db.db)
		affected, err := db.ReleaseClaimedMessageExpiries([]*models.MessageExpiry{claimed}, 2*time.Second, "rate limited")
		if err != nil {
			t.Fatalf("ReleaseClaimedMessageExpiries returned error: %v", err)
		}
		if affected != 1 {
			t.Fatalf("expected 1 released row, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "release-success")
		if stored == nil {
			t.Fatal("expected released row to remain in queue")
		}
		if stored.State != models.MessageExpiryStatePending {
			t.Fatalf("expected released row to be pending, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil {
			t.Fatalf("expected release to clear lease fields, got %+v", stored)
		}
		if stored.LastError == nil || *stored.LastError != "rate limited" {
			t.Fatalf("expected release to store last error, got %+v", stored)
		}
		after := queryDatabaseClock(t, db.db)
		assertTimeBetween(t, stored.AvailableAt, before.Add(2*time.Second), after.Add(3*time.Second))
	})

	t.Run("returns authorized deleting rows to pending with retry delay and error", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "release-deleting")

		claimed := claimSingleMessageExpiry(t, db, "worker-release")
		authorized := authorizeSingleMessageExpiryForDelete(t, db, claimed)
		before := queryDatabaseClock(t, db.db)
		affected, err := db.ReleaseClaimedMessageExpiries([]*models.MessageExpiry{authorized}, 3*time.Second, "temporary delete failure")
		if err != nil {
			t.Fatalf("ReleaseClaimedMessageExpiries returned error: %v", err)
		}
		if affected != 1 {
			t.Fatalf("expected 1 released deleting row, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "release-deleting")
		if stored == nil {
			t.Fatal("expected released deleting row to remain in queue")
		}
		if stored.State != models.MessageExpiryStatePending {
			t.Fatalf("expected released deleting row to be pending, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil {
			t.Fatalf("expected deleting release to clear lease fields, got %+v", stored)
		}
		if stored.LastError == nil || *stored.LastError != "temporary delete failure" {
			t.Fatalf("expected deleting release to store last error, got %+v", stored)
		}
		after := queryDatabaseClock(t, db.db)
		assertTimeBetween(t, stored.AvailableAt, before.Add(3*time.Second), after.Add(4*time.Second))
	})

	t.Run("lease token mismatch affects zero rows", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "release-mismatch")

		claimed := claimSingleMessageExpiry(t, db, "worker-release")
		staleToken := "stale-token"
		staleClaim := *claimed
		staleClaim.LeaseToken = &staleToken

		affected, err := db.ReleaseClaimedMessageExpiries([]*models.MessageExpiry{&staleClaim}, time.Second, "retry later")
		if err != nil {
			t.Fatalf("ReleaseClaimedMessageExpiries returned error: %v", err)
		}
		if affected != 0 {
			t.Fatalf("expected 0 released rows for stale token, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "release-mismatch")
		if stored == nil || stored.State != models.MessageExpiryStateLeased {
			t.Fatalf("expected row to remain leased after stale release, got %+v", stored)
		}
	})
}

func TestMarkClaimedMessageExpiriesFailed(t *testing.T) {
	t.Run("marks leased rows failed", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "failed-claim")

		claimed := claimSingleMessageExpiry(t, db, "worker-fail")
		affected, err := db.MarkClaimedMessageExpiriesFailed([]*models.MessageExpiry{claimed}, "missing permissions")
		if err != nil {
			t.Fatalf("MarkClaimedMessageExpiriesFailed returned error: %v", err)
		}
		if affected != 1 {
			t.Fatalf("expected 1 failed row, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "failed-claim")
		if stored == nil {
			t.Fatal("expected failed row to remain stored")
		}
		if stored.State != models.MessageExpiryStateFailed {
			t.Fatalf("expected state=failed, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil {
			t.Fatalf("expected fail path to clear lease fields, got %+v", stored)
		}
		if stored.LastError == nil || *stored.LastError != "missing permissions" {
			t.Fatalf("expected fail path to retain last error, got %+v", stored)
		}
	})

	t.Run("marks authorized deleting rows failed", func(t *testing.T) {
		db := newTestDatabase(t)
		seedDueMessageExpiry(t, db.db, "failed-deleting")

		claimed := claimSingleMessageExpiry(t, db, "worker-fail")
		authorized := authorizeSingleMessageExpiryForDelete(t, db, claimed)
		affected, err := db.MarkClaimedMessageExpiriesFailed([]*models.MessageExpiry{authorized}, "discord delete permanently failed")
		if err != nil {
			t.Fatalf("MarkClaimedMessageExpiriesFailed returned error: %v", err)
		}
		if affected != 1 {
			t.Fatalf("expected 1 failed deleting row, got %d", affected)
		}

		stored := queryMessageExpiryByMessageID(t, db.db, "failed-deleting")
		if stored == nil {
			t.Fatal("expected failed deleting row to remain stored")
		}
		if stored.State != models.MessageExpiryStateFailed {
			t.Fatalf("expected deleting row state=failed, got %+v", stored)
		}
		if stored.LeaseToken != nil || stored.LeaseUntil != nil || stored.WorkerID != nil {
			t.Fatalf("expected deleting fail path to clear lease fields, got %+v", stored)
		}
		if stored.LastError == nil || *stored.LastError != "discord delete permanently failed" {
			t.Fatalf("expected deleting fail path to retain last error, got %+v", stored)
		}
	})
}

func TestClaimedMessageExpiryWritesIgnoreAStaleLeaseToken(t *testing.T) {
	release := func(db *Database, expiries []*models.MessageExpiry) (int64, error) {
		return db.ReleaseClaimedMessageExpiries(expiries, time.Second, "retry later")
	}
	markFailed := func(db *Database, expiries []*models.MessageExpiry) (int64, error) {
		return db.MarkClaimedMessageExpiriesFailed(expiries, "missing permissions")
	}
	for _, tc := range []struct {
		name      string
		wantState string
		write     func(*Database, []*models.MessageExpiry) (int64, error)
	}{
		{name: "release leaves the deleting row", wantState: models.MessageExpiryStateDeleting, write: release},
		{name: "mark failed leaves the leased row", wantState: models.MessageExpiryStateLeased, write: markFailed},
		{name: "mark failed leaves the deleting row", wantState: models.MessageExpiryStateDeleting, write: markFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := newTestDatabase(t)
			const messageID = "stale-lease"
			seedDueMessageExpiry(t, db.db, messageID)
			claimed := claimSingleMessageExpiry(t, db, "worker-a")
			if tc.wantState == models.MessageExpiryStateDeleting {
				claimed = authorizeSingleMessageExpiryForDelete(t, db, claimed)
			}
			stale := *claimed
			stale.LeaseToken = stringPtr("stale-token")

			if affected, err := tc.write(db, []*models.MessageExpiry{&stale}); err != nil || affected != 0 {
				t.Fatalf("expected stale lease token to affect no rows, got %d: %v", affected, err)
			}
			stored := queryMessageExpiryByMessageID(t, db.db, messageID)
			if stored == nil || stored.State != tc.wantState || !stringPtrsEqual(stored.LeaseToken, claimed.LeaseToken) ||
				!timePtrsEqual(stored.LeaseUntil, claimed.LeaseUntil) || !stringPtrsEqual(stored.WorkerID, claimed.WorkerID) || stored.LastError != nil {
				t.Fatalf("expected the %s row to keep its lease and no error, got %+v", tc.wantState, stored)
			}
		})
	}
}

func TestInvalidateMessageExpiriesForChannel(t *testing.T) {
	db := newTestDatabase(t)
	now := time.Now().Add(-1 * time.Minute)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "invalidate-pending-1",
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
		MessageID:        "invalidate-pending-2",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})
	leaseToken := "active-lease"
	workerID := "worker-active"
	leaseUntil := time.Now().Add(10 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "invalidate-leased",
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
	deletingToken := "active-deleting"
	deletingWorker := "worker-deleting"
	deletingLeaseUntil := time.Now().Add(10 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "invalidate-deleting",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		Attempts:         2,
		State:            models.MessageExpiryStateDeleting,
		LeaseToken:       &deletingToken,
		LeaseUntil:       &deletingLeaseUntil,
		WorkerID:         &deletingWorker,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "invalidate-notice",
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
		MessageID:        "invalidate-other-channel",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})

	affected, err := db.InvalidateMessageExpiriesForChannel("guild-1", "channel-1")
	if err != nil {
		t.Fatalf("InvalidateMessageExpiriesForChannel returned error: %v", err)
	}
	if affected != 4 {
		t.Fatalf("expected 4 invalidated queued rows, got %d", affected)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "invalidate-pending-1"); row != nil {
		t.Fatalf("expected pending row 1 to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "invalidate-pending-2"); row != nil {
		t.Fatalf("expected pending row 2 to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "invalidate-leased"); row != nil {
		t.Fatalf("expected leased row to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "invalidate-deleting"); row != nil {
		t.Fatalf("expected deleting row to be deleted, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "invalidate-notice"); row == nil || row.Source != models.MessageExpirySourceMusicURLNotice {
		t.Fatalf("expected music URL notice row to remain queued after timer invalidation, got %+v", row)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "invalidate-other-channel"); row == nil || row.State != models.MessageExpiryStatePending {
		t.Fatalf("expected other channel row to remain pending, got %+v", row)
	}
}

func TestRecomputePendingMessageExpiriesForChannel(t *testing.T) {
	db := newTestDatabase(t)
	createdA := time.Date(2026, time.March, 13, 12, 0, 0, 0, time.UTC)
	createdB := createdA.Add(30 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "recompute-pending-a",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdA,
		ExpiresAt:        createdA.Add(10 * time.Minute),
		AvailableAt:      createdA.Add(10 * time.Minute),
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "recompute-pending-b",
		Source:           models.MessageExpirySourceBotFollowup,
		CreatedAt:        createdB,
		ExpiresAt:        createdB.Add(10 * time.Minute),
		AvailableAt:      createdB.Add(10 * time.Minute),
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})
	leaseToken := "lease-keep"
	workerID := "worker-keep"
	leaseUntil := time.Now().Add(10 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "recompute-leased",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdA,
		ExpiresAt:        createdA.Add(10 * time.Minute),
		AvailableAt:      createdA.Add(10 * time.Minute),
		ConfigGeneration: 1,
		Attempts:         1,
		State:            models.MessageExpiryStateLeased,
		LeaseToken:       &leaseToken,
		LeaseUntil:       &leaseUntil,
		WorkerID:         &workerID,
	})
	recomputeNoticeExpiresAt := createdA.Add(2 * time.Minute)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "recompute-notice",
		Source:           models.MessageExpirySourceMusicURLNotice,
		CreatedAt:        createdA,
		ExpiresAt:        recomputeNoticeExpiresAt,
		AvailableAt:      recomputeNoticeExpiresAt,
		ConfigGeneration: 0,
		State:            models.MessageExpiryStatePending,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-2",
		MessageID:        "recompute-other-channel",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdA,
		ExpiresAt:        createdA.Add(10 * time.Minute),
		AvailableAt:      createdA.Add(10 * time.Minute),
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})

	affected, err := db.RecomputePendingMessageExpiriesForChannel("guild-1", "channel-1", 5*time.Minute, 9)
	if err != nil {
		t.Fatalf("RecomputePendingMessageExpiriesForChannel returned error: %v", err)
	}
	if affected != 2 {
		t.Fatalf("expected 2 recomputed pending rows, got %d", affected)
	}

	rowA := queryMessageExpiryByMessageID(t, db.db, "recompute-pending-a")
	if rowA == nil {
		t.Fatal("expected recomputed pending row a to exist")
	}
	if !rowA.ExpiresAt.Equal(createdA.Add(5*time.Minute)) || !rowA.AvailableAt.Equal(createdA.Add(5*time.Minute)) {
		t.Fatalf("expected recomputed pending row a to use created_at + 5m, got %+v", rowA)
	}
	if rowA.ConfigGeneration != 9 {
		t.Fatalf("expected recomputed pending row a generation 9, got %+v", rowA)
	}

	rowB := queryMessageExpiryByMessageID(t, db.db, "recompute-pending-b")
	if rowB == nil {
		t.Fatal("expected recomputed pending row b to exist")
	}
	if !rowB.ExpiresAt.Equal(createdB.Add(5*time.Minute)) || !rowB.AvailableAt.Equal(createdB.Add(5*time.Minute)) {
		t.Fatalf("expected recomputed pending row b to use created_at + 5m, got %+v", rowB)
	}
	if rowB.ConfigGeneration != 9 {
		t.Fatalf("expected recomputed pending row b generation 9, got %+v", rowB)
	}

	leased := queryMessageExpiryByMessageID(t, db.db, "recompute-leased")
	if leased == nil || leased.State != models.MessageExpiryStateLeased || leased.ConfigGeneration != 1 {
		t.Fatalf("expected leased row to remain untouched, got %+v", leased)
	}
	notice := queryMessageExpiryByMessageID(t, db.db, "recompute-notice")
	if notice == nil || !notice.ExpiresAt.Equal(recomputeNoticeExpiresAt) || notice.ConfigGeneration != 0 {
		t.Fatalf("expected music URL notice row to remain untouched, got %+v", notice)
	}
	other := queryMessageExpiryByMessageID(t, db.db, "recompute-other-channel")
	if other == nil || other.ConfigGeneration != 1 {
		t.Fatalf("expected other channel row to remain untouched, got %+v", other)
	}
}

func TestRequeueMessageExpiriesForChannel(t *testing.T) {
	db := newTestDatabase(t)
	createdA := time.Date(2026, time.March, 13, 12, 0, 0, 0, time.UTC)
	createdB := createdA.Add(30 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "requeue-pending-a",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdA,
		ExpiresAt:        createdA.Add(10 * time.Minute),
		AvailableAt:      createdA.Add(10 * time.Minute),
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})
	leaseToken := "lease-requeue"
	workerID := "worker-requeue"
	leaseUntil := time.Now().Add(10 * time.Second)
	claimedID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "requeue-leased",
		Source:           models.MessageExpirySourceBotFollowup,
		CreatedAt:        createdB,
		ExpiresAt:        createdB.Add(10 * time.Minute),
		AvailableAt:      createdB.Add(10 * time.Minute),
		ConfigGeneration: 1,
		Attempts:         2,
		State:            models.MessageExpiryStateLeased,
		LeaseToken:       &leaseToken,
		LeaseUntil:       &leaseUntil,
		WorkerID:         &workerID,
	})
	deletingToken := "lease-deleting"
	deletingWorker := "worker-deleting"
	deletingLeaseUntil := time.Now().Add(15 * time.Second)
	deletingID := insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "requeue-deleting",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdB.Add(30 * time.Second),
		ExpiresAt:        createdB.Add(11 * time.Minute),
		AvailableAt:      createdB.Add(11 * time.Minute),
		ConfigGeneration: 1,
		Attempts:         3,
		State:            models.MessageExpiryStateDeleting,
		LeaseToken:       &deletingToken,
		LeaseUntil:       &deletingLeaseUntil,
		WorkerID:         &deletingWorker,
	})
	requeueNoticeExpiresAt := createdA.Add(2 * time.Minute)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "requeue-notice",
		Source:           models.MessageExpirySourceMusicURLNotice,
		CreatedAt:        createdA,
		ExpiresAt:        requeueNoticeExpiresAt,
		AvailableAt:      requeueNoticeExpiresAt,
		ConfigGeneration: 0,
		State:            models.MessageExpiryStatePending,
	})
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-2",
		MessageID:        "requeue-other-channel",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdA,
		ExpiresAt:        createdA.Add(10 * time.Minute),
		AvailableAt:      createdA.Add(10 * time.Minute),
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})

	affected, err := db.RequeueMessageExpiriesForChannel("guild-1", "channel-1", 5*time.Minute, 9)
	if err != nil {
		t.Fatalf("RequeueMessageExpiriesForChannel returned error: %v", err)
	}
	if affected != 3 {
		t.Fatalf("expected 3 requeued rows, got %d", affected)
	}

	rowA := queryMessageExpiryByMessageID(t, db.db, "requeue-pending-a")
	if rowA == nil {
		t.Fatal("expected requeued pending row a to exist")
	}
	if !rowA.ExpiresAt.Equal(createdA.Add(5*time.Minute)) || !rowA.AvailableAt.Equal(createdA.Add(5*time.Minute)) {
		t.Fatalf("expected requeued pending row a to use created_at + 5m, got %+v", rowA)
	}
	if rowA.ConfigGeneration != 9 || rowA.State != models.MessageExpiryStatePending {
		t.Fatalf("expected requeued pending row a generation/state to update, got %+v", rowA)
	}

	leased := queryMessageExpiryByMessageID(t, db.db, "requeue-leased")
	if leased == nil {
		t.Fatal("expected requeued leased row to exist")
	}
	if !leased.ExpiresAt.Equal(createdB.Add(5*time.Minute)) || !leased.AvailableAt.Equal(createdB.Add(5*time.Minute)) {
		t.Fatalf("expected requeued leased row to use created_at + 5m, got %+v", leased)
	}
	if leased.ConfigGeneration != 9 || leased.State != models.MessageExpiryStatePending {
		t.Fatalf("expected requeued leased row generation/state to update, got %+v", leased)
	}
	if leased.LeaseToken != nil || leased.LeaseUntil != nil || leased.WorkerID != nil {
		t.Fatalf("expected requeued leased row to clear lease fields, got %+v", leased)
	}
	if leased.Attempts != 0 {
		t.Fatalf("expected requeued leased row attempts to reset, got %+v", leased)
	}

	deleting := queryMessageExpiryByMessageID(t, db.db, "requeue-deleting")
	if deleting == nil {
		t.Fatal("expected deleting row to exist")
	}
	if deleting.State != models.MessageExpiryStatePending || deleting.ConfigGeneration != 9 {
		t.Fatalf("expected deleting row to be safely requeued, got %+v", deleting)
	}
	if !deleting.ExpiresAt.Equal(deleting.CreatedAt.Add(5*time.Minute)) || !deleting.AvailableAt.Equal(deleting.CreatedAt.Add(5*time.Minute)) {
		t.Fatalf("expected requeued deleting row to use created_at + 5m, got %+v", deleting)
	}
	if deleting.LeaseToken != nil || deleting.LeaseUntil != nil || deleting.WorkerID != nil {
		t.Fatalf("expected requeued deleting row to clear stale delete lease fields, got %+v", deleting)
	}
	if deleting.Attempts != 0 || deleting.LastError != nil {
		t.Fatalf("expected requeued deleting row to reset retry metadata, got %+v", deleting)
	}

	deleted, err := db.DeleteClaimedMessageExpiries([]*models.MessageExpiry{{ID: claimedID, LeaseToken: &leaseToken}})
	if err != nil {
		t.Fatalf("DeleteClaimedMessageExpiries returned error: %v", err)
	}
	if deleted != 0 {
		t.Fatalf("expected stale pre-requeue lease token delete to affect 0 rows, got %d", deleted)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "requeue-leased"); row == nil || row.State != models.MessageExpiryStatePending {
		t.Fatalf("expected requeued leased row to remain pending after stale delete attempt, got %+v", row)
	}

	deleted, err = db.DeleteClaimedMessageExpiries([]*models.MessageExpiry{{ID: deletingID, LeaseToken: &deletingToken}})
	if err != nil {
		t.Fatalf("DeleteClaimedMessageExpiries returned error: %v", err)
	}
	if deleted != 0 {
		t.Fatalf("expected stale deleting lease token delete to affect 0 rows after requeue, got %d", deleted)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "requeue-deleting"); row == nil || row.State != models.MessageExpiryStatePending {
		t.Fatalf("expected requeued deleting row to remain pending after stale delete attempt, got %+v", row)
	}

	released, err := db.ReleaseClaimedMessageExpiries([]*models.MessageExpiry{{ID: deletingID, LeaseToken: &deletingToken}}, time.Second, "stale delete retry")
	if err != nil {
		t.Fatalf("ReleaseClaimedMessageExpiries returned error: %v", err)
	}
	if released != 0 {
		t.Fatalf("expected stale deleting lease token release to affect 0 rows after requeue, got %d", released)
	}
	if row := queryMessageExpiryByMessageID(t, db.db, "requeue-deleting"); row == nil || row.State != models.MessageExpiryStatePending || row.LastError != nil {
		t.Fatalf("expected requeued deleting row to remain unchanged after stale release attempt, got %+v", row)
	}

	notice := queryMessageExpiryByMessageID(t, db.db, "requeue-notice")
	if notice == nil || !notice.ExpiresAt.Equal(requeueNoticeExpiresAt) || notice.ConfigGeneration != 0 {
		t.Fatalf("expected music URL notice row to remain untouched by timer requeue, got %+v", notice)
	}

	other := queryMessageExpiryByMessageID(t, db.db, "requeue-other-channel")
	if other == nil || other.ConfigGeneration != 1 {
		t.Fatalf("expected other channel row to remain untouched, got %+v", other)
	}
}

func TestReapExpiredMessageExpiryLeases(t *testing.T) {
	db := newTestDatabase(t)
	now := time.Now().Add(-1 * time.Minute)
	expiredToken := "expired-lease"
	expiredWorker := "worker-expired"
	expiredLeaseUntil := time.Now().Add(-5 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "reap-expired",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		Attempts:         1,
		State:            models.MessageExpiryStateLeased,
		LeaseToken:       &expiredToken,
		LeaseUntil:       &expiredLeaseUntil,
		WorkerID:         &expiredWorker,
	})
	activeToken := "active-lease"
	activeWorker := "worker-active"
	activeLeaseUntil := time.Now().Add(20 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "reap-active",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		Attempts:         1,
		State:            models.MessageExpiryStateLeased,
		LeaseToken:       &activeToken,
		LeaseUntil:       &activeLeaseUntil,
		WorkerID:         &activeWorker,
	})
	expiredDeletingToken := "expired-deleting"
	expiredDeletingWorker := "worker-expired-deleting"
	expiredDeletingLeaseUntil := time.Now().Add(-3 * time.Second)
	insertMessageExpiryRow(t, db.db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        "reap-expired-deleting",
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        now,
		ExpiresAt:        now,
		AvailableAt:      now,
		ConfigGeneration: 1,
		Attempts:         2,
		State:            models.MessageExpiryStateDeleting,
		LeaseToken:       &expiredDeletingToken,
		LeaseUntil:       &expiredDeletingLeaseUntil,
		WorkerID:         &expiredDeletingWorker,
	})

	before := time.Now()
	affected, err := db.ReapExpiredMessageExpiryLeases()
	if err != nil {
		t.Fatalf("ReapExpiredMessageExpiryLeases returned error: %v", err)
	}
	if affected != 2 {
		t.Fatalf("expected 2 reaped rows, got %d", affected)
	}

	expired := queryMessageExpiryByMessageID(t, db.db, "reap-expired")
	if expired == nil {
		t.Fatal("expected expired leased row to remain in queue")
	}
	if expired.State != models.MessageExpiryStatePending {
		t.Fatalf("expected expired leased row to return to pending, got %+v", expired)
	}
	if expired.LeaseToken != nil || expired.LeaseUntil != nil || expired.WorkerID != nil {
		t.Fatalf("expected reaper to clear lease fields, got %+v", expired)
	}
	assertTimeBetween(t, expired.AvailableAt, before.Add(-time.Second), time.Now().Add(time.Second))

	expiredDeleting := queryMessageExpiryByMessageID(t, db.db, "reap-expired-deleting")
	if expiredDeleting == nil {
		t.Fatal("expected expired deleting row to remain in queue")
	}
	if expiredDeleting.State != models.MessageExpiryStatePending {
		t.Fatalf("expected expired deleting row to return to pending, got %+v", expiredDeleting)
	}
	if expiredDeleting.LeaseToken != nil || expiredDeleting.LeaseUntil != nil || expiredDeleting.WorkerID != nil {
		t.Fatalf("expected expired deleting row to clear lease fields, got %+v", expiredDeleting)
	}

	active := queryMessageExpiryByMessageID(t, db.db, "reap-active")
	if active == nil || active.State != models.MessageExpiryStateLeased {
		t.Fatalf("expected active lease to remain leased, got %+v", active)
	}
}

func claimSingleMessageExpiry(t *testing.T, db *Database, workerID string) *models.MessageExpiry {
	t.Helper()

	claimed, err := db.ClaimDueMessageExpiries(workerID)
	if err != nil {
		t.Fatalf("ClaimDueMessageExpiries returned error: %v", err)
	}
	if len(claimed) != 1 {
		t.Fatalf("expected one claimed row, got %d", len(claimed))
	}

	return claimed[0]
}

func authorizeSingleMessageExpiryForDelete(t *testing.T, db *Database, claimed *models.MessageExpiry) *models.MessageExpiry {
	t.Helper()

	authorized, err := db.AuthorizeClaimedMessageExpiriesForDelete([]*models.MessageExpiry{claimed})
	if err != nil {
		t.Fatalf("AuthorizeClaimedMessageExpiriesForDelete returned error: %v", err)
	}
	if len(authorized) != 1 {
		t.Fatalf("expected one authorized row, got %d", len(authorized))
	}

	return authorized[0]
}

func seedDueMessageExpiry(t *testing.T, db *sql.DB, messageID string) int64 {
	t.Helper()

	createdAt := queryDatabaseClock(t, db).Add(-10 * time.Minute)
	expiresAt := createdAt.Add(10 * time.Minute)
	if _, err := db.Exec(`
		INSERT INTO channels (guild_id, channel_id, enabled, option, interval, last_activity)
		VALUES ($1, $2, true, 'timer', 600, NULL)
		ON CONFLICT (guild_id, channel_id) DO NOTHING
	`, "guild-1", "channel-1"); err != nil {
		t.Fatalf("failed to seed timer channel for message expiry: %v", err)
	}

	return insertMessageExpiryRow(t, db, &models.MessageExpiry{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		MessageID:        messageID,
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdAt,
		ExpiresAt:        expiresAt,
		AvailableAt:      expiresAt,
		ConfigGeneration: 1,
		State:            models.MessageExpiryStatePending,
	})
}

func insertMessageExpiryRow(t *testing.T, db *sql.DB, expiry *models.MessageExpiry) int64 {
	t.Helper()

	if expiry == nil {
		t.Fatal("expected message expiry seed data")
	}
	if expiry.State == "" {
		expiry.State = models.MessageExpiryStatePending
	}
	if expiry.Source == "" {
		expiry.Source = models.MessageExpirySourceUserMessage
	}

	var id int64
	if err := db.QueryRow(`
		INSERT INTO message_expiries (
			guild_id,
			channel_id,
			message_id,
			source,
			created_at,
			expires_at,
			available_at,
			config_generation,
			attempts,
			state,
			lease_token,
			lease_until,
			worker_id,
			last_error
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
		RETURNING id
	`, expiry.GuildID, expiry.ChannelID, expiry.MessageID, expiry.Source, expiry.CreatedAt, expiry.ExpiresAt, expiry.AvailableAt, expiry.ConfigGeneration, expiry.Attempts, expiry.State, expiry.LeaseToken, expiry.LeaseUntil, expiry.WorkerID, expiry.LastError).Scan(&id); err != nil {
		t.Fatalf("failed to insert message expiry row: %v", err)
	}

	return id
}

func queryMessageExpiryByMessageID(t *testing.T, db *sql.DB, messageID string) *models.MessageExpiry {
	t.Helper()

	row := db.QueryRow(`
		SELECT id, guild_id, channel_id, message_id, source, created_at, expires_at, available_at, config_generation, attempts, state, lease_token, lease_until, worker_id, last_error, inserted_at, updated_at
		FROM message_expiries
		WHERE message_id = $1
	`, messageID)

	expiry := &models.MessageExpiry{}
	if err := scanMessageExpiry(row, expiry); err != nil {
		if err == sql.ErrNoRows {
			return nil
		}
		t.Fatalf("failed to query message expiry row %q: %v", messageID, err)
	}

	return expiry
}

func queryNextPendingMessageExpiryDueAt(t *testing.T, db *Database) *time.Time {
	t.Helper()

	dueAt, err := db.NextPendingMessageExpiryDueAt(t.Context())
	if err != nil {
		t.Fatalf("failed to query next pending message expiry due time: %v", err)
	}
	return dueAt
}
