package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"poolbot/internal/models"
)

func TestLoadPersistentDataTimerUsesExpiryWorkerOnly(t *testing.T) {
	channel := &discordChannel{ID: "channel-2", GuildID: "guild-1", Name: "timer-room"}

	lookupCalls := 0
	recoveryCalls := 0

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:   channel.GuildID,
			ChannelID: channel.ID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  600,
		}}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		lookupCalls++
		return nil, fmt.Errorf("unexpected timer channel lookup: %s", channelID)
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		lookupCalls++
		return nil, fmt.Errorf("unexpected timer API lookup: %s", channelID)
	}
	b.afterConditionalCleanupTaskSetFn = func(taskKey string, _ *CleanupTask) {
		t.Errorf("timer startup should not register a cleanup runtime for %s", taskKey)
	}
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, _ int, _ *time.Time) {
		t.Fatalf("timer startup should not schedule inactive restore for %s/%s", guildID, channelID)
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		recoveryCalls++
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected timer recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer recovery launch, got %v", firstSweepDelay)
		}
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	b.cleanupTasksMux.RLock()
	_, exists := b.cleanupTasks[channel.GuildID+":"+channel.ID]
	b.cleanupTasksMux.RUnlock()
	if exists {
		t.Fatal("timer startup should not leave a Discord sweep task registered")
	}
	if lookupCalls != 0 {
		t.Fatalf("expected timer startup to avoid channel lookup, got %d lookups", lookupCalls)
	}
	if recoveryCalls != 1 {
		t.Fatalf("expected timer startup to schedule 1 queue recovery, got %d", recoveryCalls)
	}
}

func TestBackfillMissingTimerMessageExpiriesInsertsVisibleMessages(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	recentUserTime := now.Add(-2 * time.Minute)
	recentBotTime := now.Add(-3 * time.Minute)
	oldUserTime := now.Add(-11 * time.Minute)
	recentUserID := snowflakeID(recentUserTime)
	recentBotID := snowflakeID(recentBotTime)
	oldUserID := snowflakeID(oldUserTime)
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-1", Username: "poolbot"}}}})
	b.cleanupNowFn = func() time.Time { return now }
	fetchCalls := 0
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected backfill channel %s", channelID)
		}
		if beforeID != "" {
			return nil, fmt.Errorf("expected backfill to stop before pagination continues, got beforeID=%s", beforeID)
		}
		return []*discordMessage{
			{ID: recentUserID, ChannelID: channelID, Author: &discordUser{ID: "user-1"}},
			{ID: recentBotID, ChannelID: channelID, Author: &discordUser{ID: "bot-1", Bot: true}},
			{ID: oldUserID, ChannelID: channelID, Author: &discordUser{ID: "user-2"}},
		}, nil
	}
	insertedMessageIDs := make([]string, 0, 2)
	deletedMessageIDs := make([]string, 0, 1)
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		if expiry == nil {
			t.Fatal("expected backfill expiry payload")
		}
		if expectedInterval != 600 {
			t.Fatalf("expected guarded insert interval 600, got %d", expectedInterval)
		}
		if expectedConfigGeneration != configGeneration {
			t.Fatalf("expected guarded insert generation %d, got %d", configGeneration, expectedConfigGeneration)
		}
		if expiry.GuildID != "guild-1" || expiry.ChannelID != "channel-1" {
			t.Fatalf("unexpected backfill expiry identity: %+v", expiry)
		}
		var expectedSource string
		var expectedCreatedAt time.Time
		switch expiry.MessageID {
		case recentUserID:
			expectedSource = models.MessageExpirySourceUserMessage
			expectedCreatedAt = normalizeTimestamp(recentUserTime)
		case recentBotID:
			expectedSource = models.MessageExpirySourceBotFollowup
			expectedCreatedAt = normalizeTimestamp(recentBotTime)
		case oldUserID:
			expectedSource = models.MessageExpirySourceUserMessage
			expectedCreatedAt = normalizeTimestamp(oldUserTime)
		default:
			t.Fatalf("unexpected backfill message ID %s", expiry.MessageID)
		}
		if expiry.Source != expectedSource {
			t.Fatalf("expected backfill source %q for message %s, got %+v", expectedSource, expiry.MessageID, expiry)
		}
		if !expiry.CreatedAt.Equal(expectedCreatedAt) {
			t.Fatalf("expected created_at %v, got %+v", expectedCreatedAt, expiry)
		}
		expectedExpiresAt := expectedCreatedAt.Add(10 * time.Minute)
		if !expiry.ExpiresAt.Equal(expectedExpiresAt) || !expiry.AvailableAt.Equal(expectedExpiresAt) {
			t.Fatalf("expected expiry/availability at %v, got %+v", expectedExpiresAt, expiry)
		}
		if expiry.ConfigGeneration != configGeneration {
			t.Fatalf("expected config generation %d, got %d", configGeneration, expiry.ConfigGeneration)
		}
		insertedMessageIDs = append(insertedMessageIDs, expiry.MessageID)
		return true, nil
	}
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("backfill should stop at the first expired page entry without sleeping")
		return false
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 startup backfill page fetch, got %d", fetchCalls)
	}
	if len(insertedMessageIDs) != 2 {
		t.Fatalf("expected 2 missing-row inserts for non-expired visible messages, got %d", len(insertedMessageIDs))
	}
	if insertedMessageIDs[0] != recentUserID || insertedMessageIDs[1] != recentBotID {
		t.Fatalf("expected backfill inserts [%s %s], got %v", recentUserID, recentBotID, insertedMessageIDs)
	}
	if len(deletedMessageIDs) != 1 || deletedMessageIDs[0] != oldUserID {
		t.Fatalf("expected overdue backfill delete [%s], got %v", oldUserID, deletedMessageIDs)
	}
}

func TestBackfillMissingTimerMessageExpiriesKeepsOtherBotsAsUserMessages(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	otherBotTime := now.Add(-2 * time.Minute)
	otherBotID := snowflakeID(otherBotTime)
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-1", Username: "poolbot"}}}})
	b.cleanupNowFn = func() time.Time { return now }
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		if channelID != "channel-1" || beforeID != "" {
			return nil, fmt.Errorf("unexpected backfill fetch args: channel=%s beforeID=%s", channelID, beforeID)
		}
		return []*discordMessage{{ID: otherBotID, ChannelID: channelID, Author: &discordUser{ID: "other-bot", Bot: true}}}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		if expiry == nil {
			t.Fatal("expected backfill expiry payload")
		}
		if expiry.Source != models.MessageExpirySourceUserMessage {
			t.Fatalf("expected non-self bot message to remain user_message, got %+v", expiry)
		}
		if expectedInterval != 600 || expectedConfigGeneration != configGeneration {
			t.Fatalf("unexpected guarded insert args: interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("single-page backfill should not sleep")
		return false
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
}

func TestBackfilledMessageExpirySourceTreatsBotMessageAsUserWhenSessionUnavailable(t *testing.T) {
	b := newTestBot()

	message := &discordMessage{
		ID:        snowflakeID(time.Date(2026, time.March, 28, 11, 58, 0, 0, time.UTC)),
		ChannelID: "channel-1",
		Author:    &discordUser{ID: "bot-1", Bot: true},
	}
	source := models.MessageExpirySourceUserMessage
	if hasMessageAuthor(message) && messageAuthorIsBot(message) {
		if selfUserID := b.ownedBotUserID(); selfUserID != "" && messageAuthorID(message) == selfUserID {
			source = models.MessageExpirySourceBotFollowup
		}
	}

	if source != models.MessageExpirySourceUserMessage {
		t.Fatalf("expected bot-authored backfill message to fall back to user_message when session is unavailable, got %q", source)
	}
}

func TestBackfillMissingTimerMessageExpiriesDeletesAlreadyExpiredMessages(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	expiredMessageTime := now.Add(-11 * time.Minute)
	expiredMessageID := snowflakeID(expiredMessageTime)
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	fetchCalls := 0
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected backfill channel %s", channelID)
		}
		if beforeID != "" {
			return nil, fmt.Errorf("expected expired recovery to stay on first page, got beforeID=%s", beforeID)
		}
		return []*discordMessage{{ID: expiredMessageID, ChannelID: channelID, Author: &discordUser{ID: "user-1"}}}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		t.Fatal("expired recovery should delete overdue messages instead of enqueueing them")
		return false, nil
	}
	deletedMessageIDs := make([]string, 0, 1)
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("expired recovery should not sleep")
		return false
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 startup backfill page fetch, got %d", fetchCalls)
	}
	if len(deletedMessageIDs) != 1 || deletedMessageIDs[0] != expiredMessageID {
		t.Fatalf("expected 1 overdue delete for already-expired message, got %v", deletedMessageIDs)
	}
}

func TestBackfillMissingTimerMessageExpiriesUsesGenericFetchErrorContext(t *testing.T) {
	lookupErr := stdErrors.New("temporary discord fetch error")
	b := newTestBot()
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		if channelID != "channel-1" || beforeID != "" {
			return nil, fmt.Errorf("unexpected backfill fetch args: channel=%s beforeID=%s", channelID, beforeID)
		}
		return nil, lookupErr
	}

	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: 7,
	}
	err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true)
	if !stdErrors.Is(err, lookupErr) {
		t.Fatalf("expected wrapped fetch error %v, got %v", lookupErr, err)
	}
	if !strings.Contains(err.Error(), "failed to fetch timer channel messages while scanning existing timer messages") {
		t.Fatalf("expected generic scan fetch context, got %v", err)
	}
	if strings.Contains(err.Error(), "timer enable reconciliation") {
		t.Fatalf("expected fetch error context not to claim timer enable reconciliation, got %v", err)
	}
}

func TestBackfillMissingTimerMessageExpiriesAbortsOverdueDeletesWhenConfigRecheckFails(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	lookupErr := stdErrors.New("temporary db error")
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	overdueMessages := []*discordMessage{
		{ID: snowflakeID(now.Add(-11 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-1"}},
		{ID: snowflakeID(now.Add(-12 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-2"}},
		{ID: snowflakeID(now.Add(-13 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-3"}},
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		if channelID != "channel-1" || beforeID != "" {
			return nil, fmt.Errorf("unexpected backfill fetch args: channel=%s beforeID=%s", channelID, beforeID)
		}
		return overdueMessages, nil
	}
	lookupCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		return nil, lookupErr
	}
	deletedMessageIDs := make([]string, 0, len(overdueMessages))
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("overdue delete guard failure should abort before any wait")
		return false
	}

	err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true)
	if !stdErrors.Is(err, lookupErr) {
		t.Fatalf("expected lookup error %v, got %v", lookupErr, err)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected 1 config recheck attempt before overdue deletes, got %d", lookupCalls)
	}
	if len(deletedMessageIDs) != 0 {
		t.Fatalf("expected no overdue deletes after config recheck failure, got %v", deletedMessageIDs)
	}
}

func TestBackfillMissingTimerMessageExpiriesRechecksConfigBeforeAndAfterOverduePage(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	overdueMessages := []*discordMessage{
		{ID: snowflakeID(now.Add(-11 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-1"}},
		{ID: snowflakeID(now.Add(-12 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-2"}},
		{ID: snowflakeID(now.Add(-13 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-3"}},
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		if channelID != "channel-1" || beforeID != "" {
			return nil, fmt.Errorf("unexpected backfill fetch args: channel=%s beforeID=%s", channelID, beforeID)
		}
		return overdueMessages, nil
	}
	lookupCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	deletedMessageIDs := make([]string, 0, len(overdueMessages))
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected bulk delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageIDs...)
		return nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("single-page overdue delete should not wait")
		return false
	}

	err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true)
	if err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if lookupCalls < 2 {
		t.Fatalf("expected at least 2 config rechecks for the overdue delete page, got %d", lookupCalls)
	}
	if len(deletedMessageIDs) != len(overdueMessages) {
		t.Fatalf("expected %d overdue deletes, got %v", len(overdueMessages), deletedMessageIDs)
	}
	for i, message := range overdueMessages {
		if deletedMessageIDs[i] != message.ID {
			t.Fatalf("expected overdue delete %s at index %d, got %v", message.ID, i, deletedMessageIDs)
		}
	}
}

func TestDeleteOverdueTimerMessagesForConfigUsesDetailedBatchDeleteForOverdueTail(t *testing.T) {
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	recentID := snowflakeID(now.Add(-2 * time.Minute))
	overdueID1 := snowflakeID(now.Add(-11 * time.Minute))
	overdueID2 := snowflakeID(now.Add(-12 * time.Minute))
	messages := []*discordMessage{
		{ID: recentID, ChannelID: "channel-1", Author: &discordUser{ID: "user-recent"}},
		{ID: overdueID1, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-1"}},
		{ID: overdueID2, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-2"}},
	}

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != config.GuildID || channelID != config.ChannelID {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	detailedCalls := 0
	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		detailedCalls++
		if channelID != "channel-1" {
			t.Fatalf("unexpected batch delete channel %s", channelID)
		}
		if len(messageIDs) != 2 || messageIDs[0] != overdueID1 || messageIDs[1] != overdueID2 {
			t.Fatalf("expected overdue tail [%s %s], got %v", overdueID1, overdueID2, messageIDs)
		}
		return []messageDeleteResult{{messageID: overdueID1, outcome: messageDeleteOutcomeDeleted}, {messageID: overdueID2, outcome: messageDeleteOutcomeDeleted}}
	}
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		t.Fatalf("expected overdue deletes to go through detailed batch helper, got single delete for %s/%s", channelID, messageID)
		return nil
	}

	if err := b.deleteOverdueTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, messages, overdueID1, 600, configGeneration); err != nil {
		t.Fatalf("deleteOverdueTimerMessagesForConfig returned error: %v", err)
	}
	if detailedCalls != 1 {
		t.Fatalf("expected exactly one detailed batch delete call, got %d", detailedCalls)
	}
}

func TestDeleteOverdueTimerMessagesForConfigPrefersTargetAwareDetailedBatchDelete(t *testing.T) {
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	overdueID1 := snowflakeID(now.Add(-11 * time.Minute))
	overdueID2 := snowflakeID(now.Add(-12 * time.Minute))
	messages := []*discordMessage{
		{ID: overdueID1, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-1"}},
		{ID: overdueID2, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-2"}},
	}

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != config.GuildID || channelID != config.ChannelID {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	targetDetailedCalls := 0
	b.deleteChannelMessagesDetailedTargetFn = func(channel cleanupChannelTarget, messageIDs []string) []messageDeleteResult {
		targetDetailedCalls++
		if channel.GuildID != "guild-1" || channel.ID != "channel-1" {
			t.Fatalf("unexpected target-aware batch delete channel %+v", channel)
		}
		if len(messageIDs) != 2 || messageIDs[0] != overdueID1 || messageIDs[1] != overdueID2 {
			t.Fatalf("expected overdue tail [%s %s], got %v", overdueID1, overdueID2, messageIDs)
		}
		return []messageDeleteResult{{messageID: overdueID1, outcome: messageDeleteOutcomeDeleted}, {messageID: overdueID2, outcome: messageDeleteOutcomeDeleted}}
	}
	b.deleteChannelMessagesDetailedFn = func(channelID string, messageIDs []string) []messageDeleteResult {
		t.Fatalf("expected overdue deletes to prefer target-aware detailed helper, got discord helper for %s/%v", channelID, messageIDs)
		return nil
	}

	if err := b.deleteOverdueTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, messages, overdueID1, 600, configGeneration); err != nil {
		t.Fatalf("deleteOverdueTimerMessagesForConfig returned error: %v", err)
	}
	if targetDetailedCalls != 1 {
		t.Fatalf("expected exactly one target-aware detailed batch delete call, got %d", targetDetailedCalls)
	}
}

func TestBackfillMissingTimerMessageExpiriesPrefersTargetAwareFetchHook(t *testing.T) {
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: 7,
	}

	b := newTestBot()
	targetFetchCalls := 0
	b.fetchChannelMessagesPageTargetFn = func(channel cleanupChannelTarget, beforeID string) ([]*discordMessage, error) {
		targetFetchCalls++
		if channel.GuildID != "guild-1" || channel.ID != "channel-1" {
			t.Fatalf("unexpected target-aware fetch channel %+v", channel)
		}
		if beforeID != "" {
			t.Fatalf("expected first-page fetch only, got beforeID %q", beforeID)
		}
		return nil, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		t.Fatalf("expected backfill to prefer target-aware fetch hook, got discord fetch for %s before %q", channelID, beforeID)
		return nil, nil
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if targetFetchCalls != 1 {
		t.Fatalf("expected exactly one target-aware fetch call, got %d", targetFetchCalls)
	}
}

func TestDeleteOverdueTimerMessagesForConfigStopsFallbackSingleDeletesWhenConfigChangesMidBatch(t *testing.T) {
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	overdueID1 := snowflakeID(now.Add(-11 * time.Minute))
	overdueID2 := snowflakeID(now.Add(-12 * time.Minute))
	messages := []*discordMessage{
		{ID: overdueID1, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-1"}},
		{ID: overdueID2, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-2"}},
	}

	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{})
	b.cleanupNowFn = func() time.Time { return now }
	configChanged := false
	lookupCalls := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if guildID != config.GuildID || channelID != config.ChannelID {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		if configChanged {
			return &models.Channel{
				GuildID:          guildID,
				ChannelID:        channelID,
				Enabled:          false,
				Option:           CleanupModeTimer,
				Interval:         600,
				ConfigGeneration: configGeneration + 1,
			}, nil
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	bulkCalls := 0
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		bulkCalls++
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected bulk delete channel %s", channelID)
		}
		if len(messageIDs) != 2 || messageIDs[0] != overdueID1 || messageIDs[1] != overdueID2 {
			return fmt.Errorf("unexpected bulk delete ids %v", messageIDs)
		}
		return disgoRESTError(http.StatusBadRequest, 50034, "You can only bulk delete messages that are under 14 days old.")
	}
	deletedMessageIDs := make([]string, 0, 2)
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected single delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		if messageID == overdueID1 {
			configChanged = true
		}
		return nil
	}

	if err := b.deleteOverdueTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, messages, overdueID1, 600, configGeneration); err != nil {
		t.Fatalf("deleteOverdueTimerMessagesForConfig returned error: %v", err)
	}
	if bulkCalls != 1 {
		t.Fatalf("expected one bulk delete attempt before fallback, got %d", bulkCalls)
	}
	if len(deletedMessageIDs) != 1 || deletedMessageIDs[0] != overdueID1 {
		t.Fatalf("expected config drift to stop fallback after first single delete, got %v", deletedMessageIDs)
	}
	if lookupCalls < 2 {
		t.Fatalf("expected config revalidation before fallback single deletes, got %d lookups", lookupCalls)
	}
}

func TestDeleteOverdueTimerMessagesForConfigCompletesFallbackSingleDeletesWhenConfigStaysStable(t *testing.T) {
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	overdueID1 := snowflakeID(now.Add(-11 * time.Minute))
	overdueID2 := snowflakeID(now.Add(-12 * time.Minute))
	messages := []*discordMessage{
		{ID: overdueID1, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-1"}},
		{ID: overdueID2, ChannelID: "channel-1", Author: &discordUser{ID: "user-old-2"}},
	}

	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{})
	b.cleanupNowFn = func() time.Time { return now }
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != config.GuildID || channelID != config.ChannelID {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	bulkCalls := 0
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		bulkCalls++
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected bulk delete channel %s", channelID)
		}
		if len(messageIDs) != 2 || messageIDs[0] != overdueID1 || messageIDs[1] != overdueID2 {
			return fmt.Errorf("unexpected bulk delete ids %v", messageIDs)
		}
		return disgoRESTError(http.StatusBadRequest, 50034, "You can only bulk delete messages that are under 14 days old.")
	}
	deletedMessageIDs := make([]string, 0, len(messages))
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected single delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}

	if err := b.deleteOverdueTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, messages, overdueID1, 600, configGeneration); err != nil {
		t.Fatalf("deleteOverdueTimerMessagesForConfig returned error: %v", err)
	}
	if bulkCalls != 1 {
		t.Fatalf("expected one bulk delete attempt before fallback, got %d", bulkCalls)
	}
	if len(deletedMessageIDs) != 2 || deletedMessageIDs[0] != overdueID1 || deletedMessageIDs[1] != overdueID2 {
		t.Fatalf("expected stable fallback single deletes [%s %s], got %v", overdueID1, overdueID2, deletedMessageIDs)
	}
}

func TestBackfillMissingTimerMessageExpiriesContinuesDeletingOlderPagesAfterOverdueTail(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	firstPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		messageTime := now.Add(-time.Duration(i+1) * time.Second)
		firstPage = append(firstPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-%d", i+1)},
		})
	}
	recentSecondPageTime := now.Add(-2 * time.Minute)
	secondPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	secondPage = append(secondPage, &discordMessage{ID: snowflakeID(recentSecondPageTime), ChannelID: "channel-1", Author: &discordUser{ID: "user-recent"}})
	for i := 0; i < MessageFetchBatchSize-1; i++ {
		messageTime := now.Add(-(11*time.Minute + time.Duration(i)*time.Second))
		secondPage = append(secondPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-old-%d", i+1)},
		})
	}
	thirdPage := []*discordMessage{
		{ID: snowflakeID(now.Add(-13 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-old-c"}},
		{ID: snowflakeID(now.Add(-14 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-old-d"}},
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	fetchCalls := 0
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected backfill channel %s", channelID)
		}
		switch fetchCalls {
		case 1:
			if beforeID != "" {
				return nil, fmt.Errorf("expected first fetch without cursor, got beforeID=%s", beforeID)
			}
			return firstPage, nil
		case 2:
			expectedBeforeID := firstPage[len(firstPage)-1].ID
			if beforeID != expectedBeforeID {
				return nil, fmt.Errorf("expected second fetch cursor %s, got %s", expectedBeforeID, beforeID)
			}
			return secondPage, nil
		case 3:
			expectedBeforeID := secondPage[len(secondPage)-1].ID
			if beforeID != expectedBeforeID {
				return nil, fmt.Errorf("expected third fetch cursor %s, got %s", expectedBeforeID, beforeID)
			}
			return thirdPage, nil
		default:
			return nil, fmt.Errorf("backfill should stop after deleting all overdue pages, but fetched page %d", fetchCalls)
		}
	}
	inserted := 0
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		if expiry == nil {
			t.Fatal("expected backfill expiry payload")
		}
		if expectedInterval != 600 || expectedConfigGeneration != configGeneration {
			t.Fatalf("unexpected guarded insert args: interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		inserted++
		return true, nil
	}
	deletedMessageIDs := make([]string, 0, MessageFetchBatchSize+1)
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected bulk delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageIDs...)
		return nil
	}
	waitCalls := 0
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		if waitCalls > 2 {
			t.Fatalf("expected delete-only continuation to wait only between fetched pages, got %d waits", waitCalls)
		}
		return true
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if fetchCalls != 3 {
		t.Fatalf("expected 3 startup backfill page fetches to drain overdue backlog, got %d", fetchCalls)
	}
	if inserted != MessageFetchBatchSize+1 {
		t.Fatalf("expected %d non-expired inserts before delete-only mode, got %d", MessageFetchBatchSize+1, inserted)
	}
	expectedDeleted := make([]string, 0, MessageFetchBatchSize+1)
	for _, msg := range secondPage[1:] {
		expectedDeleted = append(expectedDeleted, msg.ID)
	}
	expectedDeleted = append(expectedDeleted, thirdPage[0].ID, thirdPage[1].ID)
	if len(deletedMessageIDs) != len(expectedDeleted) {
		t.Fatalf("expected %d overdue deletes, got %v", len(expectedDeleted), deletedMessageIDs)
	}
	for i, expectedID := range expectedDeleted {
		if deletedMessageIDs[i] != expectedID {
			t.Fatalf("expected overdue delete %s at index %d, got %v", expectedID, i, deletedMessageIDs)
		}
	}
	if waitCalls != 2 {
		t.Fatalf("expected exactly 2 inter-page waits while draining overdue backlog, got %d", waitCalls)
	}
}

func TestBackfillMissingTimerMessageExpiriesStopsDeleteOnlyContinuationWhenConfigChanges(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	firstPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		messageTime := now.Add(-time.Duration(i+1) * time.Second)
		firstPage = append(firstPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-%d", i+1)},
		})
	}
	secondPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	secondPage = append(secondPage, &discordMessage{ID: snowflakeID(now.Add(-2 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-recent"}})
	for i := 0; i < MessageFetchBatchSize-1; i++ {
		messageTime := now.Add(-(11*time.Minute + time.Duration(i)*time.Second))
		secondPage = append(secondPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-old-%d", i+1)},
		})
	}
	thirdPage := []*discordMessage{
		{ID: snowflakeID(now.Add(-13 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-old-c"}},
		{ID: snowflakeID(now.Add(-14 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-old-d"}},
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	fetchCalls := 0
	configChanged := false
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected backfill channel %s", channelID)
		}
		switch fetchCalls {
		case 1:
			if beforeID != "" {
				return nil, fmt.Errorf("expected first fetch without cursor, got beforeID=%s", beforeID)
			}
			return firstPage, nil
		case 2:
			expectedBeforeID := firstPage[len(firstPage)-1].ID
			if beforeID != expectedBeforeID {
				return nil, fmt.Errorf("expected second fetch cursor %s, got %s", expectedBeforeID, beforeID)
			}
			return secondPage, nil
		case 3:
			expectedBeforeID := secondPage[len(secondPage)-1].ID
			if beforeID != expectedBeforeID {
				return nil, fmt.Errorf("expected third fetch cursor %s, got %s", expectedBeforeID, beforeID)
			}
			configChanged = true
			return thirdPage, nil
		default:
			return nil, fmt.Errorf("expected config drift to stop delete-only continuation before fetch %d", fetchCalls)
		}
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		if configChanged {
			return &models.Channel{
				GuildID:          guildID,
				ChannelID:        channelID,
				Enabled:          true,
				Option:           CleanupModeInactive,
				Interval:         300,
				ConfigGeneration: configGeneration + 1,
			}, nil
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	inserted := 0
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		inserted++
		return true, nil
	}
	deletedMessageIDs := make([]string, 0, MessageFetchBatchSize-1)
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected bulk delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageIDs...)
		return nil
	}
	waitCalls := 0
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		if waitCalls > 2 {
			t.Fatalf("expected at most 2 waits before config drift stops delete-only continuation, got %d", waitCalls)
		}
		return true
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if fetchCalls != 3 {
		t.Fatalf("expected 3 page fetches before config drift halted delete-only continuation, got %d", fetchCalls)
	}
	if inserted != MessageFetchBatchSize+1 {
		t.Fatalf("expected %d non-expired inserts before config drift, got %d", MessageFetchBatchSize+1, inserted)
	}
	if len(deletedMessageIDs) != len(secondPage)-1 {
		t.Fatalf("expected only second-page overdue deletes before config drift, got %v", deletedMessageIDs)
	}
	for i, msg := range secondPage[1:] {
		if deletedMessageIDs[i] != msg.ID {
			t.Fatalf("expected delete-only continuation to stop before third-page delete; got %v", deletedMessageIDs)
		}
	}
	if waitCalls != 2 {
		t.Fatalf("expected exactly 2 inter-page waits before config drift stop, got %d", waitCalls)
	}
}

func TestBackfillMissingTimerMessageExpiriesStopsDeleteOnlyContinuationOnFullPageConfigDrift(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	firstPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		messageTime := now.Add(-time.Duration(i+1) * time.Second)
		firstPage = append(firstPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-%d", i+1)},
		})
	}

	secondPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	secondPage = append(secondPage, &discordMessage{ID: snowflakeID(now.Add(-2 * time.Minute)), ChannelID: "channel-1", Author: &discordUser{ID: "user-recent"}})
	for i := 0; i < MessageFetchBatchSize-1; i++ {
		messageTime := now.Add(-(11*time.Minute + time.Duration(i)*time.Second))
		secondPage = append(secondPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-old-%d", i+1)},
		})
	}

	thirdPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		messageTime := now.Add(-(13*time.Minute + time.Duration(i)*time.Second))
		thirdPage = append(thirdPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-older-%d", i+1)},
		})
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	fetchCalls := 0
	configChanged := false
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected backfill channel %s", channelID)
		}
		switch fetchCalls {
		case 1:
			if beforeID != "" {
				return nil, fmt.Errorf("expected first fetch without cursor, got beforeID=%s", beforeID)
			}
			return firstPage, nil
		case 2:
			expectedBeforeID := firstPage[len(firstPage)-1].ID
			if beforeID != expectedBeforeID {
				return nil, fmt.Errorf("expected second fetch cursor %s, got %s", expectedBeforeID, beforeID)
			}
			return secondPage, nil
		case 3:
			expectedBeforeID := secondPage[len(secondPage)-1].ID
			if beforeID != expectedBeforeID {
				return nil, fmt.Errorf("expected third fetch cursor %s, got %s", expectedBeforeID, beforeID)
			}
			configChanged = true
			return thirdPage, nil
		default:
			return nil, fmt.Errorf("expected config drift to stop full delete-only continuation before fetch %d", fetchCalls)
		}
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup %s/%s", guildID, channelID)
		}
		if configChanged {
			return &models.Channel{
				GuildID:          guildID,
				ChannelID:        channelID,
				Enabled:          true,
				Option:           CleanupModeInactive,
				Interval:         300,
				ConfigGeneration: configGeneration + 1,
			}, nil
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: configGeneration,
		}, nil
	}
	inserted := 0
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		inserted++
		return true, nil
	}
	deletedMessageIDs := make([]string, 0, MessageFetchBatchSize-1)
	b.deleteSingleMessageFn = func(channelID, messageID string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageID)
		return nil
	}
	b.bulkDeleteMessagesFn = func(channelID string, messageIDs []string) error {
		if channelID != "channel-1" {
			return fmt.Errorf("unexpected bulk delete channel %s", channelID)
		}
		deletedMessageIDs = append(deletedMessageIDs, messageIDs...)
		return nil
	}
	waitCalls := 0
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		if waitCalls > 2 {
			t.Fatalf("expected full-page config drift to stop before another inter-page wait, got %d waits", waitCalls)
		}
		return true
	}

	if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if fetchCalls != 3 {
		t.Fatalf("expected 3 page fetches before full-page config drift halted delete-only continuation, got %d", fetchCalls)
	}
	if inserted != MessageFetchBatchSize+1 {
		t.Fatalf("expected %d non-expired inserts before full-page config drift, got %d", MessageFetchBatchSize+1, inserted)
	}
	if len(deletedMessageIDs) != len(secondPage)-1 {
		t.Fatalf("expected only second-page overdue deletes before full-page config drift, got %v", deletedMessageIDs)
	}
	for i, msg := range secondPage[1:] {
		if deletedMessageIDs[i] != msg.ID {
			t.Fatalf("expected full-page config drift to stop before third-page deletes; got %v", deletedMessageIDs)
		}
	}
	if waitCalls != 2 {
		t.Fatalf("expected exactly 2 inter-page waits before full-page config drift stop, got %d", waitCalls)
	}
}

func TestBackfillMissingTimerMessageExpiriesSkipsInsertWhenGuardedConfigNoLongerMatches(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	recentMessageTime := now.Add(-2 * time.Minute)
	recentMessageID := snowflakeID(recentMessageTime)
	configGeneration := int64(7)
	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}

	for _, tc := range []struct {
		name          string
		guardedInsert func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error)
	}{
		{
			name: "generation advanced",
			guardedInsert: func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
				if expiry.MessageID != recentMessageID || expectedInterval != 600 || expectedConfigGeneration != configGeneration {
					return false, fmt.Errorf("unexpected guarded insert args: %+v interval=%d generation=%d", expiry, expectedInterval, expectedConfigGeneration)
				}
				return false, nil
			},
		},
		{
			name: "disabled",
			guardedInsert: func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
				if expiry.MessageID != recentMessageID || expectedInterval != 600 || expectedConfigGeneration != configGeneration {
					return false, fmt.Errorf("unexpected guarded insert args: %+v interval=%d generation=%d", expiry, expectedInterval, expectedConfigGeneration)
				}
				return false, nil
			},
		},
		{
			name: "interval changed",
			guardedInsert: func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
				if expiry.MessageID != recentMessageID || expectedInterval != 600 || expectedConfigGeneration != configGeneration {
					return false, fmt.Errorf("unexpected guarded insert args: %+v interval=%d generation=%d", expiry, expectedInterval, expectedConfigGeneration)
				}
				return false, nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newTestBot()
			b.cleanupNowFn = func() time.Time { return now }
			b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
				if channelID != "channel-1" || beforeID != "" {
					return nil, fmt.Errorf("unexpected backfill fetch args: channel=%s beforeID=%s", channelID, beforeID)
				}
				return []*discordMessage{{ID: recentMessageID, ChannelID: channelID, Author: &discordUser{ID: "user-1"}}}, nil
			}
			guardedCalls := 0
			b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
				guardedCalls++
				return tc.guardedInsert(expiry, expectedInterval, expectedConfigGeneration)
			}

			if err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true); err != nil {
				t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
			}
			if guardedCalls != 1 {
				t.Fatalf("expected exactly 1 guarded insert attempt, got %d", guardedCalls)
			}
		})
	}
}

func TestBackfillMissingTimerMessageExpiriesStopsBeforeNextPageWhenConfigChanges(t *testing.T) {
	now := normalizeTimestamp(time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC))
	configGeneration := int64(7)
	fetchCalls := 0
	inserted := 0
	firstPage := make([]*discordMessage, 0, MessageFetchBatchSize)
	for i := 0; i < MessageFetchBatchSize; i++ {
		messageTime := now.Add(-time.Duration(i+1) * time.Second)
		firstPage = append(firstPage, &discordMessage{
			ID:        snowflakeID(messageTime),
			ChannelID: "channel-1",
			Author:    &discordUser{ID: fmt.Sprintf("user-%d", i+1)},
		})
	}

	b := newTestBot()
	b.cleanupNowFn = func() time.Time { return now }
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeInactive,
			Interval:         300,
			ConfigGeneration: configGeneration + 1,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		if channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected backfill channel %s", channelID)
		}
		if fetchCalls > 1 {
			return nil, fmt.Errorf("expected backfill to stop before fetching page %d (beforeID=%s)", fetchCalls, beforeID)
		}
		if beforeID != "" {
			return nil, fmt.Errorf("expected first backfill fetch without cursor, got beforeID=%s", beforeID)
		}
		return firstPage, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		if expiry == nil {
			t.Fatal("expected backfill expiry payload")
		}
		if expectedInterval != 600 || expectedConfigGeneration != configGeneration {
			t.Fatalf("unexpected guarded insert args: interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		inserted++
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("backfill should stop before the next page delay when config changes")
		return false
	}

	config := &models.Channel{
		GuildID:          "guild-1",
		ChannelID:        "channel-1",
		Enabled:          true,
		Option:           CleanupModeTimer,
		Interval:         600,
		ConfigGeneration: configGeneration,
	}
	err := b.scanExistingTimerMessagesForConfigTarget(cleanupChannelTarget{GuildID: config.GuildID, ID: config.ChannelID}, config, true)
	if err != nil {
		t.Fatalf("backfillMissingTimerMessageExpiries returned error: %v", err)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 backfill fetch before config drift stopped pagination, got %d", fetchCalls)
	}
	if inserted != MessageFetchBatchSize {
		t.Fatalf("expected %d guarded inserts from the first page, got %d", MessageFetchBatchSize, inserted)
	}
}

func TestLoadPersistentDataTimerSchedulesQueueRecovery(t *testing.T) {
	recoveryCalls := 0
	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:          "guild-1",
			ChannelID:        "channel-1",
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 7,
		}}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		t.Fatal("startup should schedule timer queue recovery instead of fetching history inline")
		return nil, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		recoveryCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected timer recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer recovery launch, got %v", firstSweepDelay)
		}
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if recoveryCalls != 1 {
		t.Fatalf("expected 1 timer queue recovery launch, got %d", recoveryCalls)
	}
}

func TestPersistentDataRecoveryRetriesEnumerationAndSchedulesTimerQueueRecoveryAfterSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := newTestBot()
		defer b.lifecycleCancel()
		var loadCalls, waitCalls, recoveryCalls atomic.Int32
		releaseWait := make(chan struct{})
		b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
			if loadCalls.Add(1) == 1 {
				return nil, stdErrors.New("temporary enabled-channel enumeration failure")
			}
			return []*models.Channel{{
				GuildID:          "guild-1",
				ChannelID:        "channel-1",
				Enabled:          true,
				Option:           CleanupModeTimer,
				Interval:         600,
				ConfigGeneration: 11,
			}}, nil
		}
		b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
			recoveryCalls.Add(1)
			if guildID != "guild-1" || channelID != "channel-1" {
				t.Errorf("unexpected timer recovery launch target: %s/%s", guildID, channelID)
			}
			if firstSweepDelay != 0 {
				t.Errorf("expected immediate timer recovery launch, got %v", firstSweepDelay)
			}
		}
		b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
			if got := waitCalls.Add(1); got != 1 {
				t.Errorf("unexpected retry wait %d", got)
				return false
			}
			select {
			case <-releaseWait:
				return true
			case <-ctx.Done():
				return false
			}
		}

		b.launchPersistentDataRecovery()
		synctest.Wait()
		if loads, waits, launches := loadCalls.Load(), waitCalls.Load(), recoveryCalls.Load(); loads != 1 || waits != 1 || launches != 0 {
			t.Fatalf("before retry: enumerations=%d, waits=%d, timer launches=%d; want 1, 1, 0", loads, waits, launches)
		}

		// Give any mistakenly admitted duplicate a chance to run before the retry can proceed.
		b.launchPersistentDataRecovery()
		synctest.Wait()
		if loads, launches := loadCalls.Load(), recoveryCalls.Load(); loads != 1 || launches != 0 {
			t.Fatalf("after duplicate request: enumerations=%d, timer launches=%d; want 1, 0", loads, launches)
		}

		close(releaseWait)
		synctest.Wait()
		if got := loadCalls.Load(); got != 2 {
			t.Fatalf("expected one failed enumeration attempt and one retry, got %d", got)
		}
		if got := recoveryCalls.Load(); got != 1 {
			t.Fatalf("expected exactly one timer queue recovery launch after retry, got %d", got)
		}
	})
}

func TestLoadPersistentDataTimerSchedulesQueueRecoveryWithoutInlineLookup(t *testing.T) {
	channel := &discordChannel{ID: "timer-restore", GuildID: "guild-1", Name: "timer-restore"}
	scheduled := false

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:   channel.GuildID,
			ChannelID: channel.ID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  600,
		}}, nil
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		t.Fatal("timer startup should not wait on discord restore retries")
		return false
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		if guildID != channel.GuildID || channelID != channel.ID {
			t.Fatalf("unexpected recovery target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate queue recovery launch, got %v", firstSweepDelay)
		}
		scheduled = true
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if !scheduled {
		t.Fatal("expected timer startup to schedule asynchronous queue recovery")
	}
}

func TestLoadPersistentDataMultipleTimerConfigsUseExpiryWorkerOnly(t *testing.T) {
	channels := []*models.Channel{
		{GuildID: "guild-1", ChannelID: "timer-1", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		{GuildID: "guild-1", ChannelID: "timer-2", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		{GuildID: "guild-1", ChannelID: "timer-3", Enabled: true, Option: CleanupModeTimer, Interval: 600},
	}

	lookupCalls := 0
	deferredRestores := 0

	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return channels, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		lookupCalls++
		return nil, fmt.Errorf("unexpected timer channel lookup: %s", channelID)
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		lookupCalls++
		return nil, fmt.Errorf("unexpected timer API lookup: %s", channelID)
	}
	b.cleanupWaitFn = func(_ context.Context, delay time.Duration) bool {
		t.Fatal("timer startup should not run discord retry waits")
		return false
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		deferredRestores++
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	b.cleanupTasksMux.RLock()
	runtimeCount := len(b.cleanupTasks)
	b.cleanupTasksMux.RUnlock()
	if runtimeCount != 0 {
		t.Fatalf("timer startup registered %d cleanup runtimes, want none", runtimeCount)
	}
	if lookupCalls != 0 {
		t.Fatalf("expected no timer channel lookups for multiple configs, got %d", lookupCalls)
	}
	if deferredRestores != len(channels) {
		t.Fatalf("expected %d deferred timer queue recoveries, got %d", len(channels), deferredRestores)
	}
}

func TestLoadPersistentDataBoundsConcurrentTimerQueueRecoveryLaunches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const channelCount = timerQueueRecoveryMaxConcurrentLaunches + 2
		channels := make([]*models.Channel, 0, channelCount)
		for i := 0; i < channelCount; i++ {
			channels = append(channels, &models.Channel{
				GuildID:   "guild-1",
				ChannelID: fmt.Sprintf("timer-%d", i+1),
				Enabled:   true,
				Option:    CleanupModeTimer,
				Interval:  600,
			})
		}

		b := newTestBot()
		defer b.lifecycleCancel()
		b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
			return channels, nil
		}

		var current, maxObserved, started atomic.Int32
		blocked := make(chan struct{})
		release := sync.OnceFunc(func() { close(blocked) })
		defer release()
		b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
			active := current.Add(1)
			for {
				observed := maxObserved.Load()
				if active <= observed || maxObserved.CompareAndSwap(observed, active) {
					break
				}
			}
			started.Add(1)
			<-blocked
			current.Add(-1)
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
		}

		loadDone := make(chan error, 1)
		go func() {
			loadDone <- b.loadPersistentData()
		}()

		// Any launch above the cap would also reach the blocked config lookup.
		synctest.Wait()
		if got := current.Load(); got != timerQueueRecoveryMaxConcurrentLaunches {
			t.Fatalf("expected %d blocked timer queue recoveries, got %d", timerQueueRecoveryMaxConcurrentLaunches, got)
		}
		select {
		case err := <-loadDone:
			if err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}
		default:
			t.Fatal("expected loadPersistentData to finish while timer queue recoveries are blocked")
		}

		release()
		synctest.Wait()
		if got := started.Load(); got != channelCount {
			t.Fatalf("expected %d timer queue recoveries to start after draining, got %d", channelCount, got)
		}
		if got := maxObserved.Load(); got != timerQueueRecoveryMaxConcurrentLaunches {
			t.Fatalf("expected max %d concurrent timer queue recoveries, got %d", timerQueueRecoveryMaxConcurrentLaunches, got)
		}
		b.timerQueueRecoveriesMux.Lock()
		remaining := len(b.timerQueueRecoveries)
		b.timerQueueRecoveriesMux.Unlock()
		if remaining != 0 {
			t.Fatalf("expected timer queue recoveries to finish, %d remaining", remaining)
		}
	})
}

func TestLoadPersistentDataDefersTimerRecoveryBeforeTerminalLookup(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "unknown channel", err: terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			lookupCalls := 0
			removed := 0
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				return []*models.Channel{{
					GuildID:   "guild-1",
					ChannelID: "channel-1",
					Enabled:   true,
					Option:    CleanupModeTimer,
					Interval:  600,
				}}, nil
			}
			b.getCachedChannelFn = func(string) (*discordChannel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
			}
			b.getChannelFn = func(string) (*discordChannel, error) {
				lookupCalls++
				return nil, test.err
			}
			b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
				removed++
				if guildID != "guild-1" || channelID != "channel-1" {
					return false, fmt.Errorf("unexpected remove args: %s/%s", guildID, channelID)
				}
				if expectedMode != CleanupModeTimer || expectedInterval != 600 {
					return false, fmt.Errorf("unexpected retirement args: mode=%s interval=%d", expectedMode, expectedInterval)
				}
				if expectedLastActivity != nil {
					return false, fmt.Errorf("expected timer retirement not to match last activity, got %v", expectedLastActivity)
				}
				return true, nil
			}
			b.cleanupWaitFn = func(context.Context, time.Duration) bool {
				t.Fatal("terminal timer lookup failure should not schedule startup restore retries")
				return false
			}
			recoveries := 0
			b.launchTimerStartupRestoreFn = func(guildID, channelID string, delay time.Duration) {
				if guildID != "guild-1" || channelID != "channel-1" || delay != 0 {
					t.Fatalf("unexpected timer recovery for %s/%s after %v", guildID, channelID, delay)
				}
				recoveries++
			}

			if err := b.loadPersistentData(); err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}
			if lookupCalls != 0 {
				t.Fatalf("expected timer startup to skip channel lookup entirely, got %d lookups", lookupCalls)
			}
			if removed != 0 || recoveries != 1 {
				t.Fatalf("expected one deferred timer recovery and no inline retirements, got %d recoveries and %d retirements", recoveries, removed)
			}

			b.cleanupTasksMux.RLock()
			_, exists := b.cleanupTasks["guild-1:channel-1"]
			b.cleanupTasksMux.RUnlock()
			if exists {
				t.Fatal("expected terminal timer lookup failure not to register a cleanup runtime")
			}
		})
	}
}

func TestLoadPersistentDataSchedulesRecoveryAfterTimerRetirementFailure(t *testing.T) {
	b := newTestBot()
	const invalidInterval = models.TimerCleanupMaximumIntervalSeconds + 1
	const generation int64 = 7
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{
			{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeTimer, Interval: invalidInterval, ConfigGeneration: generation},
			{GuildID: "guild-1", ChannelID: "channel-2", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		}, nil
	}
	retirements := 0
	b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(guildID, channelID string, interval int, configGeneration int64) (bool, error) {
		if guildID != "guild-1" || channelID != "channel-1" || interval != invalidInterval || configGeneration != generation {
			t.Fatalf("unexpected retirement for %s/%s: interval=%d generation=%d", guildID, channelID, interval, configGeneration)
		}
		retirements++
		return false, fmt.Errorf("db unavailable")
	}
	recoveries := 0
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, delay time.Duration) {
		if retirements != 1 || guildID != "guild-1" || channelID != "channel-2" || delay != 0 {
			t.Fatalf("unexpected timer recovery for %s/%s after %v with %d retirement attempts", guildID, channelID, delay, retirements)
		}
		recoveries++
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if retirements != 1 || recoveries != 1 {
		t.Fatalf("expected a retirement attempt followed by one recovery dispatch, got %d retirements and %d recoveries", retirements, recoveries)
	}
}

func TestLoadPersistentDataDefersTimerRecoveryBeforeRecoverableLookup(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "missing access", err: terminalChannelLookupError(http.StatusForbidden, 50001, "Missing Access")},
		{name: "forbidden without Discord code", err: &discordRESTError{Response: &http.Response{StatusCode: http.StatusForbidden}}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			var lookupCalls atomic.Int32
			waitObserved := make(chan time.Duration, 1)
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				return []*models.Channel{{
					GuildID:   "guild-1",
					ChannelID: "channel-1",
					Enabled:   true,
					Option:    CleanupModeTimer,
					Interval:  600,
				}}, nil
			}
			b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
				return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600}, nil
			}
			b.getCachedChannelFn = func(string) (*discordChannel, error) {
				return nil, fmt.Errorf("cache miss")
			}
			b.getChannelFn = func(string) (*discordChannel, error) {
				lookupCalls.Add(1)
				return nil, test.err
			}
			b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
				select {
				case waitObserved <- delay:
				default:
				}
				return false
			}
			recoveries := 0
			b.launchTimerStartupRestoreFn = func(guildID, channelID string, delay time.Duration) {
				if guildID != "guild-1" || channelID != "channel-1" || delay != 0 {
					t.Fatalf("unexpected timer recovery for %s/%s after %v", guildID, channelID, delay)
				}
				recoveries++
			}

			if err := b.loadPersistentData(); err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}
			if got := lookupCalls.Load(); got != 0 || recoveries != 1 {
				t.Fatalf("expected one deferred timer recovery and no inline lookups, got %d recoveries and %d lookups", recoveries, got)
			}

			select {
			case delay := <-waitObserved:
				t.Fatalf("expected timer startup not to schedule retry waits, got %v", delay)
			default:
			}
		})
	}
}

func TestNormalizePersistedCleanupConfigRejectsSubMinuteTimerTTL(t *testing.T) {
	_, err := normalizePersistedCleanupConfig(CleanupModeTimer, models.TimerCleanupMinimumIntervalSeconds-1)
	if err == nil {
		t.Fatal("expected normalizePersistedCleanupConfig to reject sub-minute timer interval")
	}

	want := fmt.Sprintf("timer cleanup interval must be at least %d seconds: %d", models.TimerCleanupMinimumIntervalSeconds, models.TimerCleanupMinimumIntervalSeconds-1)
	if err.Error() != want {
		t.Fatalf("expected error %q, got %q", want, err.Error())
	}
}

func TestNormalizePersistedCleanupConfigRejectsOverMaxTimerTTL(t *testing.T) {
	_, err := normalizePersistedCleanupConfig(CleanupModeTimer, models.TimerCleanupMaximumIntervalSeconds+1)
	if err == nil {
		t.Fatal("expected normalizePersistedCleanupConfig to reject over-max timer interval")
	}

	want := fmt.Sprintf("timer cleanup interval must be at most %d seconds: %d", models.TimerCleanupMaximumIntervalSeconds, models.TimerCleanupMaximumIntervalSeconds+1)
	if err.Error() != want {
		t.Fatalf("expected error %q, got %q", want, err.Error())
	}
}

func TestLoadPersistentDataDisablesDiscordTimerAboveTenMinutes(t *testing.T) {
	b := newTestBot()
	var retired bool
	var retiredGuildID, retiredChannelID string
	var retiredInterval int

	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:          "guild-1",
			ChannelID:        "timer-discord",
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         models.TimerCleanupMaximumIntervalSeconds + 1,
			ConfigGeneration: 7,
		}}, nil
	}
	b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(guildID, channelID string, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		retired = true
		retiredGuildID = guildID
		retiredChannelID = channelID
		retiredInterval = expectedInterval
		if expectedConfigGeneration != 7 {
			t.Fatalf("expected timer retirement generation 7, got %d", expectedConfigGeneration)
		}
		return true, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("discord timer cleanup should retire before channel lookup")
		return nil, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("discord timer cleanup should retire before channel lookup")
		return nil, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, _ time.Duration) {
		t.Fatalf("invalid timer interval should not schedule recovery for %s/%s", guildID, channelID)
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
	if !retired {
		t.Fatal("expected discord timer config to be retired during startup")
	}
	if retiredGuildID != "guild-1" || retiredChannelID != "timer-discord" {
		t.Fatalf("unexpected retired config target: %s/%s", retiredGuildID, retiredChannelID)
	}
	if retiredInterval != models.TimerCleanupMaximumIntervalSeconds+1 {
		t.Fatalf("expected discord timer interval %d, got %d", models.TimerCleanupMaximumIntervalSeconds+1, retiredInterval)
	}
}

func TestLaunchTimerStartupRestoreCoalescesQueueRecoveryPerChannel(t *testing.T) {
	b := newTestBot()
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondStarted := make(chan struct{}, 1)
	fetchCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 3,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		fetchCalls++
		switch fetchCalls {
		case 1:
			close(firstStarted)
			<-releaseFirst
			return nil, nil
		case 2:
			select {
			case secondStarted <- struct{}{}:
			default:
			}
			return nil, nil
		default:
			return nil, fmt.Errorf("unexpected extra recovery run %d", fetchCalls)
		}
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("successful coalesced recovery should not back off")
		return false
	}

	b.launchTimerStartupRestore("guild-1", "channel-1", time.Hour)

	select {
	case <-firstStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first timer queue recovery run to start")
	}

	b.launchTimerStartupRestore("guild-1", "channel-1", 0)

	select {
	case <-secondStarted:
		t.Fatal("expected duplicate recovery launch to coalesce while first run is active")
	default:
	}

	close(releaseFirst)

	select {
	case <-secondStarted:
	case <-time.After(time.Second):
		t.Fatal("expected coalesced recovery launch to re-drive once after the active run completes")
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.timerQueueRecoveriesMux.Lock()
		_, exists := b.timerQueueRecoveries["guild-1:channel-1"]
		b.timerQueueRecoveriesMux.Unlock()
		if !exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	b.timerQueueRecoveriesMux.Lock()
	_, exists := b.timerQueueRecoveries["guild-1:channel-1"]
	b.timerQueueRecoveriesMux.Unlock()
	if exists {
		t.Fatal("expected timer queue recovery state to clear after the coalesced rerun finishes")
	}
	if fetchCalls != 2 {
		t.Fatalf("expected exactly two coalesced recovery runs, got %d", fetchCalls)
	}
}

func TestTimerQueueRecoveryScopedRerunYieldsToAlreadyQueuedChannel(t *testing.T) {
	b := newTestBot()
	const guildID, hotChannel, otherChannel = "guild-1", "hot", "other"
	scans := make(chan string, 3)
	releaseFirst := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseFirst) })
	firstHot := true
	var scopedLookups atomic.Int32
	b.getScopedTimerChannelConfigFn = func(_ context.Context, guildID, channelID string) (*models.Channel, error) {
		scopedLookups.Add(1)
		return b.getChannelConfigFn(guildID, channelID)
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 3,
			PolicyRevision:   7,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, _ string) ([]*discordMessage, error) {
		scans <- channelID
		if channelID == hotChannel && firstHot {
			firstHot = false
			<-releaseFirst
		}
		return nil, nil
	}

	// Drive the real scheduler with a single worker so scan order reflects queue order.
	b.timerQueueRecoveryLaunchOnce.Do(func() {})
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		b.runTimerQueueRecoveryLaunchWorker()
	}()
	t.Cleanup(func() {
		b.lifecycleCancel()
		release()
		requireSignal(t, workerDone, "timer recovery worker shutdown")
	})

	b.launchTimerStartupRestore(guildID, hotChannel, 0)
	if got := requireReceive(t, scans, "first timer recovery scan"); got != hotChannel {
		t.Fatalf("first scan = %q, want %q", got, hotChannel)
	}
	b.launchTimerStartupRestore(guildID, otherChannel, 0)
	b.restartTimerQueueRecoveryBackoff(guildID + ":" + hotChannel)
	b.launchReactivatedTimerRestore(cleanupChannelTarget{GuildID: guildID, ID: hotChannel}, &models.Channel{
		PolicyRevision: 7, ConfigGeneration: 3,
	})
	release()

	for i, want := range []string{otherChannel, hotChannel} {
		if got := requireReceive(t, scans, "queued timer recovery scan"); got != want {
			t.Fatalf("scan %d = %q, want %q", i+2, got, want)
		}
	}
	if scopedLookups.Load() == 0 {
		t.Fatal("synthetic unscoped recheck replaced the real scoped request")
	}
}

func TestTimerQueueRecoveryTopologyCancelsStaleWorkWithoutTouchingSuccessor(t *testing.T) {
	for _, phase := range []string{"queued", "history", "backoff"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBot()
				defer b.lifecycleCancel()
				b.timerQueueRecoveryLaunchOnce.Do(func() {})
				b.timerQueueRecoveryDispatchOnce.Do(func() {})
				const guildID, channelID, otherChannel = "guild-1", "hot", "other"
				target := cleanupChannelTarget{GuildID: guildID, ID: channelID}
				old := enabledTimerConfig(guildID, channelID)
				fresh := *old
				fresh.PolicyRevision++ // Reuse the generation, not the policy revision.
				var row atomic.Pointer[models.Channel]
				row.Store(old)
				b.getChannelConfigFn = func(guild, channel string) (*models.Channel, error) {
					if guild == guildID {
						return row.Load(), nil
					}
					return enabledTimerConfig(guild, channel), nil
				}
				b.getScopedTimerChannelConfigFn = func(_ context.Context, guild, channel string) (*models.Channel, error) {
					return b.getChannelConfigFn(guild, channel)
				}
				lane := func(key string) (request, pending timerQueueRecoveryLaunchRequest, retrying bool) {
					b.timerQueueRecoveriesMux.Lock()
					defer b.timerQueueRecoveriesMux.Unlock()
					if state := b.timerQueueRecoveries[key]; state != nil {
						return state.request, state.pending, state.wakeRetry != nil
					}
					return request, pending, false
				}

				now := time.Date(2026, time.March, 1, 12, 0, 0, 0, time.UTC)
				b.cleanupNowFn = func() time.Time { return now }
				staleMessage := &discordMessage{ID: snowflakeID(now.Add(-time.Second))}
				overdueMessage := &discordMessage{ID: snowflakeID(now.Add(-time.Hour))}
				freshMessage := &discordMessage{ID: snowflakeID(now)}
				historyStarted, releaseOld := make(chan struct{}), make(chan struct{})
				release := sync.OnceFunc(func() { close(releaseOld) })
				defer release()
				var scans []string
				b.fetchChannelMessagesPageFn = func(channel, _ string) ([]*discordMessage, error) {
					scans = append(scans, channel)
					if channel == otherChannel {
						return nil, nil
					}
					if phase == "backoff" {
						return nil, fmt.Errorf("transient history error")
					}
					if phase == "history" && row.Load() == old {
						close(historyStarted)
						<-releaseOld // Simulate a response returning after its cancellation.
						return []*discordMessage{staleMessage, overdueMessage}, nil
					}
					return []*discordMessage{freshMessage}, nil
				}
				var ensures int
				b.ensureTimerRecoveryExpiryFn = func(ctx context.Context, expiry *models.MessageExpiry, _ int, scope timerQueueRecoveryScope) (bool, error) {
					ensures++
					if expiry.MessageID != freshMessage.ID || !scope.matches(&fresh) || !scope.isScoped() || ctx.Err() != nil {
						t.Errorf("unexpected timer ensure: message=%s scope=%+v err=%v", expiry.MessageID, scope, ctx.Err())
					}
					return true, nil
				}
				b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
					t.Error("stale or retargeted unscoped recovery reached ensure")
					return false, nil
				}
				b.deleteChannelMessagesFn = func(string, []string) int {
					t.Error("stale recovery reached delete")
					return 0
				}
				waits := make(chan context.Context, 4)
				var waitCount int
				b.cleanupWaitFn = func(ctx context.Context, _ time.Duration) bool {
					waitCount++
					first := waitCount == 1
					waits <- ctx
					<-ctx.Done()
					if first {
						<-releaseOld // Force the stale retry callback behind the successor's wait.
					}
					return false
				}

				if phase == "queued" {
					b.launchTimerStartupRestore(guildID, channelID, 0)
				} else {
					b.launchReactivatedTimerRestore(target, old)
					go b.runTimerQueueRecoveryLaunchWorker()
				}
				var oldWait context.Context
				switch phase {
				case "history":
					requireSignal(t, historyStarted, "old timer history")
				case "backoff":
					oldWait = requireReceive(t, waits, "old timer backoff")
				}
				b.launchTimerStartupRestore(guildID, channelID, 0)
				oldRequest, oldPending, _ := lane(target.taskKey())
				if oldRequest.owner == nil || oldPending.owner == nil {
					t.Fatal("expected distinct active and pending recovery work before retirement")
				}
				b.launchTimerStartupRestore(guildID+"0", otherChannel, 0)

				// Delay timer recovery cancellation (not durable retirement) until
				// after activation and successor admission.
				scope := cleanupTopologyScope{guildID: guildID}
				inbox := &b.cleanupTopology.inbox
				b.cleanupTasksMux.Lock()
				removed := inbox.publish(scope, true)
				b.cleanupTasksMux.Unlock()
				if !removed {
					t.Fatal("removal was not published")
				}
				b.launchTimerStartupRestore(guildID, "blocked", 0)
				if blocked, _, _ := lane(guildID + ":blocked"); blocked.owner != nil {
					t.Fatal("timer recovery was admitted while the topology was closed")
				}
				if !b.publishCleanupTopology(scope, false) {
					t.Fatal("activation was not published")
				}
				leave := requireCleanupTopologyHead(t, inbox, now, scope, true)
				row.Store(nil) // Model the committed sweep before settling the leave.
				inbox.settle(leave, time.Time{})
				inbox.settle(requireCleanupTopologyHead(t, inbox, now, scope, false), time.Time{})
				row.Store(&fresh)
				b.launchReactivatedTimerRestore(target, &fresh)
				_, successor, _ := lane(target.taskKey())
				b.cancelStaleTimerTopologyRecoveries()
				if oldRequest.owner.ctx.Err() == nil || oldPending.owner.ctx.Err() == nil || oldWait != nil && oldWait.Err() == nil {
					t.Fatal("old active, pending, or retry work survived retirement")
				}
				if current, _, _ := lane(target.taskKey()); successor.owner == nil || current != successor || successor.owner.ctx.Err() != nil {
					t.Fatal("retirement failed to preserve and promote the later scoped request")
				}

				if phase == "queued" {
					go b.runTimerQueueRecoveryLaunchWorker()
				}
				if phase == "backoff" {
					requireReceive(t, waits, "successor timer backoff")
				}
				release()
				synctest.Wait()
				wantScans := []string{otherChannel, channelID}
				if phase != "queued" {
					wantScans = append([]string{channelID}, wantScans...)
				}
				if !slices.Equal(scans, wantScans) {
					t.Errorf("history scans = %v, want %v", scans, wantScans)
				}
				current, _, retrying := lane(target.taskKey())
				if phase == "backoff" {
					if current != successor || !retrying {
						t.Fatal("stale retry removed the successor's live backoff")
					}
				} else if current.owner != nil || ensures != 1 {
					t.Fatalf("successor did not ensure and settle exactly once: ensures=%d", ensures)
				}
				if b.backgroundContext().Err() != nil {
					t.Fatal("channel retirement canceled the bot lifecycle")
				}
			})
		})
	}
}

func TestTimerQueueRecoveryRejectsHistoryWhenTopologyChangesDuringPolicyGuard(t *testing.T) {
	b := newTestBot()
	defer b.lifecycleCancel()
	row := enabledTimerConfig("guild", "channel")
	target := cleanupChannelTarget{GuildID: row.GuildID, ID: row.ChannelID}
	request, ok := b.beginTimerQueueRecovery(timerQueueRecoveryLaunchRequest{
		taskKey: target.taskKey(), guildID: row.GuildID, channelID: row.ChannelID,
		scope: timerQueueRecoveryScope{policyRevision: row.PolicyRevision, configGeneration: row.ConfigGeneration},
	})
	if !ok || !b.reserveTimerQueueRecoverySchedule(request) {
		t.Fatal("recovery could not reserve a schedule")
	}
	var reads, fetches int
	b.getScopedTimerChannelConfigFn = func(context.Context, string, string) (*models.Channel, error) {
		reads++
		if reads == 2 {
			// The policy still matches. Publish just the fence, without the cancel sweep.
			b.cleanupTasksMux.Lock()
			b.cleanupTopology.inbox.publish(cleanupTopologyScope{guildID: row.GuildID, channelID: row.ChannelID}, true)
			b.cleanupTasksMux.Unlock()
		}
		return row, nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		fetches++
		return nil, nil
	}
	if outcome := b.runTimerQueueRecoveryRequest(request.owner.ctx, request); outcome != timerQueueRecoverySettled || reads != 2 || fetches != 0 || request.owner.ctx.Err() != nil {
		t.Fatalf("recovery outcome=%v reads=%d fetches=%d context err=%v; want witness rejection before REST", outcome, reads, fetches, request.owner.ctx.Err())
	}
}

func TestTimerQueueRecoveryObsoleteOwnerCannotReleaseSameTopologySchedule(t *testing.T) {
	b := newTestBot()
	defer b.lifecycleCancel()
	intent := timerQueueRecoveryLaunchRequest{taskKey: "guild:channel", guildID: "guild", channelID: "channel"}
	old, ok := b.beginTimerQueueRecovery(intent)
	if !ok || !b.reserveTimerQueueRecoverySchedule(old) {
		t.Fatal("old recovery could not reserve a schedule")
	}
	b.beginTimerQueueRecovery(intent)
	fresh := b.finishTimerQueueRecovery(old)
	if fresh.owner == nil || fresh.owner == old.owner || fresh.owner.topology != old.owner.topology || !b.reserveTimerQueueRecoverySchedule(fresh) {
		t.Fatal("coalesced request did not reserve its own schedule in the same topology")
	}
	if b.releaseTimerQueueRecoverySchedule(old) || b.beginTimerQueueRecoveryAttempt(old) != nil || b.finishTimerQueueRecovery(old).owner != nil {
		t.Fatal("old request could mutate its same-topology successor")
	}
	if b.beginTimerQueueRecoveryAttempt(fresh) == nil {
		t.Fatal("successor lost its reservation")
	}
}

func TestLaunchTimerStartupRestoreBoundsBlockedLaunchGoroutines(t *testing.T) {
	const launchCount = 64

	b := newTestBot()
	var active atomic.Int32
	started := make(chan struct{}, timerQueueRecoveryMaxConcurrentLaunches)
	release := make(chan struct{})
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 3,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		current := active.Add(1)
		if current > timerQueueRecoveryMaxConcurrentLaunches {
			t.Fatalf("expected at most %d active timer recoveries, got %d", timerQueueRecoveryMaxConcurrentLaunches, current)
		}
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		active.Add(-1)
		return nil, nil
	}

	baselineGoroutines := runtime.NumGoroutine()
	for i := 0; i < launchCount; i++ {
		b.launchTimerStartupRestore("guild-1", fmt.Sprintf("channel-%d", i), 0)
	}

	for i := 0; i < timerQueueRecoveryMaxConcurrentLaunches; i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("expected bounded timer recoveries to start promptly")
		}
	}

	time.Sleep(50 * time.Millisecond)
	growth := runtime.NumGoroutine() - baselineGoroutines
	if growth > timerQueueRecoveryMaxConcurrentLaunches+8 {
		t.Fatalf("expected blocked launch goroutines to stay bounded, got goroutine growth %d", growth)
	}

	close(release)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		b.timerQueueRecoveriesMux.Lock()
		remaining := len(b.timerQueueRecoveries)
		b.timerQueueRecoveriesMux.Unlock()
		if remaining == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	b.timerQueueRecoveriesMux.Lock()
	remaining := len(b.timerQueueRecoveries)
	b.timerQueueRecoveriesMux.Unlock()
	t.Fatalf("expected timer queue recoveries to drain, %d remaining", remaining)
}

func TestLaunchTimerStartupRestoreRerunsPendingRecoveryWhenQueueIsSaturated(t *testing.T) {
	primaryChannels := []string{"channel-a", "channel-b", "channel-c", "channel-d"}
	started := make(chan string, len(primaryChannels))
	release := make(chan struct{})

	b := newTestBot()
	var countsMux sync.Mutex
	counts := make(map[string]int)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 5,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		countsMux.Lock()
		counts[channelID]++
		call := counts[channelID]
		countsMux.Unlock()

		for _, primary := range primaryChannels {
			if channelID == primary && call == 1 {
				started <- channelID
				<-release
				break
			}
		}

		return nil, nil
	}

	for _, channelID := range primaryChannels {
		b.launchTimerStartupRestore("guild-1", channelID, 0)
	}

	for i := 0; i < len(primaryChannels); i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("expected primary timer recoveries to start promptly")
		}
	}

	for i := 0; i < timerQueueRecoveryMaxQueuedLaunches; i++ {
		b.launchTimerStartupRestore("guild-1", fmt.Sprintf("queued-%03d", i), 0)
	}
	for _, channelID := range primaryChannels {
		b.launchTimerStartupRestore("guild-1", channelID, 0)
	}

	close(release)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		countsMux.Lock()
		rerunsComplete := true
		for _, channelID := range primaryChannels {
			if counts[channelID] < 2 {
				rerunsComplete = false
				break
			}
		}
		countsMux.Unlock()
		if rerunsComplete {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	countsMux.Lock()
	for _, channelID := range primaryChannels {
		if counts[channelID] < 2 {
			countsMux.Unlock()
			t.Fatalf("expected saturated queue rerun for %s, got %d runs", channelID, counts[channelID])
		}
	}
	countsMux.Unlock()

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		b.timerQueueRecoveriesMux.Lock()
		remaining := len(b.timerQueueRecoveries)
		b.timerQueueRecoveriesMux.Unlock()
		if remaining == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	b.timerQueueRecoveriesMux.Lock()
	remaining := len(b.timerQueueRecoveries)
	b.timerQueueRecoveriesMux.Unlock()
	t.Fatalf("expected timer queue recoveries to drain after saturated reruns, %d remaining", remaining)
}

func TestLaunchTimerStartupRestoreReturnsPromptlyWhenRecoveryQueueIsFull(t *testing.T) {
	primaryChannels := []string{"channel-a", "channel-b", "channel-c", "channel-d"}
	started := make(chan string, len(primaryChannels))
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseWorkers := func() {
		releaseOnce.Do(func() {
			close(release)
		})
	}
	t.Cleanup(releaseWorkers)

	b := newTestBot()
	var countsMux sync.Mutex
	counts := make(map[string]int)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 5,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		countsMux.Lock()
		counts[channelID]++
		call := counts[channelID]
		countsMux.Unlock()

		for _, primary := range primaryChannels {
			if channelID == primary && call == 1 {
				started <- channelID
				<-release
				break
			}
		}

		return nil, nil
	}

	for _, channelID := range primaryChannels {
		b.launchTimerStartupRestore("guild-1", channelID, 0)
	}

	for i := 0; i < len(primaryChannels); i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("expected primary timer recoveries to start promptly")
		}
	}

	for i := 0; i < timerQueueRecoveryMaxQueuedLaunches; i++ {
		b.launchTimerStartupRestore("guild-1", fmt.Sprintf("queued-%03d", i), 0)
	}

	overflowDone := make(chan struct{})
	go func() {
		b.launchTimerStartupRestore("guild-1", "overflow", 0)
		close(overflowDone)
	}()

	select {
	case <-overflowDone:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("expected overflow timer recovery launch not to block when recovery queue is full")
	}

	releaseWorkers()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		countsMux.Lock()
		overflowRuns := counts["overflow"]
		countsMux.Unlock()
		if overflowRuns > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	countsMux.Lock()
	overflowRuns := counts["overflow"]
	countsMux.Unlock()
	t.Fatalf("expected overflow timer recovery to run after queue saturation cleared, got %d runs", overflowRuns)
}

func TestLaunchTimerStartupRestoreRerunsPendingOverflowRecoveryAfterQueueSaturation(t *testing.T) {
	primaryChannels := []string{"channel-a", "channel-b", "channel-c", "channel-d"}
	started := make(chan string, len(primaryChannels))
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseWorkers := func() {
		releaseOnce.Do(func() {
			close(release)
		})
	}
	t.Cleanup(releaseWorkers)

	b := newTestBot()
	var countsMux sync.Mutex
	counts := make(map[string]int)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 5,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		countsMux.Lock()
		counts[channelID]++
		call := counts[channelID]
		countsMux.Unlock()

		for _, primary := range primaryChannels {
			if channelID == primary && call == 1 {
				started <- channelID
				<-release
				break
			}
		}

		return nil, nil
	}

	for _, channelID := range primaryChannels {
		b.launchTimerStartupRestore("guild-1", channelID, 0)
	}

	for i := 0; i < len(primaryChannels); i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("expected primary timer recoveries to start promptly")
		}
	}

	for i := 0; i < timerQueueRecoveryMaxQueuedLaunches; i++ {
		b.launchTimerStartupRestore("guild-1", fmt.Sprintf("queued-%03d", i), 0)
	}

	b.launchTimerStartupRestore("guild-1", "overflow", 0)
	b.launchTimerStartupRestore("guild-1", "overflow", 0)

	releaseWorkers()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		countsMux.Lock()
		overflowRuns := counts["overflow"]
		countsMux.Unlock()
		if overflowRuns >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	countsMux.Lock()
	overflowRuns := counts["overflow"]
	countsMux.Unlock()
	if overflowRuns != 2 {
		t.Fatalf("expected exactly two overflow recovery runs after pending rerun, got %d", overflowRuns)
	}

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		b.timerQueueRecoveriesMux.Lock()
		_, exists := b.timerQueueRecoveries["guild-1:overflow"]
		b.timerQueueRecoveriesMux.Unlock()
		if !exists {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	b.timerQueueRecoveriesMux.Lock()
	_, exists := b.timerQueueRecoveries["guild-1:overflow"]
	b.timerQueueRecoveriesMux.Unlock()
	if exists {
		t.Fatal("expected overflow recovery state to clear after pending rerun finishes")
	}
}

func TestStopClearsOverflowTimerQueueRecoveryState(t *testing.T) {
	primaryChannels := []string{"channel-a", "channel-b", "channel-c", "channel-d"}
	started := make(chan string, len(primaryChannels))
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseWorkers := func() {
		releaseOnce.Do(func() {
			close(release)
		})
	}
	t.Cleanup(releaseWorkers)

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 5,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(channelID, beforeID string) ([]*discordMessage, error) {
		for _, primary := range primaryChannels {
			if channelID == primary {
				started <- channelID
				<-release
				break
			}
		}

		return nil, nil
	}

	for _, channelID := range primaryChannels {
		b.launchTimerStartupRestore("guild-1", channelID, 0)
	}

	for i := 0; i < len(primaryChannels); i++ {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("expected primary timer recoveries to start promptly")
		}
	}

	for i := 0; i < timerQueueRecoveryMaxQueuedLaunches; i++ {
		b.launchTimerStartupRestore("guild-1", fmt.Sprintf("queued-%03d", i), 0)
	}
	b.launchTimerStartupRestore("guild-1", "overflow", 0)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.timerQueueRecoveriesMux.Lock()
		_, exists := b.timerQueueRecoveries["guild-1:overflow"]
		b.timerQueueRecoveriesMux.Unlock()
		if exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	b.timerQueueRecoveriesMux.Lock()
	_, exists := b.timerQueueRecoveries["guild-1:overflow"]
	b.timerQueueRecoveriesMux.Unlock()
	if !exists {
		t.Fatal("expected overflow timer recovery state to be registered before stop")
	}

	b.Stop()
	releaseWorkers()

	b.timerQueueRecoveriesMux.Lock()
	remaining := len(b.timerQueueRecoveries)
	b.timerQueueRecoveriesMux.Unlock()
	if remaining != 0 {
		t.Fatalf("expected stop to clear timer queue recovery state, got %d entries", remaining)
	}
}

func assertTimerQueueRecoveryLaunchWorkerExitsOnShutdown(t *testing.T, shutdown func(*Bot)) {
	t.Helper()
	b := newTestBot()
	defer b.lifecycleCancel()
	b.timerQueueRecoveryLaunchOnce.Do(func() {})
	b.timerQueueRecoveryDispatchOnce.Do(func() {})
	const guildID, channelID = "guild-1", "channel-1"

	recoveryEntered, releaseRecovery := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseRecovery) })
	defer release()
	var lookups int
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		lookups++
		if lookups == 1 {
			close(recoveryEntered)
			<-releaseRecovery
		}
		return nil, nil
	}
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		b.runTimerQueueRecoveryLaunchWorker()
	}()

	b.launchTimerStartupRestore(guildID, channelID, 0)
	requireSignal(t, recoveryEntered, "timer recovery before shutdown")
	b.launchTimerStartupRestore(guildID, channelID, 0)
	shutdown(b)
	b.launchTimerStartupRestore(guildID, channelID, 0)
	release()
	requireSignal(t, workerDone, "timer recovery worker shutdown")
	if lookups != 1 {
		t.Fatalf("configuration reads = %d; pending recovery ran after shutdown", lookups)
	}
}

func TestRunTimerQueueRecoveryLaunchWorkerExitsAfterLifecycleCancelWhilePendingIsRearmed(t *testing.T) {
	assertTimerQueueRecoveryLaunchWorkerExitsOnShutdown(t, func(b *Bot) {
		b.lifecycleCancel()
	})
}

func TestRunTimerQueueRecoveryLaunchWorkerExitsAfterStopWhilePendingIsRearmed(t *testing.T) {
	assertTimerQueueRecoveryLaunchWorkerExitsOnShutdown(t, func(b *Bot) {
		b.Stop()
	})
}

func TestRunTimerQueueRecoveryRetiresTerminalBackfillFailure(t *testing.T) {
	b := newTestBot()
	retireCalls := 0
	waitCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 4,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		retireCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected retire target: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeTimer || expectedInterval != 600 || expectedLastActivity != nil {
			return false, fmt.Errorf("unexpected retire args: mode=%s interval=%d lastActivity=%v", expectedMode, expectedInterval, expectedLastActivity)
		}
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		return false
	}

	b.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1")

	if retireCalls != 1 {
		t.Fatalf("expected 1 retirement attempt for terminal backfill failure, got %d", retireCalls)
	}
	if waitCalls != 0 {
		t.Fatalf("expected terminal backfill retirement success to stop without retry waits, got %d waits", waitCalls)
	}
}

func TestRunTimerQueueRecoveryRetiresDiscordIntervalWithAtomicQueueTeardown(t *testing.T) {
	b := newTestBot()
	retireCalls := 0
	waitCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         models.TimerCleanupMaximumIntervalSeconds + 1,
			ConfigGeneration: 4,
		}, nil
	}
	b.removeTimerConfigIfMatchesAndInvalidateMessageExpiriesFn = func(guildID, channelID string, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		retireCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected retire target: %s/%s", guildID, channelID)
		}
		if expectedInterval != models.TimerCleanupMaximumIntervalSeconds+1 || expectedConfigGeneration != 4 {
			return false, fmt.Errorf("unexpected retire snapshot interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return true, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		return false
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		t.Fatal("discord interval retirement should stop before backfill fetch")
		return nil, nil
	}

	b.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1")

	if retireCalls != 1 {
		t.Fatalf("expected 1 atomic retirement attempt for discord interval recovery, got %d", retireCalls)
	}
	if waitCalls != 0 {
		t.Fatalf("expected discord interval retirement success to stop without retry waits, got %d waits", waitCalls)
	}
}

func TestRunTimerQueueRecoveryRetriesWhenTerminalBackfillRetirementFails(t *testing.T) {
	b := newTestBot()
	retireCalls := 0
	waitCalls := 0
	configCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configCalls++
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 4,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(string, string, string, int, *time.Time) (bool, error) {
		retireCalls++
		return false, fmt.Errorf("db unavailable")
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		return false
	}

	outcome := b.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1")

	if retireCalls != 1 {
		t.Fatalf("expected 1 retirement attempt before retry wait, got %d", retireCalls)
	}
	if outcome != timerQueueRecoveryRetryAfterBackoff {
		t.Fatalf("expected retirement failure to request a retry after backoff, got outcome %d", outcome)
	}
	if waitCalls != 0 {
		t.Fatalf("expected the retry wait to happen outside the recovery slot, got %d in-slot waits", waitCalls)
	}
	if configCalls != 2 {
		t.Fatalf("expected config lookup plus retirement guard lookup before wait interruption, got %d", configCalls)
	}
}

func TestRunTimerQueueRecoveryStopsWhenTerminalBackfillRetirementNoOps(t *testing.T) {
	b := newTestBot()
	retireCalls := 0
	waitCalls := 0
	configCalls := 0

	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configCalls++
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         600,
			ConfigGeneration: 4,
		}, nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return nil, terminalChannelLookupError(http.StatusNotFound, 10003, "Unknown Channel")
	}
	b.removeChannelConfigIfMatchesFn = func(guildID, channelID, expectedMode string, expectedInterval int, expectedLastActivity *time.Time) (bool, error) {
		retireCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return false, fmt.Errorf("unexpected retire target: %s/%s", guildID, channelID)
		}
		if expectedMode != CleanupModeTimer || expectedInterval != 600 || expectedLastActivity != nil {
			return false, fmt.Errorf("unexpected retire args: mode=%s interval=%d lastActivity=%v", expectedMode, expectedInterval, expectedLastActivity)
		}
		return false, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		waitCalls++
		return false
	}

	b.runTimerQueueRecovery(context.Background(), "guild-1", "channel-1")

	if retireCalls != 1 {
		t.Fatalf("expected 1 retirement no-op attempt for terminal backfill failure, got %d", retireCalls)
	}
	if waitCalls != 0 {
		t.Fatalf("expected terminal backfill retirement no-op to stop without retry waits, got %d waits", waitCalls)
	}
	if configCalls != 2 {
		t.Fatalf("expected config lookup plus retirement guard lookup before no-op stop, got %d", configCalls)
	}
}

func TestRunTimerQueueRecoverySkipsWorkWhenContextCancelled(t *testing.T) {
	b := newTestBot()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("cancelled timer queue recovery should not read channel config")
		return nil, nil
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		t.Fatal("cancelled timer queue recovery should not fetch channel history")
		return nil, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("cancelled timer queue recovery should not enter retry waits")
		return false
	}

	b.runTimerQueueRecovery(ctx, "guild-1", "channel-1")
}
