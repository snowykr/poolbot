package bot

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	stdErrors "errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"poolbot/internal/logger"
	"poolbot/internal/models"

	"github.com/bwmarrin/discordgo"
)

const (
	expiryWorkerMinPollDelay     = 50 * time.Millisecond
	expiryWorkerMaxPollDelay     = 500 * time.Millisecond
	expiryWorkerMaxIdlePollDelay = 5 * time.Second
	expiryWorkerReapInterval     = 15 * time.Second
	discordErrCodeUnknownMessage = 10008
	discordErrCodeMissingAccess  = 50001
	discordErrCodeMissingPerms   = 50013
)

var expiryWorkerIDGenerator = newExpiryWorkerID

func (b *Bot) startExpiryWorker() {
	ctx := b.backgroundContext()
	if ctx.Err() != nil {
		return
	}
	if !b.hasExpiryWorkerStorage() {
		return
	}

	b.expiryWorkerMux.Lock()
	if b.expiryWorkerStarted {
		b.expiryWorkerMux.Unlock()
		return
	}
	workerID := strings.TrimSpace(b.expiryWorkerID)
	if workerID == "" {
		generatedWorkerID, err := expiryWorkerIDGenerator()
		if err != nil {
			logger.Warn("Failed to generate opaque expiry worker ID, falling back to timestamp-based ID: %v", err)
			workerID = fmt.Sprintf("expiry-worker-%d", time.Now().UTC().UnixNano())
		} else {
			workerID = generatedWorkerID
		}
		b.expiryWorkerID = workerID
	}
	b.expiryWorkerStarted = true
	b.expiryWorkerMux.Unlock()

	go b.runExpiryWorker(ctx, workerID)
}

func (b *Bot) hasExpiryWorkerStorage() bool {
	if b.db != nil {
		return true
	}

	return b.nextPendingMessageExpiryDueAtFn != nil &&
		b.claimDueMessageExpiriesFn != nil &&
		b.authorizeClaimedMessageExpiriesForDeleteFn != nil &&
		b.deleteClaimedMessageExpiriesFn != nil &&
		b.releaseClaimedMessageExpiriesFn != nil &&
		b.markClaimedMessageExpiriesFailedFn != nil &&
		b.reapExpiredMessageExpiryLeasesFn != nil
}

func (b *Bot) runExpiryWorker(ctx context.Context, workerID string) {
	nextReapAt := b.cleanupNow().Add(expiryWorkerReapInterval)
	idlePollDelay := time.Duration(0)

	for {
		if ctx.Err() != nil {
			return
		}

		now := b.cleanupNow()
		if !now.Before(nextReapAt) {
			if _, err := b.reapExpiredMessageExpiryLeases(ctx); err != nil {
				if ctx.Err() != nil {
					return
				}
				logger.Warn("Failed to reap stale message expiry leases: %v", err)
			}
			nextReapAt = now.Add(expiryWorkerReapInterval)
		}

		nextDueAt, err := b.nextPendingMessageExpiryDueAt(ctx)
		if err != nil {
			idlePollDelay = 0
			if ctx.Err() != nil {
				return
			}
			logger.Warn("Failed to query next message expiry due time: %v", err)
			if !b.waitForCleanupDelay(ctx, expiryWorkerMaxPollDelay) {
				return
			}
			continue
		}

		now = b.cleanupNow()
		if nextDueAt != nil {
			idlePollDelay = 0
			claimed, err := b.claimDueMessageExpiries(ctx, workerID)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				logger.Warn("Failed to claim due message expiries: %v", err)
				if !b.waitForCleanupDelay(ctx, expiryWorkerMinPollDelay) {
					return
				}
				continue
			}
			if len(claimed) > 0 {
				if err := b.processClaimedMessageExpiries(ctx, claimed); err != nil {
					if ctx.Err() != nil {
						return
					}
					logger.Warn("Failed to process claimed message expiries: %v", err)
					if !b.waitForCleanupDelay(ctx, expiryWorkerMinPollDelay) {
						return
					}
				}
				continue
			}
		}

		if nextDueAt == nil {
			idlePollDelay = computeExpiryWorkerIdlePollDelay(idlePollDelay)
			delay := idlePollDelay
			untilReap := nextReapAt.Sub(now)
			if untilReap > 0 && untilReap < delay {
				delay = untilReap
			}
			if !b.waitForCleanupDelay(ctx, delay) {
				return
			}
			continue
		}

		delay := computeExpiryWorkerPollDelay(now, nextDueAt)
		if !b.waitForCleanupDelay(ctx, delay) {
			return
		}
	}
}

type messageDeleteClassification struct {
	outcome    messageDeleteOutcome
	retryDelay time.Duration
	reason     string
}

func (b *Bot) processClaimedMessageExpiries(ctx context.Context, claimed []*models.MessageExpiry) error {
	if len(claimed) == 0 {
		return nil
	}

	currentClaims, staleClaims, err := b.partitionClaimedMessageExpiriesByCurrentTimerConfig(claimed)
	if err != nil {
		return err
	}
	if len(staleClaims) > 0 {
		if _, err := b.deleteClaimedMessageExpiries(ctx, staleClaims); err != nil {
			return err
		}
	}
	if len(currentClaims) == 0 {
		return nil
	}

	batches := groupClaimedMessageExpiryBatches(currentClaims)
	for _, batch := range batches {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := b.deleteReadyClaimedMessageExpiryBatch(ctx, batch); err != nil {
			return err
		}
	}

	return nil
}

func (b *Bot) partitionClaimedMessageExpiriesByCurrentTimerConfig(claimed []*models.MessageExpiry) ([]*models.MessageExpiry, []*models.MessageExpiry, error) {
	current := make([]*models.MessageExpiry, 0, len(claimed))
	stale := make([]*models.MessageExpiry, 0)
	type channelConfigKey struct {
		guildID   string
		channelID string
	}
	configCache := make(map[channelConfigKey]*models.Channel)
	configLoaded := make(map[channelConfigKey]bool)
	for _, expiry := range claimed {
		if expiry == nil {
			return nil, nil, fmt.Errorf("claimed message expiry is nil")
		}

		var config *models.Channel
		if b.getChannelConfigFn != nil || b.db != nil {
			key := channelConfigKey{guildID: expiry.GuildID, channelID: expiry.ChannelID}
			if !configLoaded[key] {
				loadedConfig, err := b.getChannelConfig(expiry.GuildID, expiry.ChannelID)
				if err != nil {
					return nil, nil, fmt.Errorf("failed to get current channel config for claimed message expiry %d: %w", expiry.ID, err)
				}
				configCache[key] = loadedConfig
				configLoaded[key] = true
			}
			config = configCache[key]
		}

		matches, err := b.claimedMessageExpiryMatchesTimerConfig(expiry, config)
		if err != nil {
			return nil, nil, err
		}
		if matches {
			current = append(current, expiry)
			continue
		}
		stale = append(stale, expiry)
	}

	return current, stale, nil
}

func (b *Bot) deleteReadyClaimedMessageExpiryBatch(ctx context.Context, batch []*models.MessageExpiry) error {
	if len(batch) == 0 {
		return nil
	}

	authorized, err := b.authorizeClaimedMessageExpiriesForDelete(ctx, batch)
	if err != nil {
		return err
	}
	if len(authorized) == 0 {
		return nil
	}

	// Re-authorize immediately before the Discord delete so we refresh the deleting
	// lease and drop any rows that lost ownership between the initial claim check
	// and the external side effect.
	authorized, err = b.authorizeClaimedMessageExpiriesForDelete(ctx, authorized)
	if err != nil {
		return err
	}
	if len(authorized) == 0 {
		return nil
	}

	messageIDs := make([]string, 0, len(authorized))
	for _, expiry := range authorized {
		messageIDs = append(messageIDs, expiry.MessageID)
	}

	results := b.deleteChannelMessagesDetailed(authorized[0].ChannelID, messageIDs)
	deleteByMessageID := make(map[string]messageDeleteResult, len(results))
	for _, result := range results {
		deleteByMessageID[result.messageID] = result
	}

	type retryGroupKey struct {
		retryDelay  time.Duration
		errorReason string
	}

	var successful []*models.MessageExpiry
	retryGroups := make(map[retryGroupKey][]*models.MessageExpiry)
	retryOrder := make([]retryGroupKey, 0)
	failedGroups := make(map[string][]*models.MessageExpiry)
	failedOrder := make([]string, 0)
	for _, expiry := range authorized {
		result, ok := deleteByMessageID[expiry.MessageID]
		if !ok {
			result = messageDeleteResult{
				outcome:     messageDeleteOutcomeRetry,
				retryDelay:  computeExpiryRetryDelay(expiry.Attempts),
				errorReason: "delete wrapper returned no result",
			}
		}

		switch result.outcome {
		case messageDeleteOutcomeDeleted, messageDeleteOutcomeUnknown:
			successful = append(successful, expiry)
		case messageDeleteOutcomeRetry:
			retryDelay := result.retryDelay
			if retryDelay <= 0 {
				retryDelay = computeExpiryRetryDelay(expiry.Attempts)
			}
			key := retryGroupKey{retryDelay: retryDelay, errorReason: result.errorReason}
			if _, seen := retryGroups[key]; !seen {
				retryOrder = append(retryOrder, key)
			}
			retryGroups[key] = append(retryGroups[key], expiry)
		case messageDeleteOutcomeFailed:
			if _, seen := failedGroups[result.errorReason]; !seen {
				failedOrder = append(failedOrder, result.errorReason)
			}
			failedGroups[result.errorReason] = append(failedGroups[result.errorReason], expiry)
		}
	}

	for _, key := range retryOrder {
		if _, err := b.releaseClaimedMessageExpiries(ctx, retryGroups[key], key.retryDelay, key.errorReason); err != nil {
			return err
		}
	}

	for _, errorReason := range failedOrder {
		if _, err := b.markClaimedMessageExpiriesFailed(ctx, failedGroups[errorReason], errorReason); err != nil {
			return err
		}
	}

	if len(successful) > 0 {
		if _, err := b.deleteClaimedMessageExpiries(ctx, successful); err != nil {
			return err
		}
	}

	return nil
}

func (b *Bot) claimedMessageExpiryMatchesTimerConfig(expiry *models.MessageExpiry, config *models.Channel) (bool, error) {
	if expiry == nil {
		return false, fmt.Errorf("claimed message expiry is nil")
	}
	if b.getChannelConfigFn == nil && b.db == nil {
		return true, nil
	}
	if config == nil || !config.Enabled {
		return false, nil
	}

	normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil || normalizedMode != CleanupModeTimer {
		return false, nil
	}

	expectedInterval, ok := messageExpiryExpectedTimerIntervalSeconds(expiry)
	if !ok {
		return false, nil
	}

	if config.Interval != expectedInterval {
		return false, nil
	}

	return normalizeTimerGeneration(config.ConfigGeneration) == normalizeTimerGeneration(expiry.ConfigGeneration), nil
}

func messageExpiryExpectedTimerIntervalSeconds(expiry *models.MessageExpiry) (int, bool) {
	if expiry == nil {
		return 0, false
	}

	interval := expiry.ExpiresAt.Sub(expiry.CreatedAt)
	if interval <= 0 || interval%time.Second != 0 {
		return 0, false
	}

	return int(interval / time.Second), true
}

func groupClaimedMessageExpiryBatches(claimed []*models.MessageExpiry) [][]*models.MessageExpiry {
	ordered := append([]*models.MessageExpiry(nil), claimed...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].ChannelID != ordered[j].ChannelID {
			return ordered[i].ChannelID < ordered[j].ChannelID
		}
		if !ordered[i].ExpiresAt.Equal(ordered[j].ExpiresAt) {
			return ordered[i].ExpiresAt.Before(ordered[j].ExpiresAt)
		}
		return ordered[i].ID < ordered[j].ID
	})

	var batches [][]*models.MessageExpiry
	var current []*models.MessageExpiry
	currentChannelID := ""
	for _, expiry := range ordered {
		if len(current) == 0 || expiry.ChannelID != currentChannelID || len(current) >= MessageDeleteBatchSize {
			if len(current) > 0 {
				batches = append(batches, current)
			}
			current = []*models.MessageExpiry{expiry}
			currentChannelID = expiry.ChannelID
			continue
		}

		current = append(current, expiry)
	}
	if len(current) > 0 {
		batches = append(batches, current)
	}

	return batches
}

func classifyMessageDeleteError(err error) messageDeleteClassification {
	if err == nil {
		return messageDeleteClassification{outcome: messageDeleteOutcomeDeleted}
	}

	var restErr *discordgo.RESTError
	if stdErrors.As(err, &restErr) {
		if isUnknownMessageDeleteError(restErr) {
			return messageDeleteClassification{outcome: messageDeleteOutcomeUnknown, reason: err.Error()}
		}
		if isPermanentMessageDeleteError(restErr) {
			return messageDeleteClassification{outcome: messageDeleteOutcomeFailed, reason: err.Error()}
		}
		if retryDelay, ok := retryAfterFromRESTError(restErr); ok {
			return messageDeleteClassification{outcome: messageDeleteOutcomeRetry, retryDelay: retryDelay, reason: err.Error()}
		}
		if restErr.Response != nil && restErr.Response.StatusCode >= 500 {
			return messageDeleteClassification{outcome: messageDeleteOutcomeRetry, retryDelay: 0, reason: err.Error()}
		}
	}

	return messageDeleteClassification{outcome: messageDeleteOutcomeRetry, retryDelay: 0, reason: err.Error()}
}

func isUnknownMessageDeleteError(restErr *discordgo.RESTError) bool {
	if restErr == nil {
		return false
	}
	return restErr.Message != nil && restErr.Message.Code == discordErrCodeUnknownMessage
}

func isPermanentMessageDeleteError(restErr *discordgo.RESTError) bool {
	if restErr == nil {
		return false
	}
	if restErr.Message != nil {
		switch restErr.Message.Code {
		case discordErrCodeUnknownChannel, discordErrCodeMissingAccess, discordErrCodeMissingPerms:
			return true
		}
	}
	if restErr.Response == nil {
		return false
	}
	return restErr.Response.StatusCode == http.StatusNotFound || restErr.Response.StatusCode == http.StatusForbidden
}

func retryAfterFromRESTError(restErr *discordgo.RESTError) (time.Duration, bool) {
	if restErr == nil || restErr.Response == nil {
		return 0, false
	}
	if restErr.Response.StatusCode != http.StatusTooManyRequests {
		return 0, false
	}

	for _, key := range []string{"Retry-After", "X-RateLimit-Reset-After"} {
		value := strings.TrimSpace(restErr.Response.Header.Get(key))
		if value == "" {
			continue
		}
		seconds, err := strconv.ParseFloat(value, 64)
		if err != nil {
			continue
		}
		delay := time.Duration(seconds * float64(time.Second))
		if delay <= 0 {
			continue
		}
		return delay, true
	}

	return 0, false
}

func computeExpiryRetryDelay(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}

	delay := ExpiryRetryInitialDelay
	for attempt := 1; attempt < attempts; attempt++ {
		if delay >= ExpiryRetryMaxDelay {
			return ExpiryRetryMaxDelay
		}
		if delay > ExpiryRetryMaxDelay/2 {
			return ExpiryRetryMaxDelay
		}
		delay *= 2
	}
	if delay > ExpiryRetryMaxDelay {
		return ExpiryRetryMaxDelay
	}
	return delay
}

func computeExpiryWorkerPollDelay(now time.Time, nextDueAt *time.Time) time.Duration {
	if nextDueAt == nil {
		return expiryWorkerMaxPollDelay
	}

	delay := nextDueAt.Sub(now)
	if delay > expiryWorkerMaxPollDelay {
		return expiryWorkerMaxPollDelay
	}
	if delay < expiryWorkerMinPollDelay {
		return expiryWorkerMinPollDelay
	}

	return delay
}

func computeExpiryWorkerIdlePollDelay(previous time.Duration) time.Duration {
	if previous < expiryWorkerMaxPollDelay {
		return expiryWorkerMaxPollDelay
	}

	delay := previous * 2
	if delay > expiryWorkerMaxIdlePollDelay {
		return expiryWorkerMaxIdlePollDelay
	}

	return delay
}

func (b *Bot) claimDueMessageExpiries(ctx context.Context, workerID string) ([]*models.MessageExpiry, error) {
	if b.claimDueMessageExpiriesFn != nil {
		return b.claimDueMessageExpiriesFn(ctx, workerID)
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if b.db == nil {
		return nil, fmt.Errorf("database is unavailable")
	}

	return b.db.ClaimDueMessageExpiries(workerID)
}

func newExpiryWorkerID() (string, error) {
	bytes := make([]byte, 16)
	if _, err := rand.Read(bytes); err != nil {
		return "", err
	}

	return "expiry-worker-" + hex.EncodeToString(bytes), nil
}

func (b *Bot) deleteClaimedMessageExpiries(ctx context.Context, claimed []*models.MessageExpiry) (int64, error) {
	if b.deleteClaimedMessageExpiriesFn != nil {
		return b.deleteClaimedMessageExpiriesFn(ctx, claimed)
	}
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if b.db == nil {
		return 0, fmt.Errorf("database is unavailable")
	}

	return b.db.DeleteClaimedMessageExpiries(claimed)
}

func (b *Bot) authorizeClaimedMessageExpiriesForDelete(ctx context.Context, claimed []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
	if b.authorizeClaimedMessageExpiriesForDeleteFn != nil {
		return b.authorizeClaimedMessageExpiriesForDeleteFn(ctx, claimed)
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if b.db == nil {
		return nil, fmt.Errorf("database is unavailable")
	}

	return b.db.AuthorizeClaimedMessageExpiriesForDelete(claimed)
}

func (b *Bot) releaseClaimedMessageExpiries(ctx context.Context, claimed []*models.MessageExpiry, retryDelay time.Duration, lastError string) (int64, error) {
	if b.releaseClaimedMessageExpiriesFn != nil {
		return b.releaseClaimedMessageExpiriesFn(ctx, claimed, retryDelay, lastError)
	}
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if b.db == nil {
		return 0, fmt.Errorf("database is unavailable")
	}
	if retryDelay <= 0 {
		retryDelay = computeExpiryRetryDelay(maxClaimAttempts(claimed))
	}

	return b.db.ReleaseClaimedMessageExpiries(claimed, retryDelay, lastError)
}

func (b *Bot) markClaimedMessageExpiriesFailed(ctx context.Context, claimed []*models.MessageExpiry, lastError string) (int64, error) {
	if b.markClaimedMessageExpiriesFailedFn != nil {
		return b.markClaimedMessageExpiriesFailedFn(ctx, claimed, lastError)
	}
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if b.db == nil {
		return 0, fmt.Errorf("database is unavailable")
	}

	return b.db.MarkClaimedMessageExpiriesFailed(claimed, lastError)
}

func maxClaimAttempts(claimed []*models.MessageExpiry) int {
	maxAttempts := 0
	for _, expiry := range claimed {
		if expiry != nil && expiry.Attempts > maxAttempts {
			maxAttempts = expiry.Attempts
		}
	}
	return maxAttempts
}

func (b *Bot) reapExpiredMessageExpiryLeases(ctx context.Context) (int64, error) {
	if b.reapExpiredMessageExpiryLeasesFn != nil {
		return b.reapExpiredMessageExpiryLeasesFn(ctx)
	}
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if b.db == nil {
		return 0, fmt.Errorf("database is unavailable")
	}

	return b.db.ReapExpiredMessageExpiryLeases()
}

func (b *Bot) nextPendingMessageExpiryDueAt(ctx context.Context) (*time.Time, error) {
	if b.nextPendingMessageExpiryDueAtFn != nil {
		return b.nextPendingMessageExpiryDueAtFn(ctx)
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if b.db == nil {
		return nil, fmt.Errorf("database is unavailable")
	}

	var nextDueAt time.Time
	err := b.db.DB().QueryRowContext(ctx, `
		SELECT GREATEST(available_at, expires_at) AS due_at
		FROM message_expiries
		WHERE state = 'pending'
		ORDER BY GREATEST(available_at, expires_at), id
		LIMIT 1
	`).Scan(&nextDueAt)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to query next pending message expiry due time: %w", err)
	}

	nextDueAt = normalizeTimestamp(nextDueAt)
	return &nextDueAt, nil
}
