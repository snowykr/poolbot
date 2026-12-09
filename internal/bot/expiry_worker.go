package bot

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	disgorest "github.com/disgoorg/disgo/rest"

	"poolbot/internal/logger"
	"poolbot/internal/models"
)

const (
	expiryWorkerMinPollDelay     = 50 * time.Millisecond
	expiryWorkerMaxPollDelay     = 500 * time.Millisecond
	expiryWorkerMaxIdlePollDelay = 5 * time.Second
	expiryWorkerReapInterval     = 15 * time.Second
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

type claimedMessageExpiryTarget struct {
	row       *models.MessageExpiry
	policy    *models.Channel
	topology  cleanupTopologyWitness
	channel   cleanupChannelTarget
	messageID string
	attempts  int
}

func newClaimedMessageExpiryTarget(expiry *models.MessageExpiry) claimedMessageExpiryTarget {
	target := claimedMessageExpiryTarget{row: expiry}
	if expiry == nil {
		return target
	}
	target.channel = cleanupChannelTarget{
		GuildID: expiry.GuildID,
		ID:      expiry.ChannelID,
	}
	target.messageID = expiry.MessageID
	target.attempts = expiry.Attempts
	return target
}

func (t claimedMessageExpiryTarget) taskKey() string {
	return t.channel.taskKey()
}

func (t claimedMessageExpiryTarget) expectedTimerIntervalSeconds() (int, bool) {
	if t.row == nil {
		return 0, false
	}

	interval := t.row.ExpiresAt.Sub(t.row.CreatedAt)
	if interval <= 0 || interval%time.Second != 0 {
		return 0, false
	}

	return int(interval / time.Second), true
}

func (t claimedMessageExpiryTarget) requiresTimerConfig() bool {
	if t.row == nil {
		return true
	}
	return t.row.Source != models.MessageExpirySourceMusicURLNotice
}

func (t claimedMessageExpiryTarget) matchesTimerConfig(config *models.Channel) (bool, error) {
	if t.row == nil {
		return false, fmt.Errorf("claimed message expiry is nil")
	}
	if config == nil || !config.Enabled {
		return false, nil
	}

	normalizedMode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil || normalizedMode != CleanupModeTimer {
		return false, nil
	}

	expectedInterval, ok := t.expectedTimerIntervalSeconds()
	if !ok {
		return false, nil
	}
	if config.Interval != expectedInterval {
		return false, nil
	}

	return normalizeTimerGeneration(config.ConfigGeneration) == normalizeTimerGeneration(t.row.ConfigGeneration), nil
}

type claimedMessageExpiryBatch struct {
	channel cleanupChannelTarget
	targets []claimedMessageExpiryTarget
}

func newClaimedMessageExpiryTargets(rows []*models.MessageExpiry) ([]claimedMessageExpiryTarget, error) {
	targets := make([]claimedMessageExpiryTarget, 0, len(rows))
	for _, row := range rows {
		target := newClaimedMessageExpiryTarget(row)
		if target.row == nil {
			return nil, fmt.Errorf("claimed message expiry is nil")
		}
		targets = append(targets, target)
	}
	return targets, nil
}

func newClaimedMessageExpiryBatchFromTargets(targets []claimedMessageExpiryTarget) claimedMessageExpiryBatch {
	batch := claimedMessageExpiryBatch{targets: append([]claimedMessageExpiryTarget(nil), targets...)}
	if len(batch.targets) == 0 || batch.targets[0].row == nil {
		return batch
	}
	batch.channel = batch.targets[0].channel
	return batch
}

func (b claimedMessageExpiryBatch) messageIDs() []string {
	messageIDs := make([]string, 0, len(b.targets))
	for _, target := range b.targets {
		if target.messageID == "" {
			continue
		}
		messageIDs = append(messageIDs, target.messageID)
	}
	return messageIDs
}

func rowsFromClaimedMessageExpiryTargets(targets []claimedMessageExpiryTarget) []*models.MessageExpiry {
	rows := make([]*models.MessageExpiry, 0, len(targets))
	for _, target := range targets {
		if target.row == nil {
			continue
		}
		rows = append(rows, target.row)
	}
	return rows
}

func (b *Bot) processClaimedMessageExpiries(ctx context.Context, claimed []*models.MessageExpiry) error {
	if len(claimed) == 0 {
		return nil
	}

	targets, err := newClaimedMessageExpiryTargets(claimed)
	if err != nil {
		return err
	}

	timerTargets, notices := targets[:0], make([]claimedMessageExpiryTarget, 0)
	for _, target := range targets {
		if target.requiresTimerConfig() {
			timerTargets = append(timerTargets, target)
		} else {
			notices = append(notices, target)
		}
	}

	processingErr := b.processClaimedTimerExpiries(ctx, timerTargets)
	for _, batch := range groupClaimedMessageExpiryTargetBatches(notices) {
		if err := ctx.Err(); err != nil {
			return errors.Join(processingErr, err)
		}
		processingErr = errors.Join(processingErr, b.deleteReadyClaimedMessageExpiryBatch(ctx, batch, nil))
	}
	return processingErr
}

func (b *Bot) processClaimedTimerExpiries(ctx context.Context, targets []claimedMessageExpiryTarget) error {
	currentTargets, staleTargets, err := b.partitionClaimedMessageExpiryTargetsByCurrentTimerConfig(targets)
	if err != nil {
		return err
	}
	staleTargets = slices.DeleteFunc(staleTargets, func(target claimedMessageExpiryTarget) bool {
		return !b.cleanupTopologyMatches(target.topology)
	})
	if len(staleTargets) > 0 {
		if _, err := b.deleteClaimedMessageExpiryTargets(ctx, staleTargets); err != nil {
			return err
		}
	}
	if len(currentTargets) == 0 {
		return nil
	}

	var authorizeTimerDelete timerExpiryDeleteAuthorizer
	if b.db != nil {
		authorizeTimerDelete = b.db.AuthorizeClaimedTimerMessageExpiriesForDelete
	}
	batches := groupClaimedMessageExpiryTargetBatches(currentTargets)
	for _, batch := range batches {
		if err := ctx.Err(); err != nil {
			return err
		}

		if err := b.deleteReadyClaimedMessageExpiryBatch(ctx, batch, authorizeTimerDelete); err != nil {
			return err
		}
	}

	return nil
}

func (b *Bot) partitionClaimedMessageExpiryTargetsByCurrentTimerConfig(targets []claimedMessageExpiryTarget) ([]claimedMessageExpiryTarget, []claimedMessageExpiryTarget, error) {
	current := make([]claimedMessageExpiryTarget, 0, len(targets))
	stale := make([]claimedMessageExpiryTarget, 0)
	type channelConfigSnapshot struct {
		config   *models.Channel
		topology cleanupTopologyWitness
		open     bool
	}
	configCache := make(map[string]channelConfigSnapshot)
	hasConfigStore := b.getChannelConfigFn != nil || b.db != nil
	for _, target := range targets {
		if !target.requiresTimerConfig() {
			current = append(current, target)
			continue
		}

		key := target.taskKey()
		snapshot, loaded := configCache[key]
		if !loaded {
			snapshot.topology, snapshot.open = b.captureCleanupTopology(key)
			if snapshot.open && hasConfigStore {
				var err error
				snapshot.config, err = b.getChannelConfig(target.channel.GuildID, target.channel.ID)
				if err != nil && b.cleanupTopologyMatches(snapshot.topology) {
					return nil, nil, fmt.Errorf("failed to get current channel config for claimed message expiry %d: %w", target.row.ID, err)
				}
			}
			configCache[key] = snapshot
		}
		if !snapshot.open || !b.cleanupTopologyMatches(snapshot.topology) {
			continue
		}
		target.topology = snapshot.topology
		if !hasConfigStore {
			current = append(current, target)
			continue
		}

		matches, err := target.matchesTimerConfig(snapshot.config)
		if err != nil {
			return nil, nil, err
		}
		if matches {
			target.policy = snapshot.config
			current = append(current, target)
			continue
		}
		stale = append(stale, target)
	}

	return current, stale, nil
}

type timerExpiryDeleteAuthorizer func(context.Context, []*models.MessageExpiry, int64) ([]*models.MessageExpiry, error)

func (b *Bot) deleteReadyClaimedMessageExpiryBatch(ctx context.Context, batch claimedMessageExpiryBatch, authorizeTimerDelete timerExpiryDeleteAuthorizer) error {
	if len(batch.targets) == 0 {
		return nil
	}

	first := batch.targets[0]
	if !first.requiresTimerConfig() {
		if len(batch.targets) != 1 {
			return nil
		}
		return b.deleteClaimedMusicNotice(ctx, first)
	}

	// Keep the witness from before the timer policy read through every request.
	// Never recapture after waiting: that could authorize old work in a new lifetime.
	topology := first.topology
	if topology.scope != (cleanupTopologyScope{guildID: batch.channel.GuildID, channelID: batch.channel.ID}) {
		return nil
	}
	taskKey := batch.channel.taskKey()
	var observedPolicy *models.Channel
	for _, target := range batch.targets {
		if target.topology != topology || target.taskKey() != taskKey || !target.requiresTimerConfig() {
			return nil
		}
		if observedPolicy == nil && target.policy != nil {
			snapshot := *target.policy
			observedPolicy = &snapshot
		}
	}

	// These preflights can drop rows that have already lost their lease. Once
	// the executor builds a request, its final guard must approve the whole set.
	preflight := func(targets []claimedMessageExpiryTarget) ([]claimedMessageExpiryTarget, error) {
		if !b.cleanupTopologyMatches(topology) {
			return nil, nil
		}
		authorized, err := b.authorizeClaimedMessageExpiryTargetsForDelete(ctx, targets)
		if !b.cleanupTopologyMatches(topology) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		for _, target := range authorized {
			if target.taskKey() != taskKey || !target.requiresTimerConfig() {
				return nil, nil
			}
		}
		return authorized, nil
	}
	authorizedTargets, err := preflight(batch.targets)
	if err != nil || len(authorizedTargets) == 0 {
		return err
	}
	authorizedTargets, err = preflight(authorizedTargets)
	if err != nil || len(authorizedTargets) == 0 {
		return err
	}

	authorizedBatch := newClaimedMessageExpiryBatchFromTargets(authorizedTargets)
	messageIDs := authorizedBatch.messageIDs()
	var results []messageDeleteResult
	var dispatchErr error
	// Detailed delete hooks replace the whole executor in DB-less tests only.
	if authorizeTimerDelete == nil && b.db == nil &&
		(b.deleteChannelMessagesDetailedTargetFn != nil || b.deleteChannelMessagesDetailedFn != nil) {
		if !b.cleanupTopologyMatches(topology) {
			return nil
		}
		results = b.deleteChannelMessagesDetailedTarget(authorizedBatch.channel, messageIDs)
	} else {
		policy := b.timerExpiryDeletePolicy(ctx, topology, observedPolicy, authorizedTargets, authorizeTimerDelete)
		report, err := b.executeMessageDeletesContext(ctx, authorizedBatch.channel, messageIDs, policy)
		results, dispatchErr = report.results, err
	}
	var rejected *cleanupMessageDispatchRejected
	locallyRefused := errors.As(dispatchErr, &rejected) && rejected.cause == nil
	deleteByMessageID := make(map[string]messageDeleteResult, len(results))
	for _, result := range results {
		deleteByMessageID[result.messageID] = result
	}

	type retryGroupKey struct {
		retryDelay  time.Duration
		errorReason string
	}

	var successful, denied, unattempted []claimedMessageExpiryTarget
	retryGroups := make(map[retryGroupKey][]claimedMessageExpiryTarget)
	retryOrder := make([]retryGroupKey, 0)
	failedGroups := make(map[string][]claimedMessageExpiryTarget)
	failedOrder := make([]string, 0)
	for _, target := range authorizedBatch.targets {
		if target.row == nil {
			return fmt.Errorf("authorized claimed message expiry target is nil")
		}
		result, ok := deleteByMessageID[target.messageID]
		if !ok {
			if locallyRefused {
				unattempted = append(unattempted, target)
				continue
			}
			result = messageDeleteResult{
				outcome:     messageDeleteOutcomeRetry,
				retryDelay:  computeExpiryRetryDelay(target.attempts),
				errorReason: "delete wrapper returned no result",
			}
			if dispatchErr != nil {
				result.errorReason = dispatchErr.Error()
			}
		}

		if observedPolicy != nil && target.requiresTimerConfig() && classifyDiscordRequestFailure(result.err) == discordRequestFailureAccessDenied {
			denied = append(denied, target)
			continue
		}

		switch result.outcome {
		case messageDeleteOutcomeDeleted, messageDeleteOutcomeUnknown:
			successful = append(successful, target)
		case messageDeleteOutcomeRetry:
			retryDelay := result.retryDelay
			if retryDelay <= 0 {
				retryDelay = computeExpiryRetryDelay(target.attempts)
			}
			key := retryGroupKey{retryDelay: retryDelay, errorReason: result.errorReason}
			if _, seen := retryGroups[key]; !seen {
				retryOrder = append(retryOrder, key)
			}
			retryGroups[key] = append(retryGroups[key], target)
		case messageDeleteOutcomeFailed:
			if _, seen := failedGroups[result.errorReason]; !seen {
				failedOrder = append(failedOrder, result.errorReason)
			}
			failedGroups[result.errorReason] = append(failedGroups[result.errorReason], target)
		}
	}

	interrupted := dispatchErr != nil
	if locallyRefused {
		dispatchErr = nil
	}
	// Settle earlier Discord successes before releasing any interrupted rows.
	if interrupted && len(successful) > 0 {
		if _, err := b.deleteClaimedMessageExpiryTargets(ctx, successful); err != nil {
			return errors.Join(dispatchErr, err)
		}
		successful = nil
	}

	for _, key := range retryOrder {
		if _, err := b.releaseClaimedMessageExpiryTargets(ctx, retryGroups[key], key.retryDelay, key.errorReason); err != nil {
			return errors.Join(dispatchErr, err)
		}
	}

	for _, errorReason := range failedOrder {
		if _, err := b.markClaimedMessageExpiryTargetsFailed(ctx, failedGroups[errorReason], errorReason); err != nil {
			return errors.Join(dispatchErr, err)
		}
	}

	if len(successful) > 0 {
		if _, err := b.deleteClaimedMessageExpiryTargets(ctx, successful); err != nil {
			return err
		}
	}

	if len(denied) > 0 {
		// Do not advance the denial budget once the policy's scope is fenced.
		if b.cleanupTopologyMatches(topology) {
			if _, err := b.recordCleanupPermissionDenial(ctx, observedPolicy); err != nil {
				return errors.Join(dispatchErr, err)
			}
		}
		// The channel policy, not a per-message retry delay, holds these rows.
		// A newer policy or an already-advanced denial round owns the next attempt.
		if _, err := b.releaseClaimedMessageExpiryTargets(ctx, denied, 0, "cleanup permission denied"); err != nil {
			return errors.Join(dispatchErr, err)
		}
	}

	if len(unattempted) > 0 {
		// A hold may have already returned these rows to pending. The same token
		// CAS also leaves any row retokened by a different owner alone.
		_, err := b.releaseClaimedMessageExpiryTargets(ctx, unattempted, 0, "timer expiry delete no longer authorized")
		return err
	}
	return dispatchErr
}

func (b *Bot) timerExpiryDeletePolicy(ctx context.Context, topology cleanupTopologyWitness, observedPolicy *models.Channel, targets []claimedMessageExpiryTarget, authorize timerExpiryDeleteAuthorizer) singleMessageDeletePolicy {
	rowsByMessageID := make(map[string]*models.MessageExpiry, len(targets))
	for _, target := range targets {
		rowsByMessageID[target.messageID] = target.row
	}
	return singleMessageDeletePolicy{dispatchForRequest: func(messageIDs []string) *cleanupMessageDispatch {
		return &cleanupMessageDispatch{ctx: ctx, checkPolicy: func() (bool, error) {
			if !b.cleanupTopologyMatches(topology) {
				return false, nil
			}
			if authorize == nil {
				// Legacy DB-less tests may inject the exact delete operation. Never
				// let a missing authorizer send through the real Discord runtime.
				if b.db == nil && ((len(messageIDs) == 1 && (b.deleteSingleMessageTargetFn != nil || b.deleteSingleMessageFn != nil)) ||
					(len(messageIDs) > 1 && (b.bulkDeleteMessagesTargetFn != nil || b.bulkDeleteMessagesFn != nil))) {
					return true, nil
				}
				return false, fmt.Errorf("timer expiry delete authorizer is unavailable")
			}
			if observedPolicy == nil {
				return false, nil
			}
			allowed, err := authorizeTimerExpiryDeleteRequest(ctx, messageIDs, rowsByMessageID, observedPolicy.PolicyRevision, authorize)
			if !b.cleanupTopologyMatches(topology) {
				return false, nil
			}
			return allowed, err
		}}
	}}
}

func authorizeTimerExpiryDeleteRequest(ctx context.Context, messageIDs []string, rowsByMessageID map[string]*models.MessageExpiry, revision int64, authorize timerExpiryDeleteAuthorizer) (bool, error) {
	claimed := make([]*models.MessageExpiry, 0, len(messageIDs))
	remaining := make(map[string]*models.MessageExpiry, len(messageIDs))
	for _, messageID := range messageIDs {
		row := rowsByMessageID[messageID]
		if row == nil || row.LeaseToken == nil || *row.LeaseToken == "" || remaining[messageID] != nil {
			return false, nil
		}
		claimed = append(claimed, row)
		remaining[messageID] = row
	}
	rows, err := authorize(ctx, claimed, revision)
	if err != nil {
		return false, err
	}
	// An already-built bulk request cannot be shrunk to an authorized subset.
	for _, row := range rows {
		if row == nil || !matchesClaimedMessageExpiryLease(row, remaining[row.MessageID]) {
			return false, nil
		}
		delete(remaining, row.MessageID)
	}
	return len(remaining) == 0, nil
}

func matchesClaimedMessageExpiryLease(row, original *models.MessageExpiry) bool {
	return row != nil && original != nil && row.LeaseToken != nil && original.LeaseToken != nil &&
		*original.LeaseToken != "" && *row.LeaseToken == *original.LeaseToken && row.ID == original.ID &&
		row.GuildID == original.GuildID && row.ChannelID == original.ChannelID && row.MessageID == original.MessageID &&
		row.ConfigGeneration == original.ConfigGeneration && row.Source == original.Source
}

func (b *Bot) deleteClaimedMusicNotice(ctx context.Context, target claimedMessageExpiryTarget) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	topology, open := b.captureCleanupTopology(target.taskKey())
	if !open {
		return nil
	}
	rows := []*models.MessageExpiry{target.row}
	authorize := func(ctx context.Context) (bool, error) {
		if !b.cleanupTopologyMatches(topology) {
			return false, nil
		}
		authorized, err := b.authorizeClaimedMessageExpiriesForDelete(ctx, rows)
		allowed := len(authorized) == 1 && matchesClaimedMessageExpiryLease(authorized[0], target.row)
		if !b.cleanupTopologyMatches(topology) {
			return false, nil
		}
		return allowed, err
	}
	if allowed, err := authorize(ctx); err != nil || !allowed {
		return err
	}

	// The bot can delete its own notice without Manage Messages. The second
	// exact lease check runs at each singleton dispatch, after disgo rate waits.
	requestCtx, cancel := context.WithTimeout(ctx, musicNoticeRESTTimeout)
	defer cancel()
	dispatch := &cleanupMessageDispatch{ctx: requestCtx, checkPolicy: func() (bool, error) {
		if err := requestCtx.Err(); err != nil {
			return false, err
		}
		return authorize(requestCtx)
	}}
	deleteErr := b.deleteMusicNoticeTarget(dispatch, target)
	var rejected *cleanupMessageDispatchRejected
	if errors.As(deleteErr, &rejected) {
		if rejected.cause == nil {
			return nil // The original topology or lease no longer authorizes this delete.
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		// An inconclusive recheck must not strand the original token in the
		// extended deleting lease or be classified as a Discord response.
		_, err := b.releaseClaimedMessageExpiries(ctx, rows, computeExpiryRetryDelay(target.attempts), "delete_authorization_failed")
		return errors.Join(deleteErr, err)
	}
	// Discord's typed Unknown Message or Unknown Channel proves this notice
	// is gone. A bare 404 or an access failure does not.
	var restErr *disgorest.Error
	messageGone := errors.As(deleteErr, &restErr) && restErr != nil && restErr.Response != nil &&
		restErr.Response.StatusCode == http.StatusNotFound && restErr.Code == disgorest.JSONErrorCodeUnknownMessage
	if deleteErr == nil || messageGone || musicNoticeChannelGone(deleteErr) {
		_, err := b.deleteClaimedMessageExpiries(ctx, rows)
		return err
	}

	reason := musicNoticeDiscordFailureCategory(deleteErr)
	logger.Warn("event=%q outcome=%q reason=%q", "music_notice_expiry", messageDeleteOutcomeRetry, reason)
	delay := classifyDiscordAPIError(deleteErr).retryAfter
	if delay <= 0 {
		delay = computeExpiryRetryDelay(target.attempts)
	}
	_, err := b.releaseClaimedMessageExpiries(ctx, rows, delay, reason)
	return err
}

func (b *Bot) deleteMusicNoticeTarget(dispatch *cleanupMessageDispatch, target claimedMessageExpiryTarget) error {
	if b.deleteSingleMessageTargetFn != nil || b.deleteSingleMessageFn != nil {
		return b.deleteSingleMessageTarget(dispatch, target.channel, target.messageID)
	}
	if musicNoticeDiscordID(target.channel.ID) == 0 || musicNoticeDiscordID(target.messageID) == 0 {
		return errMusicNoticeDiscordInput
	}
	err := b.deleteSingleMessageTarget(dispatch, target.channel, target.messageID)
	var rejected *cleanupMessageDispatchRejected
	if err == nil || errors.As(err, &rejected) {
		return err
	}
	return safeMusicNoticeDiscordError(err)
}

func groupClaimedMessageExpiryTargetBatches(targets []claimedMessageExpiryTarget) []claimedMessageExpiryBatch {
	ordered := append([]claimedMessageExpiryTarget(nil), targets...)
	sort.SliceStable(ordered, func(i, j int) bool {
		leftChannel := ordered[i].channel
		rightChannel := ordered[j].channel
		leftKey := leftChannel.taskKey()
		rightKey := rightChannel.taskKey()
		if leftKey != rightKey {
			return leftKey < rightKey
		}
		if leftTimer, rightTimer := ordered[i].requiresTimerConfig(), ordered[j].requiresTimerConfig(); leftTimer != rightTimer {
			return leftTimer
		}
		if !ordered[i].row.ExpiresAt.Equal(ordered[j].row.ExpiresAt) {
			return ordered[i].row.ExpiresAt.Before(ordered[j].row.ExpiresAt)
		}
		return ordered[i].row.ID < ordered[j].row.ID
	})

	var batches []claimedMessageExpiryBatch
	var current []claimedMessageExpiryTarget
	currentChannelKey := ""
	for _, target := range ordered {
		if !target.requiresTimerConfig() {
			if len(current) > 0 {
				batches = append(batches, newClaimedMessageExpiryBatchFromTargets(current))
				current = nil
			}
			batches = append(batches, newClaimedMessageExpiryBatchFromTargets([]claimedMessageExpiryTarget{target}))
			continue
		}
		channelKey := target.channel.taskKey()
		if len(current) == 0 || channelKey != currentChannelKey || target.requiresTimerConfig() != current[0].requiresTimerConfig() || len(current) >= MessageDeleteBatchSize {
			if len(current) > 0 {
				batches = append(batches, newClaimedMessageExpiryBatchFromTargets(current))
			}
			current = []claimedMessageExpiryTarget{target}
			currentChannelKey = channelKey
			continue
		}

		current = append(current, target)
	}
	if len(current) > 0 {
		batches = append(batches, newClaimedMessageExpiryBatchFromTargets(current))
	}

	return batches
}

func classifyMessageDeleteError(err error) messageDeleteClassification {
	if err == nil {
		return messageDeleteClassification{outcome: messageDeleteOutcomeDeleted}
	}

	failure := classifyDiscordRequestFailure(err)
	if failure == discordRequestFailureMessageGone {
		return messageDeleteClassification{outcome: messageDeleteOutcomeUnknown, reason: err.Error()}
	}

	info := classifyDiscordAPIError(err)
	if failure.channelUnusable() || info.statusCodeIs(http.StatusNotFound) || info.statusCodeIs(http.StatusForbidden) {
		return messageDeleteClassification{outcome: messageDeleteOutcomeFailed, reason: err.Error()}
	}

	return messageDeleteClassification{outcome: messageDeleteOutcomeRetry, retryDelay: info.retryAfter, reason: err.Error()}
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

func (b *Bot) deleteClaimedMessageExpiryTargets(ctx context.Context, targets []claimedMessageExpiryTarget) (int64, error) {
	return b.deleteClaimedMessageExpiries(ctx, rowsFromClaimedMessageExpiryTargets(targets))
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

func (b *Bot) authorizeClaimedMessageExpiryTargetsForDelete(ctx context.Context, targets []claimedMessageExpiryTarget) ([]claimedMessageExpiryTarget, error) {
	rows, err := b.authorizeClaimedMessageExpiriesForDelete(ctx, rowsFromClaimedMessageExpiryTargets(targets))
	if err != nil {
		return nil, err
	}
	return newClaimedMessageExpiryTargets(rows)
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

	return b.db.AuthorizeClaimedMessageExpiriesForDeleteContext(ctx, claimed)
}

func (b *Bot) releaseClaimedMessageExpiryTargets(ctx context.Context, targets []claimedMessageExpiryTarget, retryDelay time.Duration, lastError string) (int64, error) {
	return b.releaseClaimedMessageExpiries(ctx, rowsFromClaimedMessageExpiryTargets(targets), retryDelay, lastError)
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
	return b.db.ReleaseClaimedMessageExpiries(claimed, retryDelay, lastError)
}

func (b *Bot) markClaimedMessageExpiryTargetsFailed(ctx context.Context, targets []claimedMessageExpiryTarget, lastError string) (int64, error) {
	return b.markClaimedMessageExpiriesFailed(ctx, rowsFromClaimedMessageExpiryTargets(targets), lastError)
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

	return b.db.NextPendingMessageExpiryDueAt(ctx)
}
