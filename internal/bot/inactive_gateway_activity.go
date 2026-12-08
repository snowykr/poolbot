package bot

import (
	"context"
	"fmt"
	"strings"
	"time"

	"poolbot/internal/logger"
	"poolbot/internal/models"
)

func (b *Bot) admitInactiveGatewayActivity(fence *inactiveActivityFence, activity messageCreateHandle, musicURL musicURLMessageHandle, tts ttsIngressMessageHandle) {
	guildID := strings.TrimSpace(activity.guildID)
	if guildID == "0" {
		guildID = "" // The typed gateway renders an unset snowflake as zero.
	}
	channelID := strings.TrimSpace(activity.channelID)
	messageID := strings.TrimSpace(activity.messageID)
	if channelID == "" || channelID == "0" || messageID == "" || messageID == "0" {
		return
	}
	selfUserID := strings.TrimSpace(activity.selfUserID)
	if selfUserID == "" && activity.authorIsBot {
		selfUserID = b.ownedBotUserID()
	}
	if selfUserID != "" && activity.authorID == selfUserID {
		return
	}
	var humanAt time.Time
	if !activity.authorIsBot {
		humanAt = normalizeTimestamp(b.cleanupNow())
	}

	// Publish the receipt, then reserve both routing lanes before exposing the
	// record to its channel drain. This lock covers no policy or Discord I/O.
	b.inactiveActivityIngressMux.Lock()
	defer b.inactiveActivityIngressMux.Unlock()
	if b.backgroundContext().Err() != nil {
		return
	}
	target := cleanupChannelTarget{GuildID: guildID, ID: channelID}
	if guildID == "" {
		if s := fence.snapshot(channelID); s.registered {
			target.GuildID = s.guildID
		}
	}
	credit := fence.admit(target.GuildID, channelID, humanAt, true)
	if credit == nil {
		// Saturation leaves the appropriate exact or overflow witness dirty.
		// Do not admit routing effects without a credit to process this receipt.
		b.signalInactiveActivityRecovery()
		return
	}

	var startRouting, abandonRouting func()
	if guildID != "" && !activity.authorIsBot {
		startRouting, abandonRouting = b.reserveInactiveGatewayRouting(guildID, activity, musicURL, tts)
	}
	// The queue serializes run and abandonment. Consume these callbacks once,
	// independently of the cleanup credit and its exact message ID.
	finishRouting := func(forward bool) {
		finish := abandonRouting
		if forward && startRouting != nil {
			finish = startRouting
		}
		startRouting, abandonRouting = nil, nil
		if finish != nil {
			finish()
		}
	}
	resolved := false
	abandon := func() {
		if !resolved {
			fence.retain(credit, humanAt, true)
		}
		finishRouting(false)
	}
	b.inactiveActivityQueue.enqueue(b, fence, channelID, credit, func(ctx context.Context) {
		resolved = b.runInactiveGatewayActivity(ctx, fence, credit, target, messageID, humanAt, finishRouting)
		if !resolved || ctx.Err() != nil {
			abandon()
			return
		}
		if fence.crossedPolicyTransition(credit) {
			fence.retain(credit, humanAt, true)
		}
		finishRouting(true)
	}, abandon, b.signalInactiveActivityRecovery)
}

func (b *Bot) reserveInactiveGatewayRouting(guildID string, activity messageCreateHandle, musicURL musicURLMessageHandle, tts ttsIngressMessageHandle) (start, abandon func()) {
	reservation, err := b.admitMessageRouting(guildID, nil)
	if err != nil {
		logger.Warn("event=%q outcome=%q guild_id=%q channel_id=%q message_id=%q error=%q", "message_routing", "routing_overload", guildID, activity.channelID, activity.messageID, err)
		return nil, nil
	}
	start, cancelMusic, admission := b.reserveMusicURLMessageIngress(musicURL, func(config *models.MusicChannel, nonMusic bool) {
		if !nonMusic {
			reservation.resolve(nil)
			return
		}
		reservation.resolve(func() {
			b.handleMusicPanelMessageCreateRepositionWithConfigHandle(&activity, config)
			b.handleTTSIngressHandle(tts)
		})
	})
	if admission == musicURLIngressNotCandidate {
		run, _ := b.ordinaryMessageRoutingWork(activity, tts)
		start = func() { reservation.resolve(run) }
	}
	return start, func() {
		reservation.resolve(nil)
		if cancelMusic != nil {
			cancelMusic()
		}
	}
}

func (b *Bot) runInactiveGatewayActivity(ctx context.Context, fence *inactiveActivityFence, credit *inactiveActivityCredit, target cleanupChannelTarget, messageID string, humanAt time.Time, finishRouting func(bool)) bool {
	needsPolicyConfirmation := false
	failures := 0
	for target.GuildID == "" && ctx.Err() == nil {
		// Startup or setup may have registered this cell since admission or
		// during backoff. Only the still-ambiguous path may look up the channel.
		s := fence.snapshot(target.ID)
		if s.cell != credit.cell {
			return false
		}
		if s.registered {
			target.GuildID = s.guildID
			break
		}
		runtime, ok := b.resolveDiscordRuntime().(discordContextChannelRuntime)
		if !ok {
			return false // Never fall back to a lookup that Stop cannot cancel.
		}
		channel, err := runtime.channelWithContext(ctx, target.ID)
		if ctx.Err() != nil {
			return false
		}
		if isExactDiscordChannelGone(err) {
			return true
		}
		if err == nil {
			switch {
			case channel == nil || channel.ID != target.ID:
				err = fmt.Errorf("channel lookup returned a different or missing channel")
			case isDiscordNonGuildChannel(channel):
				return true
			case channel.GuildID == "" || channel.GuildID == "0":
				err = fmt.Errorf("channel lookup returned a guild channel without a guild ID")
			default:
				if !fence.resolveProvisionalGuild(credit, channel.GuildID) {
					return false
				}
				target = cleanupChannelTarget{GuildID: channel.GuildID, ID: channel.ID}
				needsPolicyConfirmation = true
			}
		}
		if err != nil {
			logger.Warn("Retrying guild resolution for gateway cleanup activity in channel %s: %v", target.ID, err)
			if !b.waitForInactiveCleanupRetry(ctx, &failures) {
				return false
			}
		}
	}

	failures = 0
	for ctx.Err() == nil {
		config, err := b.readInactiveActivityReconcilePolicy(ctx, target)
		if ctx.Err() != nil {
			return false
		}
		mode := inactiveGatewayCleanupMode(target, config)
		if err == nil && needsPolicyConfirmation {
			// An exact absent or ineligible policy never adopts this cell.
			switch {
			case mode != "" && config.PolicyRevision <= 0:
				err = fmt.Errorf("cleanup policy read returned no durable revision")
			case mode != "":
				if !fence.confirmProvisionalPolicy(credit, target.GuildID) {
					return false
				}
				needsPolicyConfirmation = false
			}
		}
		if err == nil {
			switch mode {
			case CleanupModeInactive:
				if humanAt.IsZero() {
					return true // Other bots are eligible only for timer expiry.
				}
				disposition, armed, persistErr := b.persistInactiveActivity(ctx, target, humanAt, credit.crossed, nil)
				if disposition != inactiveActivityPersistenceCovered && disposition != inactiveActivityPersistenceAdvanced {
					// A CAS miss or changed mode needs a fresh classification
					// of this same receipt, not a new credit or timestamp.
					err = persistErr
					break
				}
				// Durable activity no longer needs to hold either source lane,
				// even if task replacement needs more reads or retries.
				finishRouting(ctx.Err() == nil)
				timer, converged := b.convergeInactiveActivityRuntime(ctx, target, armed)
				if timer == nil {
					return converged
				}
				// A live receipt keeps its original ID when the policy changes
				// to timer during runtime convergence.
				config = timer
				fallthrough
			case CleanupModeTimer:
				var settled bool
				settled, err = b.persistInactiveGatewayTimer(ctx, target, messageID, config)
				if settled {
					return true
				}
			default:
				return true
			}
		}
		// A retry keeps its cleanup credit and original ID, not a place in
		// either user-facing source lane. Never admit that route again.
		finishRouting(false)
		if err != nil && ctx.Err() == nil {
			logger.Warn("Retrying gateway cleanup activity for channel %s: %v", target.ID, err)
		}
		if !b.waitForInactiveCleanupRetry(ctx, &failures) {
			return false
		}
	}
	return false
}

func inactiveGatewayCleanupMode(target cleanupChannelTarget, config *models.Channel) string {
	if config == nil || !config.Enabled || config.GuildID != target.GuildID || config.ChannelID != target.ID {
		return ""
	}
	mode, err := normalizePersistedCleanupConfig(config.Option, config.Interval)
	if err != nil {
		return ""
	}
	return mode
}

func (b *Bot) persistInactiveGatewayTimer(ctx context.Context, target cleanupChannelTarget, messageID string, config *models.Channel) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	createdAt, err := messageSnowflakeTimestamp(messageID)
	if err != nil {
		logger.Warn("Skipping timer expiry enqueue for message %s in channel %s due to invalid snowflake timestamp: %v", messageID, target.ID, err)
		return true, nil
	}
	createdAt = normalizeTimestamp(createdAt)
	expiresAt := createdAt.Add(time.Duration(config.Interval) * time.Second)
	scope := timerQueueRecoveryScope{policyRevision: config.PolicyRevision, configGeneration: config.ConfigGeneration}
	if !scope.isScoped() {
		return false, fmt.Errorf("missing exact timer policy version")
	}
	_, err = b.ensureTimerRecoveryExpiry(ctx, &models.MessageExpiry{
		GuildID:          target.GuildID,
		ChannelID:        target.ID,
		MessageID:        messageID,
		Source:           models.MessageExpirySourceUserMessage,
		CreatedAt:        createdAt,
		ExpiresAt:        expiresAt,
		AvailableAt:      expiresAt,
		ConfigGeneration: config.ConfigGeneration,
	}, config.Interval, scope)
	if err != nil {
		return false, err
	}
	// A no-op insert can mean an already-current expiry or a stale policy.
	// Revalidate even after an insert: the policy may have moved since commit.
	current, err := b.readInactiveActivityReconcilePolicy(ctx, target)
	if err != nil {
		return false, err
	}
	if inactiveGatewayCleanupMode(target, current) == CleanupModeTimer {
		if scope.matches(current) && current.Interval == config.Interval {
			return true, nil
		}
		if ctx.Err() == nil && current.PermissionSuspendedAt == nil && (current.PolicyRevision != 0 || current.ConfigGeneration != 0) {
			// Use the bounded, exact-policy backfill lane. The live record
			// still retries independently and keeps its original message ID.
			b.launchReactivatedTimerRestore(target, current)
		}
	}
	return false, nil
}

// History and policy recovery have no exact message ID to carry into timer mode.
func (b *Bot) convergeInactiveGatewayRuntime(ctx context.Context, target cleanupChannelTarget, armed *models.Channel) bool {
	_, converged := b.convergeInactiveActivityRuntime(ctx, target, armed)
	return converged
}

// A non-nil timer row ends inactive convergence, but a live receipt still has
// to settle its own message ID under that policy before returning its credit.
func (b *Bot) convergeInactiveActivityRuntime(ctx context.Context, target cleanupChannelTarget, armed *models.Channel) (timer *models.Channel, converged bool) {
	taskKey := target.taskKey()
	failures := 0
	for ctx.Err() == nil && b.waitForCleanupTaskStopResolution(ctx, taskKey, nil) {
		owner := b.currentCleanupTask(taskKey)
		current, err := b.readInactiveActivityReconcilePolicy(ctx, target)
		if ctx.Err() != nil {
			return nil, false
		}
		mode := inactiveGatewayCleanupMode(target, current)
		switch {
		case err != nil:
			logger.Warn("Retrying gateway cleanup runtime for channel %s: %v", target.ID, err)
		case mode == CleanupModeTimer:
			return current, true
		case mode != CleanupModeInactive || current.LastActivity == nil || current.PermissionSuspendedAt != nil:
			return nil, true
		case !sameInactiveActivityPolicy(current, armed) || !timestampsEqual(armed.LastActivity, current.LastActivity):
			// Persistence is settled; only converge the runtime from here.
			armed = current
		case matchesInactiveCleanupTaskPolicy(owner, current):
			if _, owned, _ := b.inactiveCleanupRunOwner(ctx, taskKey, owner); owned {
				return nil, true
			}
		case owner == nil || owner.Mode == CleanupModeInactive:
			if b.installInactiveCleanupRuntime(ctx, target, current, owner) {
				return nil, true
			}
		}
		if !b.waitForInactiveCleanupRetry(ctx, &failures) {
			return nil, false
		}
	}
	return nil, false
}
