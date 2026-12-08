package bot

import (
	"context"
	"errors"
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
	var startRouting, abandonRouting func()
	if guildID != "" && (!activity.authorIsBot || b.isAllowedTTSE2EBotAuthor(activity.authorID)) {
		startRouting, abandonRouting = b.reserveInactiveGatewayRouting(guildID, activity, musicURL, tts)
	}
	if credit == nil {
		// The dirty witness already fences cleanup. Routing has its own
		// bounded reservations and must not wait for aggregate repair.
		b.signalInactiveActivityRecovery()
		if startRouting != nil {
			startRouting()
		}
		return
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
		// Keep aggregate recovery evidence from crossed admissions. This
		// is not the live receipt's completion check: it has no snowflake.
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
	if activity.authorIsBot {
		return func() { reservation.resolve(func() { b.handleTTSIngressHandle(tts) }) }, func() { reservation.resolve(nil) }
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
	resolvedByLookup := false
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
				resolvedByLookup = true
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
		witness := inactiveGatewayPolicyWitness{fence: fence, credit: credit, target: target, beforeRead: fence.snapshot(target.ID)}
		config, err := b.readInactiveActivityReconcilePolicy(ctx, target)
		if ctx.Err() != nil {
			return false
		}
		forward, settled := err == nil, false
		if eligible, _ := witness.eligibility(); eligible && err == nil {
			mode := inactiveGatewayCleanupMode(target, config)
			if resolvedByLookup && mode != "" {
				if config.PolicyRevision <= 0 {
					err = fmt.Errorf("cleanup policy read returned no durable revision")
					forward = false
				} else if !witness.beforeRead.registered && !witness.confirmProvisionalPolicy() {
					// A racing setup may have superseded the provisional read.
					continue
				}
			}
			if err == nil {
				settled, err = b.applyInactiveGatewayActivity(ctx, &witness, mode, config, messageID, humanAt, finishRouting)
			}
		}
		if ctx.Err() != nil {
			return false
		}
		// For completed work this fence check is the linearization point:
		// a later transition is ordered after completion. If it crossed
		// this attempt instead, retry the same snowflake and credit.
		if eligible, retry := witness.eligibility(); !eligible {
			finishRouting(forward)
			if !retry {
				// An unmanaged policy is irrelevant. An uncertain write is
				// handed to recovery; it needs this credit returned first.
				return true
			}
		} else if settled {
			return true
		} else {
			// Retries must not block or replay the original message route.
			finishRouting(forward)
			if err != nil {
				logger.Warn("Retrying gateway cleanup activity for channel %s: %v", target.ID, err)
			}
		}
		if !b.waitForInactiveCleanupRetry(ctx, &failures) {
			return false
		}
	}
	return false
}

var errInactiveGatewayPolicyWitnessChanged = errors.New("live cleanup policy witness changed")

func (b *Bot) readInactiveGatewayPolicy(ctx context.Context, witness *inactiveGatewayPolicyWitness) (*models.Channel, error) {
	if eligible, _ := witness.eligibility(); !eligible {
		return nil, errInactiveGatewayPolicyWitnessChanged
	}
	current, err := b.readInactiveActivityReconcilePolicy(ctx, witness.target)
	if eligible, _ := witness.eligibility(); !eligible {
		return nil, errInactiveGatewayPolicyWitnessChanged
	}
	return current, err
}

func (b *Bot) applyInactiveGatewayActivity(ctx context.Context, witness *inactiveGatewayPolicyWitness, mode string, config *models.Channel, messageID string, humanAt time.Time, finishRouting func(bool)) (bool, error) {
	switch mode {
	case CleanupModeInactive:
		if humanAt.IsZero() {
			return true, nil // Other bots are eligible only for timer expiry.
		}
		var advance func(context.Context, models.Channel, time.Time, bool) (*models.Channel, error)
		if b.db != nil {
			advance = b.db.AdvanceInactiveActivity
		}
		disposition, armed, err := persistInactiveActivity(ctx, witness.target, humanAt, witness.credit.crossed, nil,
			func(ctx context.Context, _, _ string) (*models.Channel, error) {
				return b.readInactiveGatewayPolicy(ctx, witness)
			}, advance)
		if disposition != inactiveActivityPersistenceCovered && disposition != inactiveActivityPersistenceAdvanced {
			return false, err
		}
		// The durable receipt no longer holds the source lanes, even if
		// runtime convergence needs more reads or a fresh classification.
		finishRouting(ctx.Err() == nil)
		timer, converged := b.convergeInactiveActivityRuntime(ctx, witness.target, armed, witness)
		if timer == nil {
			return converged, nil
		}
		config = timer
		fallthrough
	case CleanupModeTimer:
		return b.persistInactiveGatewayTimer(ctx, witness, messageID, config)
	default:
		return true, nil
	}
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

func (b *Bot) persistInactiveGatewayTimer(ctx context.Context, witness *inactiveGatewayPolicyWitness, messageID string, config *models.Channel) (bool, error) {
	target := witness.target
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
	if eligible, _ := witness.eligibility(); !eligible {
		return false, errInactiveGatewayPolicyWitnessChanged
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
	current, err := b.readInactiveGatewayPolicy(ctx, witness)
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
			if eligible, _ := witness.eligibility(); eligible {
				b.launchReactivatedTimerRestore(target, current)
			}
		}
	}
	return false, nil
}

// History and policy recovery have no exact message ID to carry into timer mode.
func (b *Bot) convergeInactiveGatewayRuntime(ctx context.Context, target cleanupChannelTarget, armed *models.Channel) bool {
	_, converged := b.convergeInactiveActivityRuntime(ctx, target, armed, nil)
	return converged
}

// A non-nil timer row ends inactive convergence, but a live receipt still has
// to settle its own message ID under that policy before returning its credit.
func (b *Bot) convergeInactiveActivityRuntime(ctx context.Context, target cleanupChannelTarget, armed *models.Channel, witness *inactiveGatewayPolicyWitness) (timer *models.Channel, converged bool) {
	readPolicy := b.readInactiveActivityReconcilePolicy
	if witness != nil {
		readPolicy = func(ctx context.Context, _ cleanupChannelTarget) (*models.Channel, error) {
			return b.readInactiveGatewayPolicy(ctx, witness)
		}
	}
	taskKey := target.taskKey()
	topology, open := b.captureCleanupTopology(taskKey)
	failures := 0
	for open && ctx.Err() == nil && b.waitForCleanupTaskStopResolution(ctx, taskKey, nil) && b.cleanupTopologyMatches(topology) {
		owner := b.currentCleanupTask(taskKey)
		current, err := readPolicy(ctx, target)
		if ctx.Err() != nil || err == errInactiveGatewayPolicyWitnessChanged {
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
			if witness != nil {
				if eligible, _ := witness.eligibility(); !eligible {
					return nil, false
				}
			}
			if b.installInactiveCleanupRuntime(ctx, target, current, owner, topology) {
				return nil, true
			}
		}
		if !b.waitForInactiveCleanupRetry(ctx, &failures) {
			return nil, false
		}
	}
	return nil, false
}
