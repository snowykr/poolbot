package bot

import (
	"context"
	"errors"
	"net/http"
	"time"

	"poolbot/internal/logger"
)

const (
	musicNoticeRecoveryIdlePoll = 2 * time.Second
	musicNoticeRecoveryPagePace = 500 * time.Millisecond
	musicNoticeRecoveryBudget   = 10 * time.Second
	musicNoticeHistoryBudget    = 5 * time.Second
)

func (b *Bot) startMusicNoticeRecoveryWorker() {
	if b.backgroundContext().Err() != nil || b.musicNoticeIntentStore() == nil {
		return
	}
	if _, ok := b.resolveDiscordRuntime().(discordMusicNoticeRuntime); !ok {
		return
	}

	b.musicNoticeRecoveryOnce.Do(func() {
		b.goBackground("music_notice_recovery", func() {
			b.runMusicNoticeRecoveryWorker(b.backgroundContext())
		})
	})
}

func (b *Bot) runMusicNoticeRecoveryWorker(ctx context.Context) {
	for ctx.Err() == nil {
		delay := b.recoverMusicNoticePage(ctx)
		if !b.waitForCleanupDelay(ctx, delay) {
			return
		}
	}
}

// recoverMusicNoticePage performs one claim and at most one authenticated read.
// No outcome from history, including an empty page, authorizes another send.
func (b *Bot) recoverMusicNoticePage(ctx context.Context) (pollDelay time.Duration) {
	// Never pass an arbitrary dependency panic value to the background logger.
	// A claimed intent remains recoverable after the lease expires.
	defer func() {
		if recover() != nil {
			logMusicNoticeRecoveryFailure("panic")
			pollDelay = musicNoticeRecoveryIdlePoll
		}
	}()

	store := b.musicNoticeIntentStore()
	runtime, ok := b.resolveDiscordRuntime().(discordMusicNoticeRuntime)
	if store == nil || !ok || ctx.Err() != nil {
		return musicNoticeRecoveryIdlePoll
	}

	confirmedGuilds := b.confirmedMusicNoticeGuildIDs()
	if len(confirmedGuilds) == 0 {
		return musicNoticeRecoveryIdlePoll
	}

	stepCtx, cancel := context.WithTimeout(ctx, musicNoticeRecoveryBudget)
	defer cancel()
	intent, claimedTopology, err := store.ClaimDueMusicNoticeIntent(stepCtx, confirmedGuilds)
	if err != nil {
		if ctx.Err() == nil {
			logMusicNoticeRecoveryFailure("claim_failed")
		}
		return musicNoticeRecoveryIdlePoll
	}
	if intent == nil || stepCtx.Err() != nil {
		return musicNoticeRecoveryIdlePoll
	}
	if intent.LeaseToken == "" {
		// The empty token is reserved for the original send path, never recovery.
		logMusicNoticeRecoveryFailure("missing_lease")
		return musicNoticeRecoveryIdlePoll
	}

	topology, open := b.captureMusicNoticeRecoveryTopology(intent.GuildID, intent.ChannelID)
	if !open {
		return musicNoticeRecoveryIdlePoll
	}
	// A claim may return across retirement and rejoin. Check the claimed
	// durable lifetime against the scope that the local witness now covers.
	currentTopology, active, err := store.ReadCleanupTopology(stepCtx, intent.GuildID, intent.ChannelID)
	if err != nil {
		if ctx.Err() == nil {
			logMusicNoticeRecoveryFailure("topology_read_failed")
		}
		return musicNoticeRecoveryIdlePoll
	}
	if !active || currentTopology != claimedTopology {
		return musicNoticeRecoveryIdlePoll
	}
	current := func() bool {
		return stepCtx.Err() == nil && b.cleanupTopologyMatches(topology)
	}

	// Leave time in the operation budget to persist a retry after a REST timeout.
	historyCtx, cancelHistory := context.WithTimeout(stepCtx, musicNoticeHistoryBudget)
	defer cancelHistory()
	matchedID, nextBefore, err := runtime.ReadMarkedMusicNoticePage(historyCtx, intent.ChannelID, intent.BotUserID, intent.Marker, intent.BeforeMessageID, current)
	if errors.Is(err, errMusicNoticeDiscordDispatchRefused) || !current() {
		return musicNoticeRecoveryIdlePoll
	}

	backoff := computeExpiryRetryDelay(int(min(intent.Attempts, 30)))
	retryDelay := musicNoticeRecoveryPagePace
	pollDelay = musicNoticeRecoveryPagePace
	switch {
	case err != nil:
		category := musicNoticeDiscordFailureCategory(err)
		logMusicNoticeRecoveryFailure(category)
		if musicNoticeChannelGone(err) {
			if !current() {
				return musicNoticeRecoveryIdlePoll
			}
			// A false result means ownership was lost; never fall back to an
			// unleased settlement or reschedule under this token.
			if _, err := store.RetireClaimedMusicNoticeIntent(stepCtx, intent.Marker, intent.LeaseToken, current); err != nil {
				if ctx.Err() == nil {
					logMusicNoticeRecoveryFailure("retire_failed")
				}
				return musicNoticeRecoveryIdlePoll
			}
			return pollDelay
		}
		nextBefore = intent.BeforeMessageID
		retryDelay = backoff
		if category == "rate_limited" {
			// Honor Discord's hint even when it exceeds the ordinary retry cap.
			// Also pause this worker so another intent cannot immediately hit the same bucket.
			retryDelay = max(retryDelay, classifyDiscordAPIError(err).retryAfter)
			pollDelay = retryDelay
		}
	case matchedID != "":
		createdAt, parseErr := messageSnowflakeTimestamp(matchedID)
		if parseErr == nil {
			createdAt = normalizeTimestamp(createdAt)
			if !current() {
				return musicNoticeRecoveryIdlePoll
			}
			// A false result is a lost lease or lifetime; never retry under that token.
			if _, err := store.PromoteMusicNoticeIntent(stepCtx, intent.Marker, intent.LeaseToken, matchedID, createdAt, createdAt.Add(musicURLIngressNoticeTTL), claimedTopology, current); err != nil {
				if ctx.Err() == nil {
					logMusicNoticeRecoveryFailure("promote_failed")
				}
				return musicNoticeRecoveryIdlePoll
			}
			return pollDelay
		}
		logMusicNoticeRecoveryFailure("invalid_match_id")
		nextBefore = intent.BeforeMessageID
		retryDelay = backoff
	case nextBefore == "":
		// A later sweep can find a notice absent when this history snapshot was read.
		retryDelay = backoff
	}

	if !current() {
		return musicNoticeRecoveryIdlePoll
	}
	if _, err := store.RescheduleMusicNoticeIntent(stepCtx, intent.Marker, intent.LeaseToken, nextBefore, retryDelay, current); err != nil {
		if ctx.Err() == nil {
			logMusicNoticeRecoveryFailure("reschedule_failed")
		}
		return max(pollDelay, musicNoticeRecoveryIdlePoll)
	}
	return pollDelay
}

// A bare 404 can mask missing access and does not prove the channel is gone.
func musicNoticeChannelGone(err error) bool {
	return isExactDiscordChannelGone(err)
}

func musicNoticeDiscordFailureCategory(err error) string {
	info := classifyDiscordAPIError(err)
	switch {
	case info.statusCodeIs(http.StatusTooManyRequests):
		return "rate_limited"
	case info.statusCodeIs(http.StatusForbidden), info.statusCodeIs(http.StatusUnauthorized), info.hasCode(discordErrCodeMissingAccess, discordErrCodeMissingPermissions):
		return "access_denied"
	case classifyDiscordRequestFailure(err) == discordRequestFailureChannelGone:
		return "channel_unavailable"
	default:
		return "discord_request_failed"
	}
}

func logMusicNoticeRecoveryFailure(category string) {
	logger.Warn("event=%q outcome=%q", "music_notice_recovery", category)
}
