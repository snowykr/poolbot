package bot

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/http"
	"time"

	"poolbot/internal/database"
	"poolbot/internal/models"
)

const (
	musicPanelNoticeSendTimeout    = 10 * time.Second
	musicPanelNoticeAbandonTimeout = time.Second
)

var (
	errMusicNoticeIntentUnavailable = errors.New("music notice intent storage is unavailable")
	errMusicNoticeIntentNotArmed    = errors.New("music notice intent was not armed")
	errMusicNoticeTopologyChanged   = errors.New("music notice cleanup topology changed")
)

type musicNoticeIntentRepository interface {
	ReadCleanupTopology(ctx context.Context, guildID, channelID string) (database.CleanupTopologyVersion, bool, error)
	ArmMusicNoticeIntent(ctx context.Context, guildID, channelID, botUserID, marker string, generation int64, topologyVersion database.CleanupTopologyVersion) (bool, error)
	ClaimDueMusicNoticeIntent(ctx context.Context, confirmedGuildIDs []string) (*models.MusicNoticeIntent, database.CleanupTopologyVersion, error)
	RescheduleMusicNoticeIntent(ctx context.Context, marker, leaseToken, beforeMessageID string, retryDelay time.Duration, stillCurrent func() bool) (bool, error)
	PromoteMusicNoticeIntent(ctx context.Context, marker, leaseToken, messageID string, createdAt, expiresAt time.Time, expectedTopology database.CleanupTopologyVersion, stillCurrent func() bool) (bool, error)
	AbandonMusicNoticeIntent(ctx context.Context, marker string) (bool, error)
	RetireClaimedMusicNoticeIntent(ctx context.Context, marker, leaseToken string, stillCurrent func() bool) (bool, error)
}

func (b *Bot) musicNoticeIntentStore() musicNoticeIntentRepository {
	if b.musicNoticeIntentStoreOverride != nil {
		return b.musicNoticeIntentStoreOverride
	}
	if b.db != nil {
		return b.db
	}
	return nil
}

func (b *Bot) sendDurableMusicPanelFailureNotice(ctx context.Context, guildID, channelID, userID string, generation int64, spec commandMessageSpec) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	runtime, ok := b.resolveDiscordRuntime().(discordMusicNoticeRuntime)
	if !ok {
		return errMusicFailureNoticeRuntimeUnavailable
	}
	botUserID := runtime.MusicNoticeBotUserID()
	if botUserID == "" {
		return errMusicFailureNoticeRuntimeUnavailable
	}
	store := b.musicNoticeIntentStore()
	if store == nil {
		return errMusicNoticeIntentUnavailable
	}

	// Both lifetime observations must precede the Discord preflight. The durable
	// version fences arm and promotion; the local witness also fences REST
	// dispatch and promotion after storage lock waits.
	topology, open := b.captureCleanupTopology(guildID + ":" + channelID)
	if !open {
		return errMusicNoticeIntentNotArmed
	}
	topologyVersion, active, err := store.ReadCleanupTopology(ctx, guildID, channelID)
	if err != nil {
		return err
	}
	if !active {
		return errMusicNoticeIntentNotArmed
	}
	allowDispatch := func() bool {
		return ctx.Err() == nil && b.cleanupTopologyMatches(topology)
	}
	if err := runtime.VerifyMusicNoticeHistory(ctx, channelID, allowDispatch); err != nil {
		return err
	}
	if !b.cleanupTopologyMatches(topology) {
		return errMusicNoticeTopologyChanged
	}
	var correlation [16]byte
	if _, err := rand.Read(correlation[:]); err != nil {
		return err
	}
	marker := hex.EncodeToString(correlation[:])
	armed, err := store.ArmMusicNoticeIntent(ctx, guildID, channelID, botUserID, marker, generation, topologyVersion)
	if err != nil {
		return err
	}
	if !armed {
		return errMusicNoticeIntentNotArmed
	}
	abandonUnsent := func() {
		// Release only this unleased arm, even when the send context was canceled.
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), musicPanelNoticeAbandonTimeout)
		defer cancel()
		_, _ = store.AbandonMusicNoticeIntent(cleanupCtx, marker)
	}
	if err := ctx.Err(); err != nil {
		abandonUnsent()
		return err
	}

	messageID, err := runtime.CreateMarkedMusicNotice(ctx, channelID, userID, spec, marker, allowDispatch)
	if err != nil {
		if errors.Is(err, errMusicNoticeDiscordDispatchRefused) {
			canceled := ctx.Err()
			abandonUnsent()
			if canceled != nil {
				return canceled
			}
			return err
		}
		if musicNoticeCreateDefinitelyRejected(err) {
			if _, abandonErr := store.AbandonMusicNoticeIntent(ctx, marker); abandonErr != nil {
				return abandonErr
			}
		}
		return err
	}
	if messageID == "" {
		return errors.New("music notice create did not return a message ID")
	}
	createdAt, err := messageSnowflakeTimestamp(messageID)
	if err != nil {
		return err
	}
	// A create authorized before a local removal can still succeed. Keep its
	// marker for recovery rather than settling under the closed witness.
	if !b.cleanupTopologyMatches(topology) {
		return errMusicNoticeTopologyChanged
	}
	promoted, err := store.PromoteMusicNoticeIntent(ctx, marker, "", messageID, createdAt, createdAt.Add(musicURLIngressNoticeTTL), topologyVersion, allowDispatch)
	if err != nil {
		return err
	}
	if !promoted {
		return errors.New("music notice expiry promotion did not commit")
	}
	return nil
}

func musicNoticeCreateDefinitelyRejected(err error) bool {
	info := classifyDiscordAPIError(err)
	return info.statusCodeIs(http.StatusBadRequest) || info.statusCodeIs(http.StatusUnauthorized) ||
		info.statusCodeIs(http.StatusForbidden) || info.statusCodeIs(http.StatusNotFound) ||
		info.statusCodeIs(http.StatusTooManyRequests)
}
