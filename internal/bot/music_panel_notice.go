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

type musicNoticeSendTarget struct {
	topology        cleanupTopologyWitness
	topologyVersion database.CleanupTopologyVersion
	runtime         discordMusicNoticeRuntime
	store           musicNoticeIntentRepository
	botUserID       string
}

func (b *Bot) captureMusicNoticeSendTarget(ctx context.Context, topology cleanupTopologyWitness, open bool) (musicNoticeSendTarget, error) {
	if err := ctx.Err(); err != nil {
		return musicNoticeSendTarget{}, err
	}
	runtime, ok := b.resolveDiscordRuntime().(discordMusicNoticeRuntime)
	if !ok {
		return musicNoticeSendTarget{}, errMusicFailureNoticeRuntimeUnavailable
	}
	botUserID := runtime.MusicNoticeBotUserID()
	if botUserID == "" {
		return musicNoticeSendTarget{}, errMusicFailureNoticeRuntimeUnavailable
	}
	store := b.musicNoticeIntentStore()
	if store == nil {
		return musicNoticeSendTarget{}, errMusicNoticeIntentUnavailable
	}
	if !open {
		return musicNoticeSendTarget{}, errMusicNoticeIntentNotArmed
	}
	if !b.cleanupTopologyMatches(topology) {
		return musicNoticeSendTarget{}, errMusicNoticeTopologyChanged
	}

	// Both lifetimes must be bound before Discord preflight. In particular, a
	// storage read after a leave/rejoin must not rebind an older local witness.
	topologyVersion, active, err := store.ReadCleanupTopology(ctx, topology.scope.guildID, topology.scope.channelID)
	if err != nil {
		return musicNoticeSendTarget{}, err
	}
	if err := ctx.Err(); err != nil {
		return musicNoticeSendTarget{}, err
	}
	if !active {
		return musicNoticeSendTarget{}, errMusicNoticeIntentNotArmed
	}
	if !b.cleanupTopologyMatches(topology) {
		return musicNoticeSendTarget{}, errMusicNoticeTopologyChanged
	}
	return musicNoticeSendTarget{
		topology: topology, topologyVersion: topologyVersion,
		runtime: runtime, store: store, botUserID: botUserID,
	}, nil
}

func (b *Bot) sendDurableMusicPanelFailureNotice(ctx context.Context, guildID, channelID, userID string, generation int64, spec commandMessageSpec) error {
	topology, open := b.captureCleanupTopology(guildID + ":" + channelID)
	target, err := b.captureMusicNoticeSendTarget(ctx, topology, open)
	if err != nil {
		return err
	}
	return b.sendDurableMusicFailureNotice(ctx, target, userID, generation, spec, false)
}

func (b *Bot) sendDurableMusicFailureNotice(ctx context.Context, target musicNoticeSendTarget, userID string, generation int64, spec commandMessageSpec, urlIngress bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	topology, topologyVersion := target.topology, target.topologyVersion
	if !b.cleanupTopologyMatches(topology) {
		return errMusicNoticeTopologyChanged
	}
	guildID, channelID := topology.scope.guildID, topology.scope.channelID
	runtime, store, botUserID := target.runtime, target.store, target.botUserID
	allowDispatch := func() bool {
		return ctx.Err() == nil && b.cleanupTopologyMatches(topology)
	}
	if urlIngress {
		// Reserve a preflight even if history is unavailable or the arm is
		// refused. The intent cap alone frees capacity on abandon/promotion.
		if !b.musicURLNoticeHistory.take(guildID) {
			return errMusicURLNoticeHistoryBudget
		}
	} else {
		if err := runtime.VerifyMusicNoticeHistory(ctx, channelID, allowDispatch); err != nil {
			return err
		}
		if !b.cleanupTopologyMatches(topology) {
			return errMusicNoticeTopologyChanged
		}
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
	unsent := true
	defer func() {
		if unsent {
			abandonUnsent()
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	if urlIngress {
		if !b.cleanupTopologyMatches(topology) {
			return errMusicNoticeTopologyChanged
		}
		if err := b.verifyArmedMusicURLNotice(ctx, target, generation, allowDispatch); err != nil {
			return err
		}
	}

	// Only a definite refusal may release the marker once create is attempted.
	unsent = false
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

func (b *Bot) verifyArmedMusicURLNotice(ctx context.Context, target musicNoticeSendTarget, generation int64, allowDispatch func() bool) error {
	guildID, channelID := target.topology.scope.guildID, target.topology.scope.channelID
	first := true
	if err := target.runtime.VerifyMusicNoticeHistory(ctx, channelID, func() bool {
		if !allowDispatch() {
			return false
		}
		if first {
			first = false
			return true // already charged before the arm
		}
		// The SDK checks after each rate-limit wait, including on a 429 retry.
		return b.musicURLNoticeHistory.take(guildID)
	}); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !b.cleanupTopologyMatches(target.topology) {
		return errMusicNoticeTopologyChanged
	}
	// Moving the arm ahead of the GET must not let a change during history
	// preflight authorize a send. Compare with the original destination and
	// topology; never adopt a successor generation or lifetime here.
	config, err := b.getMusicPanelConfigContext(ctx, guildID)
	if err != nil {
		return err
	}
	if config == nil || !config.Enabled || config.ChannelID == nil || *config.ChannelID != channelID || config.ConfigGeneration != generation {
		return errMusicNoticeIntentNotArmed
	}
	current, active, err := target.store.ReadCleanupTopology(ctx, guildID, channelID)
	if err != nil {
		return err
	}
	if !active || current != target.topologyVersion || !b.cleanupTopologyMatches(target.topology) {
		return errMusicNoticeTopologyChanged
	}
	return ctx.Err()
}

func musicNoticeCreateDefinitelyRejected(err error) bool {
	info := classifyDiscordAPIError(err)
	return info.statusCodeIs(http.StatusBadRequest) || info.statusCodeIs(http.StatusUnauthorized) ||
		info.statusCodeIs(http.StatusForbidden) || info.statusCodeIs(http.StatusNotFound) ||
		info.statusCodeIs(http.StatusTooManyRequests)
}
