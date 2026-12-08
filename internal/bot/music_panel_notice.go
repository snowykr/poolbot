package bot

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net/http"
	"time"

	"poolbot/internal/models"
)

const (
	musicPanelNoticeSendTimeout    = 10 * time.Second
	musicPanelNoticeAbandonTimeout = time.Second
)

var (
	errMusicNoticeIntentUnavailable = errors.New("music notice intent storage is unavailable")
	errMusicNoticeIntentNotArmed    = errors.New("music notice intent was not armed")
)

type musicNoticeIntentRepository interface {
	ArmMusicNoticeIntent(ctx context.Context, guildID, channelID, botUserID, marker string, generation int64) (bool, error)
	ClaimDueMusicNoticeIntent(ctx context.Context) (*models.MusicNoticeIntent, error)
	RescheduleMusicNoticeIntent(ctx context.Context, marker, leaseToken, beforeMessageID string, retryDelay time.Duration) (bool, error)
	PromoteMusicNoticeIntent(ctx context.Context, marker, leaseToken, messageID string, createdAt, expiresAt time.Time) (bool, error)
	AbandonMusicNoticeIntent(ctx context.Context, marker string) (bool, error)
	RetireClaimedMusicNoticeIntent(ctx context.Context, marker, leaseToken string) (bool, error)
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

	if err := runtime.VerifyMusicNoticeHistory(ctx, channelID); err != nil {
		return err
	}
	var correlation [16]byte
	if _, err := rand.Read(correlation[:]); err != nil {
		return err
	}
	marker := hex.EncodeToString(correlation[:])
	armed, err := store.ArmMusicNoticeIntent(ctx, guildID, channelID, botUserID, marker, generation)
	if err != nil {
		return err
	}
	if !armed {
		return errMusicNoticeIntentNotArmed
	}
	if err := ctx.Err(); err != nil {
		// No create has started. Release the unleased arm even though the send
		// context is canceled, without delaying the caller beyond a short bound.
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), musicPanelNoticeAbandonTimeout)
		defer cancel()
		_, _ = store.AbandonMusicNoticeIntent(cleanupCtx, marker)
		return err
	}

	messageID, err := runtime.CreateMarkedMusicNotice(ctx, channelID, userID, spec, marker)
	if err != nil {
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
	promoted, err := store.PromoteMusicNoticeIntent(ctx, marker, "", messageID, createdAt, createdAt.Add(musicURLIngressNoticeTTL))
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
