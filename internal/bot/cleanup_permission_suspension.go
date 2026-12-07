package bot

import (
	"context"
	"fmt"

	"poolbot/internal/models"
)

// freshCleanupReactivationPermissions returns an authoritative zero mask with nil error when
// Discord explicitly grants no permissions. An error means the evidence is unavailable.
// Pass an empty memberID and no role IDs when named-role authorization is not needed.
func (b *Bot) freshCleanupReactivationPermissions(ctx context.Context, guildID, channelID, memberID string, memberRoleIDs []string) (botPermissions int64, memberHasNamedCleanupRole bool, err error) {
	runtime, ok := b.resolveDiscordRuntime().(discordFreshCleanupPermissionsRuntime)
	if !ok {
		return 0, false, fmt.Errorf("fresh Discord cleanup permissions are unavailable")
	}
	botPermissions, memberHasNamedCleanupRole, err = runtime.FreshCleanupReactivationPermissions(ctx, guildID, channelID, memberID, memberRoleIDs)
	if ctx.Err() != nil {
		return 0, false, ctx.Err()
	}
	if err != nil {
		return 0, false, err
	}
	return botPermissions, memberHasNamedCleanupRole, nil
}

// recordCleanupPermissionDenial records one failed round against the observed policy state.
// A nil row and nil error mean another transition won; callers must reload rather than
// charge the same Discord failure against a newer snapshot.
func (b *Bot) recordCleanupPermissionDenial(ctx context.Context, observed *models.Channel) (*models.Channel, error) {
	retryAt := b.cleanupNow().Add(computeTimerRetryDelay(observed.DeniedAttempts))
	if b.recordCleanupPermissionDenialFn != nil {
		return b.recordCleanupPermissionDenialFn(ctx, observed.GuildID, observed.ChannelID, observed.PolicyRevision, observed.DeniedAttempts, retryAt)
	}
	return b.db.RecordCleanupPermissionDenial(ctx, observed.GuildID, observed.ChannelID, observed.PolicyRevision, observed.DeniedAttempts, retryAt)
}
