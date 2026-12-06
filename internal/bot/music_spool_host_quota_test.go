package bot

import (
	"errors"
	"testing"

	"poolbot/internal/config"
)

func TestMusicDownloadSpoolQuotaCapsBytesAcrossGuilds(t *testing.T) {
	b := &Bot{config: &config.Config{MusicActiveSpoolMaxBytesPerGuild: 10}}
	newQuota := func(guildID string) *botMusicDownloadSpoolQuota {
		quota := b.newMusicDownloadSpoolQuota(guildID).(*botMusicDownloadSpoolQuota)
		quota.hostMax = 15
		return quota
	}
	first := newQuota("guild-1")
	second := newQuota("guild-2")

	if err := first.Reserve(10); err != nil {
		t.Fatalf("first guild reserve returned error: %v", err)
	}
	if err := second.Reserve(6); !errors.Is(err, errMusicDownloadSpoolQuotaExceeded) {
		t.Fatalf("second guild reserve beyond host cap error = %v, want quota exceeded", err)
	}
	if err := second.Reserve(5); err != nil {
		t.Fatalf("second guild reserve within host cap returned error: %v", err)
	}

	first.Release()
	if err := second.Reserve(5); err != nil {
		t.Fatalf("second guild reserve after first guild release returned error: %v", err)
	}
	second.Release()
}

func TestMusicDownloadSpoolHostCapNeverUndercutsGuildBudget(t *testing.T) {
	guildMax := 2 * musicActiveSpoolMaxBytesHost
	b := &Bot{config: &config.Config{MusicActiveSpoolMaxBytesPerGuild: guildMax}}
	quota := b.newMusicDownloadSpoolQuota("guild-1")
	defer quota.Release()

	if err := quota.Reserve(guildMax); err != nil {
		t.Fatalf("reserve of the configured guild budget returned error: %v", err)
	}
}
