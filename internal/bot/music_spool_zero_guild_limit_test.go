package bot

import (
	"errors"
	"testing"

	"poolbot/internal/config"
)

func TestMusicDownloadSpoolHostCapAppliesWithoutPerGuildLimit(t *testing.T) {
	b := &Bot{config: &config.Config{MusicActiveSpoolMaxBytesPerGuild: 0}}
	first := b.newMusicDownloadSpoolQuota("guild-1")
	second := b.newMusicDownloadSpoolQuota("guild-2")
	defer first.Release()
	defer second.Release()

	if err := first.Reserve(musicActiveSpoolMaxBytesHost); err != nil {
		t.Fatalf("reserve of the whole host cap by one guild without a per-guild limit returned error: %v", err)
	}
	if err := second.Reserve(1); !errors.Is(err, errMusicDownloadSpoolQuotaExceeded) {
		t.Fatalf("second guild reserve beyond the host cap error = %v, want quota exceeded", err)
	}

	first.Release()
	if err := second.Reserve(1); err != nil {
		t.Fatalf("second guild reserve after the first guild released returned error: %v", err)
	}
}
