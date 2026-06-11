package bot

import (
	"errors"
	"testing"

	"poolbot/internal/config"
)

func TestMusicDownloadSpoolQuotaRejectsSecondActiveSpoolForGuild(t *testing.T) {
	b := &Bot{config: &config.Config{MusicActiveSpoolLimitPerGuild: 1}}

	release, err := b.reserveMusicDownloadSpoolSlot(" guild-1 ")
	if err != nil {
		t.Fatalf("first reserve returned error: %v", err)
	}
	_, err = b.reserveMusicDownloadSpoolSlot("guild-1")
	if !errors.Is(err, errMusicDownloadSpoolQuotaExceeded) {
		t.Fatalf("second reserve error = %v, want quota exceeded", err)
	}

	release()
	releaseAfterFree, err := b.reserveMusicDownloadSpoolSlot("guild-1")
	if err != nil {
		t.Fatalf("reserve after release returned error: %v", err)
	}
	releaseAfterFree()
}

func TestMusicDownloadSpoolQuotaAllowsConfiguredLimitAndUnlimited(t *testing.T) {
	b := &Bot{config: &config.Config{MusicActiveSpoolLimitPerGuild: 2}}
	firstRelease, err := b.reserveMusicDownloadSpoolSlot("guild-1")
	if err != nil {
		t.Fatalf("first reserve returned error: %v", err)
	}
	defer firstRelease()
	secondRelease, err := b.reserveMusicDownloadSpoolSlot("guild-1")
	if err != nil {
		t.Fatalf("second reserve returned error: %v", err)
	}
	defer secondRelease()

	unlimited := &Bot{config: &config.Config{MusicActiveSpoolLimitPerGuild: 0}}
	for i := 0; i < 3; i++ {
		release, err := unlimited.reserveMusicDownloadSpoolSlot("guild-1")
		if err != nil {
			t.Fatalf("unlimited reserve %d returned error: %v", i, err)
		}
		defer release()
	}
}
