package bot

import (
	"errors"
	"sync"
	"testing"

	"poolbot/internal/config"
)

func TestMusicDownloadSpoolQuotaSharesGuildByteBudget(t *testing.T) {
	b := &Bot{config: &config.Config{MusicActiveSpoolMaxBytesPerGuild: 10}}
	first := b.newMusicDownloadSpoolQuota(" guild-1 ")
	second := b.newMusicDownloadSpoolQuota("guild-1")

	if err := first.Reserve(6); err != nil {
		t.Fatalf("first reserve returned error: %v", err)
	}
	if err := second.Reserve(5); !errors.Is(err, errMusicDownloadSpoolQuotaExceeded) {
		t.Fatalf("second reserve error = %v, want quota exceeded", err)
	}

	first.Release()
	if err := second.Reserve(5); err != nil {
		t.Fatalf("reserve after release returned error: %v", err)
	}
	second.Release()
}

func TestMusicDownloadSpoolQuotaSeparatesGuildBudgets(t *testing.T) {
	b := &Bot{config: &config.Config{MusicActiveSpoolMaxBytesPerGuild: 10}}
	first := b.newMusicDownloadSpoolQuota("guild-1")
	second := b.newMusicDownloadSpoolQuota("guild-2")

	if err := first.Reserve(10); err != nil {
		t.Fatalf("first guild reserve returned error: %v", err)
	}
	if err := second.Reserve(10); err != nil {
		t.Fatalf("second guild reserve returned error: %v", err)
	}
	first.Release()
	second.Release()
}

func TestMusicDownloadSpoolQuotaReleaseIsIdempotent(t *testing.T) {
	b := &Bot{config: &config.Config{MusicActiveSpoolMaxBytesPerGuild: 10}}
	quota := b.newMusicDownloadSpoolQuota("guild-1")
	if err := quota.Reserve(10); err != nil {
		t.Fatalf("reserve returned error: %v", err)
	}
	quota.Release()
	quota.Release()

	next := b.newMusicDownloadSpoolQuota("guild-1")
	if err := next.Reserve(10); err != nil {
		t.Fatalf("reserve after idempotent release returned error: %v", err)
	}
	next.Release()
}

func TestMusicDownloadSpoolQuotaDisabledAtZero(t *testing.T) {
	b := &Bot{config: &config.Config{MusicActiveSpoolMaxBytesPerGuild: 0}}
	quota := b.newMusicDownloadSpoolQuota("guild-1")
	for i := 0; i < 3; i++ {
		if err := quota.Reserve(1 << 30); err != nil {
			t.Fatalf("disabled reserve %d returned error: %v", i, err)
		}
	}
	quota.Release()
}

func TestMusicDownloadSpoolQuotaConcurrentReserveRelease(t *testing.T) {
	b := &Bot{config: &config.Config{MusicActiveSpoolMaxBytesPerGuild: 1000}}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			quota := b.newMusicDownloadSpoolQuota("guild-1")
			if err := quota.Reserve(10); err != nil {
				t.Errorf("reserve returned error: %v", err)
				return
			}
			quota.Release()
		}()
	}
	wg.Wait()

	quota := b.newMusicDownloadSpoolQuota("guild-1")
	if err := quota.Reserve(1000); err != nil {
		t.Fatalf("reserve after concurrent release returned error: %v", err)
	}
	quota.Release()
}
