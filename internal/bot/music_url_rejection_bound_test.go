package bot

import (
	"sync"
	"sync/atomic"
	"testing"
)

func runningBackgroundWork(b *Bot) int {
	b.backgroundWork.mu.Lock()
	defer b.backgroundWork.mu.Unlock()
	return b.backgroundWork.running
}

func TestMusicURLRejectionsAreBoundedWhileNoticeSendingIsBlocked(t *testing.T) {
	const overflow = 6
	total := 1 + maxMusicURLRejectionsPerGuild + overflow

	f := newMusicGuildOrderFixture(t)
	f.bot.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
	noticeStarted := make(chan struct{})
	releaseNotices := make(chan struct{})
	var startOnce, releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseNotices) }) }
	t.Cleanup(release)
	var notices atomic.Int32
	testRuntimeSession(f.bot.runtime).CreateChannelMessageFn = func(string, discordMessageSpec) (*discordMessage, error) {
		notices.Add(1)
		startOnce.Do(func() { close(noticeStarted) })
		<-releaseNotices
		return nil, nil
	}

	f.postURL(0)
	requireSignal(t, noticeStarted, "first rejection notice to start sending")
	for index := 1; index < total; index++ {
		requireReturnsWhileWorkIsBlocked(t, "music URL handler behind a blocked rejection notice", func() { f.postURL(index) })
	}

	if got := runningBackgroundWork(f.bot); got != 1 {
		t.Fatalf("background workers while the notice sender is blocked = %d, want 1 for %d rejections", got, total)
	}

	release()
	waitForBackgroundWork(t, f.bot)

	if got, want := int(notices.Load()), 1+maxMusicURLRejectionNoticesPerGuild; got != want {
		t.Fatalf("rejection notices sent = %d, want %d", got, want)
	}
	if _, deleted, _ := f.snapshot(); len(deleted) != 1+maxMusicURLRejectionsPerGuild {
		t.Fatalf("deleted URL messages = %d, want %d with the other %d dropped", len(deleted), 1+maxMusicURLRejectionsPerGuild, overflow)
	}
}
