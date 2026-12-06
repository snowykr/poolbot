package bot

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

type immediateCleanupFollowUp struct {
	title       string
	description string
}

func captureImmediateCleanupFollowUps(b *Bot) <-chan immediateCleanupFollowUp {
	followUps := make(chan immediateCleanupFollowUp, 8)
	b.followUpWithEmbedHandleFn = func(_ commandInteractionHandle, title, description string, _ int) {
		followUps <- immediateCleanupFollowUp{title: title, description: description}
	}
	return followUps
}

func requireImmediateCleanupFollowUp(t *testing.T, followUps <-chan immediateCleanupFollowUp) immediateCleanupFollowUp {
	t.Helper()
	return requireReceive(t, followUps, "immediate cleanup follow-up")
}

func TestImmediateCleanupHandlerReturnsWhilePurgeIsBlocked(t *testing.T) {
	b := newTestBot()
	channel := newCleanupChannelTarget(&discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"})
	followUps := captureImmediateCleanupFollowUps(b)
	purgeStarted := make(chan struct{})
	releasePurge := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-releasePurge:
		default:
			close(releasePurge)
		}
	})
	b.executeImmediateCleanupFn = func(context.Context, *discordChannel, *time.Duration) (int, error) {
		close(purgeStarted)
		<-releasePurge
		return 7, nil
	}

	requireReturnsWhileWorkIsBlocked(t, "immediate cleanup handler", func() {
		b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, channel, "전체")
	})
	requireSignal(t, purgeStarted, "purge to start in the background")
	select {
	case followUp := <-followUps:
		t.Fatalf("follow-up sent before the purge finished: %+v", followUp)
	default:
	}

	close(releasePurge)
	waitForBackgroundWork(t, b)
	followUp := requireImmediateCleanupFollowUp(t, followUps)
	if followUp.title != "✅ general 채널 청소 완료" || followUp.description != "모든 메시지 7개가 삭제되었습니다." {
		t.Fatalf("unexpected completion follow-up: %+v", followUp)
	}
}

func TestImmediateCleanupRejectsSecondRequestForSameChannelWhileRunning(t *testing.T) {
	b := newTestBot()
	channel := newCleanupChannelTarget(&discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"})
	otherChannel := newCleanupChannelTarget(&discordChannel{ID: "channel-2", GuildID: "guild-1", Name: "random"})
	followUps := captureImmediateCleanupFollowUps(b)
	started := make(chan string, 4)
	releasePurge := make(chan struct{})
	b.executeImmediateCleanupFn = func(_ context.Context, target *discordChannel, _ *time.Duration) (int, error) {
		started <- target.ID
		<-releasePurge
		return 1, nil
	}

	requireReturnsWhileWorkIsBlocked(t, "first immediate cleanup request", func() {
		b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, channel, "전체")
	})
	if got := requireReceive(t, started, "first purge to start"); got != channel.ID {
		t.Fatalf("first purge channel = %q, want %q", got, channel.ID)
	}

	b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, channel, "전체")
	rejection := requireImmediateCleanupFollowUp(t, followUps)
	if rejection.title != immediateCleanupBusyTitle || rejection.description != immediateCleanupBusyMessage {
		t.Fatalf("second request follow-up = %+v, want already-running rejection", rejection)
	}

	b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, otherChannel, "전체")
	if got := requireReceive(t, started, "purge on another channel to start"); got != otherChannel.ID {
		t.Fatalf("concurrent purge channel = %q, want %q", got, otherChannel.ID)
	}

	close(releasePurge)
	waitForBackgroundWork(t, b)
	for range 2 {
		if followUp := requireImmediateCleanupFollowUp(t, followUps); !strings.HasSuffix(followUp.title, "채널 청소 완료") {
			t.Fatalf("unexpected completion follow-up: %+v", followUp)
		}
	}

	b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, channel, "전체")
	waitForBackgroundWork(t, b)
	if followUp := requireImmediateCleanupFollowUp(t, followUps); followUp.title != "✅ general 채널 청소 완료" {
		t.Fatalf("request after completion follow-up = %+v, want a new purge to run", followUp)
	}
}

func TestImmediateCleanupFailureFollowUpHidesErrorDetail(t *testing.T) {
	b := newTestBot()
	channel := newCleanupChannelTarget(&discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"})
	followUps := captureImmediateCleanupFollowUps(b)
	b.executeImmediateCleanupFn = func(context.Context, *discordChannel, *time.Duration) (int, error) {
		return 2, fmt.Errorf("failed to fetch messages: Get \"https://discord.com/api/v10/channels/channel-1/messages\": token=secret")
	}

	b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, channel, "전체")
	waitForBackgroundWork(t, b)

	followUp := requireImmediateCleanupFollowUp(t, followUps)
	if followUp.title != "❌ 오류 발생" || followUp.description != immediateCleanupFailureMessage {
		t.Fatalf("failure follow-up = %+v, want fixed user-facing message", followUp)
	}
}

func TestStopInterruptsImmediateCleanupPageWait(t *testing.T) {
	b := newTestBot()
	channel := newCleanupChannelTarget(&discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"})
	followUps := captureImmediateCleanupFollowUps(b)
	fullPage := make([]*discordMessage, MessageFetchBatchSize)
	for index := range fullPage {
		fullPage[index] = &discordMessage{ID: fmt.Sprintf("message-%d", index)}
	}
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		return fullPage, nil
	}
	b.deleteChannelMessagesFn = func(_ string, messageIDs []string) int {
		return len(messageIDs)
	}
	pageWaitStarted := make(chan struct{})
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay != PageSleep {
			t.Errorf("page wait delay = %s, want %s", delay, PageSleep)
		}
		close(pageWaitStarted)
		<-ctx.Done()
		return false
	}

	requireReturnsWhileWorkIsBlocked(t, "immediate cleanup handler", func() {
		b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, channel, "전체")
	})
	requireSignal(t, pageWaitStarted, "purge to reach its page wait")

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		b.Stop()
	}()
	requireSignal(t, stopped, "Stop to return after interrupting the purge")

	followUp := requireImmediateCleanupFollowUp(t, followUps)
	want := immediateCleanupFollowUp{title: immediateCleanupInterruptedTitle, description: fmt.Sprintf(immediateCleanupInterruptedMessage, MessageFetchBatchSize)}
	if followUp != want {
		t.Fatalf("interrupted purge follow-up = %+v, want %+v", followUp, want)
	}
}

func TestExecuteImmediateCleanupStopsWhenContextIsCancelled(t *testing.T) {
	b := newTestBot()
	channel := newCleanupChannelTarget(&discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"})
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		t.Fatal("cancelled immediate cleanup must not fetch messages")
		return nil, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	deleted, err := b.executeImmediateCleanupTarget(ctx, channel, nil)

	if deleted != 0 {
		t.Fatalf("deleted = %d, want 0", deleted)
	}
	if !errors.Is(err, errImmediateCleanupInterrupted) || !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want interruption wrapping context.Canceled", err)
	}
}
