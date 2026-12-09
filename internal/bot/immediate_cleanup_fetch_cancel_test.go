package bot

import (
	"fmt"
	"sync/atomic"
	"testing"
)

func TestImmediateCleanupDeletesNothingFromAPageFetchedAcrossShutdown(t *testing.T) {
	b := newTestBot()
	channel := newCleanupChannelTarget(&discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"})
	followUps := captureImmediateCleanupFollowUps(b)
	fetchStarted := make(chan struct{})
	b.fetchChannelMessagesPageFn = func(string, string) ([]*discordMessage, error) {
		close(fetchStarted)
		<-b.backgroundContext().Done()
		return immediateCleanupTestPage(5), nil
	}
	var deleteCalls atomic.Int32
	b.deleteChannelMessagesFn = func(_ string, messageIDs []string) int {
		deleteCalls.Add(1)
		return len(messageIDs)
	}

	requireReturnsWhileWorkIsBlocked(t, "immediate cleanup handler", func() {
		b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, channel, "전체")
	})
	requireSignal(t, fetchStarted, "purge to start fetching")

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		b.Stop()
	}()
	requireSignal(t, stopped, "Stop to return after interrupting the purge")

	followUp := requireImmediateCleanupFollowUp(t, followUps)
	if got := deleteCalls.Load(); got != 0 {
		t.Fatalf("delete calls after shutdown cancelled the fetch = %d, want 0", got)
	}
	want := immediateCleanupFollowUp{title: immediateCleanupInterruptedTitle, description: fmt.Sprintf(immediateCleanupInterruptedMessage, 0)}
	if followUp != want {
		t.Fatalf("follow-up = %+v, want %+v", followUp, want)
	}
}
