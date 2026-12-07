package bot

import (
	"context"
	"testing"
	"time"
)

func TestImmediateCleanupPanicAnswersWithFailureMessage(t *testing.T) {
	b := newTestBot()
	channel := newCleanupChannelTarget(&discordChannel{ID: "channel-1", GuildID: "guild-1", Name: "general"})
	followUps := captureImmediateCleanupFollowUps(b)
	b.executeImmediateCleanupFn = func(context.Context, *discordChannel, *time.Duration) (int, error) {
		panic("purge exploded")
	}

	b.handleImmediateCleanupTargetHandle(commandInteractionHandle{}, channel, "전체")
	waitForBackgroundWork(t, b)

	select {
	case followUp := <-followUps:
		if followUp.title != "❌ 오류 발생" || followUp.description != immediateCleanupFailureMessage {
			t.Fatalf("follow-up after a panicking purge = %+v, want the failure message", followUp)
		}
	default:
		t.Fatal("deferred acknowledgement was left unanswered after the purge panicked")
	}
	release, reserved := b.immediateCleanups.reserve(channel.ID)
	if !reserved {
		t.Fatal("panicking purge kept its channel reservation")
	}
	release()
}
