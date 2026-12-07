package bot

import (
	"slices"
	"testing"
)

func TestMusicURLMessageRefusedDuringShutdownIsAnsweredAndDeleted(t *testing.T) {
	const shutdownNotice = "봇이 종료 중이라 요청을 처리하지 못했습니다. 잠시 후 다시 시도해 주세요."

	tests := []struct {
		name           string
		voiceChannelID string
	}{
		{name: "requester in a voice channel", voiceChannelID: "voice-1"},
		{name: "requester outside voice", voiceChannelID: ""},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newMusicGuildOrderFixture(t)
			f.bot.currentMusicUserVoiceChannelIDFn = func(string, string) string { return test.voiceChannelID }
			f.bot.Stop()

			f.postURL(1)

			select {
			case notice := <-f.notices:
				requireMusicErrorSpec(t, notice, shutdownNotice)
			default:
				t.Fatal("URL message refused during shutdown was left unanswered")
			}
			enqueued, deleted, lookups := f.snapshot()
			if !slices.Equal(deleted, []string{"message-1"}) {
				t.Fatalf("deleted messages = %v, want the refused URL message removed", deleted)
			}
			if len(enqueued) != 0 || len(lookups) != 0 {
				t.Fatalf("refused request still ran: lookups=%v enqueued=%v", lookups, enqueued)
			}
		})
	}
}
