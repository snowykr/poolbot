package bot

import (
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"poolbot/internal/models"
)

func TestMusicURLPreflightAdmissionIsBoundedAndRecovers(t *testing.T) {
	tests := []struct {
		name     string
		accepted int
		active   int
		guilds   int
	}{
		{name: "per guild", accepted: maxMusicGuildWorkDepth, active: 1, guilds: 1},
		{name: "runtime", accepted: maxMusicGuildWorkAccepted, active: maxMusicGuildWorkActive, guilds: maxMusicGuildWorkAccepted},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newMusicGuildOrderFixture(t)
				blocked, release := musicCapacityBarrier(t)
				var lookups, continuations, completions atomic.Int32
				f.bot.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
					lookups.Add(1)
					<-blocked
					return nil, nil
				}
				post := func(index int) musicURLIngressAdmission {
					guildID := "guild-1"
					if test.guilds > 1 {
						guildID = fmt.Sprintf("guild-%d", index)
					}
					return f.bot.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
						guildID: guildID, channelID: f.channelID, messageID: fmt.Sprintf("message-%d", index),
						authorID: "user-1", content: musicGuildOrderTrackURL(index), messageType: discordMessageTypeDefaultRaw,
					}, func(_ *models.MusicChannel, nonMusic bool) {
						completions.Add(1)
						if nonMusic {
							continuations.Add(1)
						}
					})
				}
				for index := range test.accepted {
					if got := post(index); got != musicURLIngressScheduled {
						t.Fatalf("admission %d = %v, want scheduled", index, got)
					}
				}
				synctest.Wait()
				requireMusicCapacity(t, f.bot, test.accepted, test.active, test.guilds)
				if got := int(lookups.Load()); got != test.active {
					t.Fatalf("active config lookups = %d, want %d", got, test.active)
				}
				for index := test.accepted; index < test.accepted+2*maxMusicGuildWorkAccepted; index++ {
					if got := post(index); got != musicURLIngressDropped {
						t.Fatalf("overflow admission %d = %v, want dropped", index, got)
					}
				}
				synctest.Wait()
				requireMusicCapacity(t, f.bot, test.accepted, test.active, test.guilds)
				if got := int(completions.Load()); got != 2*maxMusicGuildWorkAccepted {
					t.Fatalf("overflow completions = %d, want one per dropped candidate", got)
				}
				if got := int(lookups.Load()); got != test.active || continuations.Load() != 0 {
					t.Fatalf("blocked preflight lookups=%d continuations=%d, want %d/0", got, continuations.Load(), test.active)
				}
				if enqueued, deleted, metadata := f.snapshot(); len(enqueued)+len(deleted)+len(metadata)+len(f.notices) != 0 {
					t.Fatalf("unvalidated or dropped messages were touched: enqueued=%v deleted=%v metadata=%v notices=%d", enqueued, deleted, metadata, len(f.notices))
				}

				release()
				synctest.Wait()
				requireMusicCapacity(t, f.bot, 0, 0, 0)
				if got := int(lookups.Load()); got != test.accepted || int(continuations.Load()) != test.accepted {
					t.Fatalf("completed lookups=%d continuations=%d, want %d each", got, continuations.Load(), test.accepted)
				}
				if got := post(test.accepted + 2*maxMusicGuildWorkAccepted); got != musicURLIngressScheduled {
					t.Fatalf("admission after recovery = %v, want scheduled", got)
				}
				synctest.Wait()
				requireMusicCapacity(t, f.bot, 0, 0, 0)
				if got := int(completions.Load()); got != test.accepted+2*maxMusicGuildWorkAccepted+1 {
					t.Fatalf("total completions = %d, want one per admitted or dropped candidate", got)
				}
				if got := int(lookups.Load()); got != test.accepted+1 || int(continuations.Load()) != test.accepted+1 {
					t.Fatalf("recovered lookups=%d continuations=%d, want %d each", got, continuations.Load(), test.accepted+1)
				}
				if enqueued, deleted, metadata := f.snapshot(); len(enqueued)+len(deleted)+len(metadata)+len(f.notices) != 0 {
					t.Fatalf("non-music preflights produced music effects: enqueued=%v deleted=%v metadata=%v notices=%d", enqueued, deleted, metadata, len(f.notices))
				}
			})
		})
	}
}
