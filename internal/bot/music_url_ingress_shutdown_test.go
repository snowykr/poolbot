package bot

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"poolbot/internal/models"
	"poolbot/internal/music"
)

func TestMusicURLMessageRefusedDuringShutdownStaysUntouched(t *testing.T) {
	for _, voiceChannelID := range []string{"voice-1", ""} {
		t.Run(fmt.Sprintf("voice_%s", voiceChannelID), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newMusicGuildOrderFixture(t)
				f.bot.currentMusicUserVoiceChannelIDFn = func(string, string) string { return voiceChannelID }
				var configLookups, continuations, completions atomic.Int32
				f.bot.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
					configLookups.Add(1)
					return &models.MusicChannel{ChannelID: &f.channelID, ConfigGeneration: 1, Enabled: true}, nil
				}
				f.bot.Stop()

				got := f.bot.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
					guildID: "guild-1", channelID: f.channelID, messageID: "message-1", authorID: "user-1",
					content: musicGuildOrderTrackURL(1), messageType: discordMessageTypeDefaultRaw,
				}, func(_ *models.MusicChannel, nonMusic bool) {
					completions.Add(1)
					if nonMusic {
						continuations.Add(1)
					}
				})
				synctest.Wait()
				if got != musicURLIngressDropped {
					t.Fatalf("shutdown admission = %v, want dropped", got)
				}
				if completions.Load() != 1 {
					t.Fatalf("shutdown completions = %d, want one skip", completions.Load())
				}
				if configLookups.Load() != 0 || continuations.Load() != 0 {
					t.Fatalf("shutdown config lookups=%d continuations=%d, want none", configLookups.Load(), continuations.Load())
				}
				enqueued, deleted, lookups := f.snapshot()
				if len(enqueued)+len(deleted)+len(lookups)+len(f.notices)+len(f.noticeFixture.expiries) != 0 {
					t.Fatalf("refused request was touched: lookups=%v enqueued=%v deleted=%v notices=%d expiries=%d", lookups, enqueued, deleted, len(f.notices), len(f.noticeFixture.expiries))
				}
				requireMusicCapacity(t, f.bot, 0, 0, 0)
			})
		})
	}
}

func TestMusicURLShutdownCancelsAuthorizedWorkButLeavesQueuedMessageUntouched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newMusicGuildOrderFixture(t)
		var configLookups, continuations, completions atomic.Int32
		getConfig := f.bot.getMusicPanelConfigFn
		f.bot.getMusicPanelConfigFn = func(guildID string) (*models.MusicChannel, error) {
			configLookups.Add(1)
			return getConfig(guildID)
		}
		f.bot.resolveMusicTrackFn = func(ctx context.Context, req musicResolveRequest) (music.Track, error) {
			f.mu.Lock()
			f.lookups = append(f.lookups, req.Query)
			f.mu.Unlock()
			<-ctx.Done()
			return music.Track{}, ctx.Err()
		}
		post := func(index int) musicURLIngressAdmission {
			return f.bot.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
				guildID: "guild-1", channelID: f.channelID, messageID: fmt.Sprintf("message-%d", index), authorID: "user-1",
				content: musicGuildOrderTrackURL(index), messageType: discordMessageTypeDefaultRaw,
			}, func(_ *models.MusicChannel, nonMusic bool) {
				completions.Add(1)
				if nonMusic {
					continuations.Add(1)
				}
			})
		}
		if got := post(1); got != musicURLIngressScheduled {
			t.Fatalf("active admission = %v, want scheduled", got)
		}
		synctest.Wait()
		if _, _, lookups := f.snapshot(); !slices.Equal(lookups, []string{musicGuildOrderTrackURL(1)}) {
			t.Fatalf("active metadata lookups = %v, want first authorized URL", lookups)
		}
		if got := post(2); got != musicURLIngressScheduled {
			t.Fatalf("queued admission = %v, want scheduled", got)
		}
		synctest.Wait()
		requireMusicCapacity(t, f.bot, 2, 1, 1)

		f.bot.Stop()
		synctest.Wait()

		if completions.Load() != 2 {
			t.Fatalf("shutdown completions = %d, want one per candidate", completions.Load())
		}
		if configLookups.Load() != 1 || continuations.Load() != 0 {
			t.Fatalf("shutdown config lookups=%d continuations=%d, want 1/0", configLookups.Load(), continuations.Load())
		}
		enqueued, deleted, lookups := f.snapshot()
		if len(enqueued) != 0 || !slices.Equal(lookups, []string{musicGuildOrderTrackURL(1)}) || !slices.Equal(deleted, []string{"message-1"}) {
			t.Fatalf("shutdown effects: lookups=%v enqueued=%v deleted=%v, want only active URL looked up and deleted", lookups, enqueued, deleted)
		}
		if len(f.notices) != 0 || len(f.noticeFixture.expiries) != 0 {
			t.Fatalf("shutdown notices = %d, expiries = %d, want no dispatch after cancellation", len(f.notices), len(f.noticeFixture.expiries))
		}
		requireMusicCapacity(t, f.bot, 0, 0, 0)
	})
}
