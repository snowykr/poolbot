package bot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	disgorest "github.com/disgoorg/disgo/rest"

	"poolbot/internal/database"
	"poolbot/internal/models"
	"poolbot/internal/music"
	"poolbot/internal/youtube"
)

type musicURLNoticeFullStore struct {
	musicNoticeIntentRepository
	refusals int
}

func (s *musicURLNoticeFullStore) ArmMusicNoticeIntent(context.Context, string, string, string, string, int64, database.CleanupTopologyVersion) (bool, error) {
	s.refusals++
	return false, nil
}

func TestMusicURLIngressRefusedDurableAdmissionSkipsHistory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, deleted := newMusicURLNoticeIngressFixture(t)
		b := f.bot
		b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
		store := &musicURLNoticeFullStore{musicNoticeIntentRepository: b.musicNoticeIntentStoreOverride}
		b.musicNoticeIntentStoreOverride = store
		b.runtime = musicURLNoticeSDKFixture{b.runtime, musicNoticeTestRuntime(func(req *http.Request) (*http.Response, error) {
			t.Errorf("durable cap refusal dispatched unexpected authenticated %s", req.Method)
			return nil, errors.New("unexpected request")
		}, disgorest.WithRateLimiter(musicNoticeRetryTestLimiter{
			RateLimiter: disgorest.NewNoopRateLimiter(),
			wait: func(context.Context, *disgorest.CompiledEndpoint) error {
				t.Error("durable cap refusal reached the REST limiter")
				return errors.New("unexpected rate wait")
			},
		}))}

		for range 3 {
			submitMusicURLNoticeIngress(b)
			synctest.Wait()
			requireMusicURLNoticeSourceDeleted(t, deleted)
		}
		if store.refusals != 3 || f.armedMarker != "" || len(f.expiries) != 0 {
			t.Fatalf("refusals=%d, retained marker=%t, expiries=%d; want three refusals and no notice state", store.refusals, f.armedMarker != "", len(f.expiries))
		}
	})
}

func TestMusicURLIngressBoundsHistoryAcrossCompletedJobs(t *testing.T) {
	for _, historyDenied := range []bool{true, false} {
		name := "promoted notice"
		if historyDenied {
			name = "failed history preflight"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, _ := newMusicURLNoticeIngressFixture(t)
				b := f.bot
				b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
				b.getMusicPanelConfigFn = func(guildID string) (*models.MusicChannel, error) {
					return &models.MusicChannel{GuildID: guildID, ChannelID: &f.channelID, Enabled: true, ConfigGeneration: urlNoticeIngressTestGeneration}, nil
				}
				var deleted string
				sourceRuntime := newDiscordRuntime(&discordSession{
					ChannelMessageDeleteFn: func(_, messageID string) error { deleted = messageID; return nil },
				})
				var arms, abandons, reads, writes int
				f.afterArm = func() { arms++ }
				f.abandon = func(ctx context.Context) error {
					abandons++
					return ctx.Err()
				}
				b.runtime = musicURLNoticeSDKFixture{sourceRuntime, musicNoticeTestRuntime(func(req *http.Request) (*http.Response, error) {
					if req.URL.Path != "/channels/"+f.channelID+"/messages" || f.armedMarker == "" {
						t.Errorf("request must use the original channel and a durably armed intent: %s %s", req.Method, req.URL.Path)
					}
					switch req.Method {
					case http.MethodGet:
						reads++
						if req.URL.Query().Get("limit") != "1" {
							t.Error("preflight must fetch only one history item")
						}
						if historyDenied {
							return musicNoticeTestResponse(http.StatusForbidden, `{"code":50013,"message":"Missing Permissions"}`)
						}
						return musicNoticeTestResponse(http.StatusOK, fmt.Sprintf(`[{"id":"8003","channel_id":%q}]`, f.channelID))
					case http.MethodPost:
						writes++
						var sent struct{ Content string }
						if err := json.NewDecoder(req.Body).Decode(&sent); err != nil || !strings.Contains(sent.Content, f.armedMarker) {
							t.Errorf("unmarked notice POST: %v", err)
						}
						id := snowflakeID(panelNoticeTestCreatedAt.Add(time.Duration(writes) * time.Millisecond))
						return musicNoticeTestResponse(http.StatusOK, musicNoticeTestMessage(id, f.channelID, f.botUserID, sent.Content))
					default:
						t.Errorf("unexpected request %s", req.Method)
						return nil, errors.New("unexpected request")
					}
				})}

				submit := func(index int) {
					t.Helper()
					id := fmt.Sprint(8000 + index)
					handle := musicURLMessageHandle{
						guildID: f.guildID, channelID: f.channelID, messageID: id,
						authorID: urlNoticeIngressTestRequester, content: "https://youtu.be/track", messageType: discordMessageTypeDefaultRaw,
					}
					if got := b.handleMusicURLMessageIngressHandle(handle, nil); got != musicURLIngressScheduled {
						t.Fatalf("job %d was dropped by guild work admission: %v", index, got)
					}
					synctest.Wait()
					requireMusicCapacity(t, b, 0, 0, 0)
					if deleted != id || f.armedMarker != "" {
						t.Fatalf("job %d did not settle: deleted=%q, retained marker=%t", index, deleted, f.armedMarker != "")
					}
				}

				for index := range musicURLNoticeHistoryGuildLimit + 3 {
					submit(index)
				}
				if arms != musicURLNoticeHistoryGuildLimit || reads != arms {
					t.Fatalf("one hot guild used %d durable arms and %d authenticated reads, want %d each", arms, reads, musicURLNoticeHistoryGuildLimit)
				}
				if historyDenied {
					if abandons != reads || writes != 0 || len(f.expiries) != 0 {
						t.Fatalf("preflight failures: abandons=%d posts=%d expiries=%d", abandons, writes, len(f.expiries))
					}
				} else if abandons != 0 || writes != reads || len(f.expiries) != reads {
					t.Fatalf("admitted notices: reads=%d abandons=%d posts=%d expiries=%d", reads, abandons, writes, len(f.expiries))
				}

				originalGuild, originalChannel := f.guildID, f.channelID
				f.guildID, f.channelID = "guild-2", "6002"
				submit(musicURLNoticeHistoryGuildLimit + 3)
				if reads != musicURLNoticeHistoryGuildLimit+1 {
					t.Fatalf("distinct guild did not progress after another guild exhausted its budget: reads=%d", reads)
				}
				f.guildID, f.channelID = originalGuild, originalChannel
				time.Sleep(musicURLIngressNoticeTTL)
				submit(musicURLNoticeHistoryGuildLimit + 4)
				if reads != musicURLNoticeHistoryGuildLimit+2 {
					t.Fatalf("previously exhausted guild did not resume after the window: reads=%d", reads)
				}
			})
		})
	}
}

func TestMusicURLIngressHistoryRetryCannotExceedBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, deleted := newMusicURLNoticeIngressFixture(t)
		b := f.bot
		b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
		for range musicURLNoticeHistoryGuildLimit - 1 {
			if !b.musicURLNoticeHistory.take(f.guildID) {
				t.Fatal("could not fill all but one history slot")
			}
		}
		var requests, waits int
		b.runtime = musicURLNoticeSDKFixture{b.runtime, musicNoticeTestRuntime(func(req *http.Request) (*http.Response, error) {
			requests++
			if req.Method != http.MethodGet || f.armedMarker == "" {
				t.Errorf("expected only an armed history read, got %s", req.Method)
			}
			return musicNoticeTestResponse(http.StatusTooManyRequests, `{"code":0,"message":"Too Many Requests"}`)
		}, disgorest.WithRateLimiter(musicNoticeRetryTestLimiter{
			RateLimiter: disgorest.NewNoopRateLimiter(),
			wait:        func(context.Context, *disgorest.CompiledEndpoint) error { waits++; return nil },
		}))}
		for range 2 {
			submitMusicURLNoticeIngress(b)
			synctest.Wait()
			requireMusicURLNoticeSourceDeleted(t, deleted)
		}
		if waits != 2 || requests != 1 || f.armedMarker != "" || len(f.expiries) != 0 {
			t.Fatalf("history retry: waits=%d requests=%d marker retained=%t expiries=%d; want retry veto and no further REST or notice state", waits, requests, f.armedMarker != "", len(f.expiries))
		}
	})
}

func TestMusicURLNoticeHistoryBudgetDoesNotResetUnderGuildChurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var budget musicURLNoticeHistoryBudget
		fill := func(guild string) {
			t.Helper()
			for range musicURLNoticeHistoryGuildLimit {
				if !budget.take(guild) {
					t.Fatalf("guild %s was refused before reaching its limit", guild)
				}
			}
		}
		fill("older")
		time.Sleep(time.Nanosecond)
		fill("recent")
		for index := range musicURLNoticeHistoryGuilds - 2 {
			if !budget.take(fmt.Sprintf("other-%d", index)) {
				t.Fatalf("active key %d was refused before memory filled", index)
			}
		}
		if budget.take("new") || budget.take("older") || budget.take("recent") || len(budget.guilds) != musicURLNoticeHistoryGuilds {
			t.Fatal("guild churn grew the table or evicted an unexpired window")
		}
		time.Sleep(musicURLIngressNoticeTTL - time.Nanosecond)
		if !budget.take("new") || budget.take("recent") || len(budget.guilds) != musicURLNoticeHistoryGuilds {
			t.Fatal("capacity did not reclaim only the expired window")
		}
	})
}

func TestMusicURLIngressNotifiesRequester_whenAuthorMissingVoice(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		t.Fatal("missing voice raw URL must not resolve metadata")
		return music.Track{}, nil
	}
	deleted := ""
	var notice discordMessageSpec
	var calls []string
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		calls = append(calls, "delete")
		deleted = messageID
		return nil
	}
	noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(gotChannelID string, spec discordMessageSpec) (*discordMessage, error) {
		calls = append(calls, "notice")
		if gotChannelID != channelID {
			t.Fatalf("missing-voice notice channel = %q, want %q", gotChannelID, channelID)
		}
		notice = spec
		return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
	})

	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://youtu.be/track",
		messageType: discordMessageTypeDefaultRaw,
	}, nil)
	waitForBackgroundWork(t, b)

	if result != musicURLIngressScheduled {
		t.Fatalf("expected missing-voice URL to be scheduled, got %v", result)
	}
	if deleted != "message-1" {
		t.Fatalf("expected missing-voice URL message delete, got %q", deleted)
	}
	if len(calls) != 2 || calls[0] != "notice" || calls[1] != "delete" {
		t.Fatalf("missing-voice calls = %+v, want notice before delete", calls)
	}
	requireMusicURLNoticeExpiry(t, noticeFixture, channelID)
	if notice.Content != "<@user-1>" {
		t.Fatalf("missing-voice notice content = %q, want requester mention", notice.Content)
	}
	if len(notice.Embeds) != 1 || notice.Embeds[0].Title != "❌ 오류" || notice.Embeds[0].Description != musicPanelMissingVoiceMessage || notice.Embeds[0].Color != musicCommandErrorColor {
		t.Fatalf("missing-voice notice = %+v, want canonical error embed", notice)
	}
}

func TestMusicURLIngressNotifiesRequester_whenAdmissionFails(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: req.Query, Title: "track"}, nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		return music.ErrQueueFull
	}
	deleted := ""
	var notice discordMessageSpec
	var calls []string
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		calls = append(calls, "delete")
		deleted = messageID
		return nil
	}
	noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(gotChannelID string, spec discordMessageSpec) (*discordMessage, error) {
		calls = append(calls, "notice")
		if gotChannelID != channelID {
			t.Fatalf("admission-failure notice channel = %q, want %q", gotChannelID, channelID)
		}
		notice = spec
		return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
	})

	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://youtu.be/track",
		messageType: discordMessageTypeDefaultRaw,
	}, nil)
	waitForBackgroundWork(t, b)

	if result != musicURLIngressScheduled {
		t.Fatalf("expected admission-failure URL to be scheduled, got %v", result)
	}
	if deleted != "message-1" {
		t.Fatalf("expected admission-failure URL message delete, got %q", deleted)
	}
	if len(calls) != 2 || calls[0] != "notice" || calls[1] != "delete" {
		t.Fatalf("admission-failure calls = %+v, want notice before delete", calls)
	}
	requireMusicURLNoticeExpiry(t, noticeFixture, channelID)
	if notice.Content != "<@user-1>" {
		t.Fatalf("admission-failure notice content = %q, want requester mention", notice.Content)
	}
	if len(notice.Embeds) != 1 || notice.Embeds[0].Title != "❌ 오류" || notice.Embeds[0].Description != musicAdmissionErrorMessage(music.ErrQueueFull) || notice.Embeds[0].Color != musicCommandErrorColor {
		t.Fatalf("admission-failure notice = %+v, want canonical error embed", notice)
	}
}

func requireMusicURLNoticeExpiry(t *testing.T, fixture *panelFailureNoticeFixture, channelID string) models.MessageExpiry {
	t.Helper()
	if len(fixture.expiries) != 1 {
		t.Fatalf("notice expiries = %+v, want exactly one", fixture.expiries)
	}
	row := fixture.expiries[0]
	createdAt := normalizeTimestamp(panelNoticeTestCreatedAt)
	expiresAt := createdAt.Add(musicURLIngressNoticeTTL)
	if row.GuildID != "guild-1" || row.ChannelID != channelID || row.MessageID != snowflakeID(createdAt) ||
		row.Source != models.MessageExpirySourceMusicURLNotice || row.ConfigGeneration != 1 ||
		!row.CreatedAt.Equal(createdAt) || !row.ExpiresAt.Equal(expiresAt) || !row.AvailableAt.Equal(expiresAt) {
		t.Fatalf("notice expiry = %+v, want matching guild/channel/message, music generation 1 and cleanup-config-independent TTL %v", row, musicURLIngressNoticeTTL)
	}
	return row
}

func TestMusicURLIngressNotifiesRequester_whenQueuedRawURLPlaybackFails(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("music URL playback failure notice TTL must not depend on cleanup channel config")
		return nil, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: req.Query, Title: "raw url track"}, nil
	}
	var queued music.Track
	b.enqueueMusicTrackFn = func(_ context.Context, _ string, track music.Track) error {
		queued = track
		return nil
	}
	b.suppressNextMusicPanelRefresh("guild-1")
	var originalDeletes int
	var notices []discordMessageSpec
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(gotChannelID, messageID string) error {
		if gotChannelID != channelID || messageID != "message-1" {
			t.Errorf("inline delete = %s/%s, want only the original URL message", gotChannelID, messageID)
		}
		originalDeletes++
		return nil
	}
	noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(gotChannelID string, spec discordMessageSpec) (*discordMessage, error) {
		if gotChannelID != channelID {
			t.Errorf("playback-failure notice channel = %q, want %q", gotChannelID, channelID)
		}
		notices = append(notices, spec)
		return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
	})

	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://youtu.be/track",
		messageType: discordMessageTypeDefaultRaw,
	}, nil)
	waitForBackgroundWork(t, b)
	if result != musicURLIngressScheduled {
		t.Fatalf("expected queued raw URL to be scheduled, got %v", result)
	}
	if queued.QueueItemID == "" {
		t.Fatalf("queued raw URL track queue item id = %q, want generated id", queued.QueueItemID)
	}
	if originalDeletes != 1 || len(notices) != 0 || len(noticeFixture.expiries) != 0 {
		t.Fatalf("successful enqueue: original deletes=%d notices=%d expiries=%d, want only one source delete", originalDeletes, len(notices), len(noticeFixture.expiries))
	}

	failure := music.SessionLogEvent{
		GuildID:       queued.GuildID,
		RequestedByID: queued.RequestedByID,
		TrackURL:      queued.URL,
		QueueItemID:   queued.QueueItemID,
		Error:         youtube.ErrBotVerificationRequired,
	}
	b.notifyMusicPlaybackFailure(failure)
	b.notifyMusicPlaybackFailure(failure)
	waitForBackgroundWork(t, b)

	if len(notices) != 1 {
		t.Fatalf("playback notices = %d, want exactly one across repeated failure events", len(notices))
	}
	playbackNotice := notices[0]
	if playbackNotice.Content != "<@user-1>" {
		t.Fatalf("playback-failure notice content = %q, want requester mention", playbackNotice.Content)
	}
	if playbackNotice.Ephemeral {
		t.Fatal("raw URL playback-failure channel notice must not be ephemeral")
	}
	wantDescription := "재생 실패: 선택한 곡\n실패 이유: " + musicPlaybackFailureReasonMessage(youtube.ErrBotVerificationRequired, queued.URL)
	if len(playbackNotice.Embeds) != 1 || playbackNotice.Embeds[0].Title != "❌ 오류" || playbackNotice.Embeds[0].Description != wantDescription || playbackNotice.Embeds[0].Color != musicCommandErrorColor {
		t.Fatalf("playback-failure notice = %+v, want canonical channel error embed", playbackNotice)
	}
	row := requireMusicURLNoticeExpiry(t, noticeFixture, channelID)
	lease := "playback-notice-lease"
	row.ID, row.LeaseToken = 1, &lease
	wireNoopExpiryWorkerProcessingHooks(b)
	var noticeDeletes, finalized int
	b.deleteSingleMessageFn = func(gotChannelID, messageID string) error {
		if gotChannelID != channelID || messageID != row.MessageID {
			t.Fatalf("expiry delete = %s/%s, want %s/%s", gotChannelID, messageID, channelID, row.MessageID)
		}
		noticeDeletes++
		return nil
	}
	b.deleteClaimedMessageExpiriesFn = func(_ context.Context, rows []*models.MessageExpiry) (int64, error) {
		if len(rows) != 1 || rows[0] != &row {
			t.Fatalf("finalized expiries = %+v, want only the claimed playback notice", rows)
		}
		finalized++
		return 1, nil
	}
	if err := b.processClaimedMessageExpiries(t.Context(), []*models.MessageExpiry{&row}); err != nil {
		t.Fatal(err)
	}
	if noticeDeletes != 1 || finalized != 1 {
		t.Fatalf("playback notice deletes=%d finalized=%d, want one each", noticeDeletes, finalized)
	}
}

func TestMusicURLIngressDeletesOriginalMessage_whenFailureNoticeCannotBeSent(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "" }
	var calls []string
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(_ string, messageID string) error {
		calls = append(calls, "delete:"+messageID)
		return nil
	}
	noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(string, discordMessageSpec) (*discordMessage, error) {
		calls = append(calls, "notice")
		return nil, errors.New("send failed")
	})

	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://youtu.be/track",
		messageType: discordMessageTypeDefaultRaw,
	}, nil)
	waitForBackgroundWork(t, b)

	if result != musicURLIngressScheduled {
		t.Fatalf("expected missing-voice URL to remain scheduled, got %v", result)
	}
	if len(calls) != 2 || calls[0] != "notice" || calls[1] != "delete:message-1" || len(noticeFixture.expiries) != 0 {
		t.Fatalf("failed notice calls=%v expiries=%d, want one attempted POST then source delete, with no expiry", calls, len(noticeFixture.expiries))
	}
}

func TestMusicURLIngressNoticeHidesOperationalConfigIdentifier_whenMusicTokenUnconfigured(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(context.Context, musicResolveRequest) (music.Track, error) {
		t.Fatal("unconfigured music runtime must fail before resolving metadata")
		return music.Track{}, nil
	}
	var notice discordMessageSpec
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(string, string) error { return nil }
	noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(_ string, spec discordMessageSpec) (*discordMessage, error) {
		notice = spec
		return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
	})

	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://youtu.be/track",
		messageType: discordMessageTypeDefaultRaw,
	}, nil)
	waitForBackgroundWork(t, b)

	if result != musicURLIngressScheduled {
		t.Fatalf("expected unconfigured-runtime URL to be scheduled, got %v", result)
	}
	requireMusicURLNoticeExpiry(t, noticeFixture, channelID)
	if len(notice.Embeds) != 1 {
		t.Fatalf("expected one operational fallback notice embed, got %+v", notice)
	}
	if notice.Embeds[0].Description != "음악 재생 봇이 아직 준비 중입니다. 잠시 후 다시 시도해 주세요." {
		t.Fatalf("operational fallback notice = %q, want public-safe retry guidance", notice.Embeds[0].Description)
	}
	if strings.Contains(notice.Embeds[0].Description, "MUSIC_DISCORD_TOKEN") {
		t.Fatalf("operational fallback notice leaked config identifier: %+v", notice)
	}
}

func TestMusicURLIngressNoticeHidesInternalFailureDetails_whenUnexpectedAdmissionError(t *testing.T) {
	channelID := "music-text"
	b := &Bot{runtime: newDiscordRuntime(&discordSession{})}
	b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
		return &models.MusicChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }
	b.resolveMusicTrackFn = func(_ context.Context, req musicResolveRequest) (music.Track, error) {
		return music.Track{URL: req.Query, Title: "track"}, nil
	}
	b.enqueueMusicTrackFn = func(context.Context, string, music.Track) error {
		return errors.New("queue write failed: token SECRET raw https://youtu.be/track")
	}
	var notice discordMessageSpec
	session := testRuntimeSession(b.runtime)
	session.ChannelMessageDeleteFn = func(string, string) error { return nil }
	noticeFixture := installMusicURLNoticeTestRuntime(t, b, channelID, func(_ string, spec discordMessageSpec) (*discordMessage, error) {
		notice = spec
		return &discordMessage{ID: snowflakeID(panelNoticeTestCreatedAt)}, nil
	})

	result := b.handleMusicURLMessageIngressHandle(musicURLMessageHandle{
		guildID:     "guild-1",
		channelID:   channelID,
		messageID:   "message-1",
		authorID:    "user-1",
		content:     "https://youtu.be/track",
		messageType: discordMessageTypeDefaultRaw,
	}, nil)
	waitForBackgroundWork(t, b)

	if result != musicURLIngressScheduled {
		t.Fatalf("expected unexpected-admission-error URL to be scheduled, got %v", result)
	}
	requireMusicURLNoticeExpiry(t, noticeFixture, channelID)
	if len(notice.Embeds) != 1 || notice.Embeds[0].Description != "노래를 대기열에 추가하지 못했습니다. 잠시 후 다시 시도해 주세요." {
		t.Fatalf("unexpected-admission-error notice = %+v, want public-safe generic guidance", notice)
	}
	for _, forbidden := range []string{"queue write failed", "SECRET", "https://youtu.be/track"} {
		if strings.Contains(notice.Content, forbidden) || strings.Contains(notice.Embeds[0].Description, forbidden) {
			t.Fatalf("unexpected-admission-error notice leaked %q in %+v", forbidden, notice)
		}
	}
}
