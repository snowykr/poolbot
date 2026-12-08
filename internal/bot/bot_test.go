package bot

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/config"
	"poolbot/internal/models"
)

func terminalChannelLookupError(statusCode int, code int, message string) error {
	return &discordRESTError{
		Response: &http.Response{StatusCode: statusCode},
		Message:  &discordAPIErrorMessage{Code: code, Message: message},
	}
}

func TestUpsertTTSExternalBotUserIDCancelsSelfModeTTSSessionAndDisconnects(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))

	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		if guildID != "guild-1" {
			t.Fatalf("unexpected guild lookup: %s", guildID)
		}
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.upsertTTSExternalBotUserIDFn = func(guildID, userID string) error {
		if guildID != "guild-1" || userID != "external-bot" {
			t.Fatalf("unexpected selected-bot upsert args: %s/%s", guildID, userID)
		}
		selectedBotUserID = userID
		return nil
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		select {
		case cancelled <- struct{}{}:
		default:
		}
		return ctx.Err()
	}

	manager := b.getTTSSessionManager()

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-1 returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for self-mode playback to start")
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-2", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue job-2 returned error: %v", err)
	}

	if err := b.upsertTTSExternalBotUserID("guild-1", "external-bot"); err != nil {
		t.Fatalf("upsertTTSExternalBotUserID returned error: %v", err)
	}

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("expected self-mode session context to be cancelled after switching to external bot")
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		_, _, _, _, ok := manager.sessionSnapshot("guild-1")
		if !ok {
			if conn.disconnectCalls.Load() != 1 {
				t.Fatalf("expected one voice disconnect after external-bot switch, got %d", conn.disconnectCalls.Load())
			}
			if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "" {
				t.Fatalf("expected no locked voice channel after cancellation, got %q", got)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected external-bot switch to clear the in-memory TTS session")
}

func TestReplaceTTSChannelConfigCancelsSelfModeTTSSessionAndDisconnects(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))

	selectedBotUserID := "poolbot"
	chatRoleID := "role-chat"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ChatRoleID: &chatRoleID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.replaceTTSChannelConfigFn = func(config *models.TTSChannelConfig) error {
		if config == nil {
			t.Fatal("expected replacement config")
		}
		selectedBotUserID = *config.ExternalBotUserID
		return nil
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		select {
		case cancelled <- struct{}{}:
		default:
		}
		return ctx.Err()
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-1 returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for self-mode playback to start")
	}

	externalBotUserID := "external-bot"
	previousSelectedBotUserID, previousLookupErr := b.currentSelectedTTSBotUserID("guild-1")
	if err := b.replaceTTSChannelConfigFn(&models.TTSChannelConfig{GuildID: "guild-1", ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true}); err != nil {
		t.Fatalf("replaceTTSChannelConfigFn returned error: %v", err)
	}
	b.invalidateTTSChannelConfigCache("guild-1")
	hasConfig, _, _ := activeTTSAccessConfigIDs(&models.TTSChannel{GuildID: "guild-1", ExternalBotUserID: &externalBotUserID, ChatRoleID: &chatRoleID, Enabled: true})
	b.setTTSAccessGuildConfigInterest("guild-1", hasConfig)
	b.cancelSelfModeTTSIfDeselected("guild-1", previousSelectedBotUserID, normalizeOptionalString(&externalBotUserID), previousLookupErr != nil)

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("expected replaceTTSChannelConfig to cancel active self-mode session")
	}
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected one voice disconnect after replaceTTSChannelConfig, got %d", conn.disconnectCalls.Load())
	}
}

func TestBotStopCancelsTTSSessionWorkersAndDisconnectsVoice(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	bindTestDiscordSession(b, newSessionWithUser("poolbot"))
	selectedBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		select {
		case cancelled <- struct{}{}:
		default:
		}
		return ctx.Err()
	}

	closed := false
	b.sessionCloseFn = func() error {
		closed = true
		return nil
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-1 returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active TTS session before stop")
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "user-2", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue job-2 returned error: %v", err)
	}

	b.Stop()

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("expected Bot.Stop to cancel active guild TTS workers")
	}
	if !closed {
		t.Fatal("expected Bot.Stop to close the Discord session")
	}
	awaitTTSSessionClear(t, manager, "guild-1")
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected Bot.Stop to disconnect active TTS voice connection once, got %d", conn.disconnectCalls.Load())
	}
	if got := manager.CurrentTargetVoiceChannelID("guild-1"); got != "" {
		t.Fatalf("expected no locked voice channel after Bot.Stop, got %q", got)
	}
}

func TestOnVoiceStateUpdateCancelsTTSSessionWhenBotBecomesAlone(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active TTS session")
	}

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}}}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	})

	awaitTTSSessionClear(t, manager, "guild-1")
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected one disconnect after bot became alone, got %d", conn.disconnectCalls.Load())
	}
}

func TestOnVoiceStateUpdateKeepsTTSSessionWhenHumanListenerRemains(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
		{GuildID: "guild-1", UserID: "user-2", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-2", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active TTS session")
	}

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-2", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-2", Bot: false}}},
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	})

	time.Sleep(50 * time.Millisecond)
	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
		t.Fatal("expected active TTS session to remain while another human listener is still present")
	}
	if conn.disconnectCalls.Load() != 0 {
		t.Fatalf("expected no disconnect while another human remains, got %d", conn.disconnectCalls.Load())
	}

	manager.CancelGuild("guild-1")
	awaitTTSSessionClear(t, manager, "guild-1")
}

func TestOnVoiceStateUpdateCancelsTTSSessionWhenBotLeavesTargetChannel(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active TTS session")
	}

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}}}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
	})

	awaitTTSSessionClear(t, manager, "guild-1")
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected one disconnect after bot left target channel, got %d", conn.disconnectCalls.Load())
	}
}

func TestOnVoiceStateUpdateCancelsTTSSessionWhenBotLeavesTargetChannelWithoutVoiceStateSnapshot(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active TTS session")
	}

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}}}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
	})

	awaitTTSSessionClear(t, manager, "guild-1")
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected one disconnect after bot left target channel without current snapshot, got %d", conn.disconnectCalls.Load())
	}
}

func TestOnVoiceStateUpdateCancelsConnectedTTSSessionWhenBotMovesWithoutBeforeUpdate(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	conn := &fakeTTSVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	started := make(chan struct{}, 1)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnected(conn)
		select {
		case started <- struct{}{}:
		default:
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "user-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for active TTS session")
	}

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{
		{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-2", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
		{GuildID: "guild-1", UserID: "user-1", ChannelID: "voice-2", Member: &discordMember{User: &discordUser{ID: "user-1", Bot: false}}},
	}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState: &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-2", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
	})

	awaitTTSSessionClear(t, manager, "guild-1")
	if conn.disconnectCalls.Load() != 1 {
		t.Fatalf("expected one disconnect after bot moved away from target channel without before snapshot, got %d", conn.disconnectCalls.Load())
	}
}

func TestOnVoiceStateUpdateKeepsReservedTTSSessionWhenBotNotYetPresent(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "author-1", Bot: false}}},
		{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener-1", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	playbackBlocked := make(chan struct{})
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		<-playbackBlocked
		return context.Canceled
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-reserved", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateReserved)

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "author-1", Bot: false}}}}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener-1", Bot: false}}},
	})

	time.Sleep(50 * time.Millisecond)
	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
		t.Fatal("expected reserved TTS session to remain while bot is not yet present in voice")
	}

	close(playbackBlocked)
	awaitTTSSessionClear(t, manager, "guild-1")
}

func TestOnVoiceStateUpdateKeepsReservedOrConnectingTTSSessionWhenBotMoveLacksBeforeUpdate(t *testing.T) {
	tests := []struct {
		name           string
		awaitState     ttsSessionState
		runPlaybackJob func(*ttsSessionPlaybackControl, <-chan struct{})
	}{
		{
			name:       "reserved",
			awaitState: ttsSessionStateReserved,
			runPlaybackJob: func(_ *ttsSessionPlaybackControl, playbackBlocked <-chan struct{}) {
				<-playbackBlocked
			},
		},
		{
			name:       "connecting",
			awaitState: ttsSessionStateConnecting,
			runPlaybackJob: func(control *ttsSessionPlaybackControl, playbackBlocked <-chan struct{}) {
				control.SetConnecting()
				<-playbackBlocked
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := newTestBot()
			b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
			session := newTestSessionWithUser("poolbot", "PoolBot", true)
			bindTestDiscordSession(b, session)

			selectedBotUserID := "poolbot"
			channelID := "tts-text"
			b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
				return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
			}
			b.scheduleGuildTTSAccessReconcileFn = func(string) {}

			if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
				{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "author-1", Bot: false}}},
				{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener-1", Bot: false}}},
			}}); err != nil {
				t.Fatalf("failed to seed guild state: %v", err)
			}

			playbackBlocked := make(chan struct{})
			b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
				tt.runPlaybackJob(control, playbackBlocked)
				return context.Canceled
			}

			manager := b.getTTSSessionManager()
			if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-state", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
				t.Fatalf("enqueue returned error: %v", err)
			}
			awaitPlaybackState(t, manager, "guild-1", tt.awaitState)

			guild, err := session.State.Guild("guild-1")
			if err != nil {
				t.Fatalf("failed to fetch seeded guild state: %v", err)
			}
			guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-2", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}}}

			b.onVoiceStateUpdate(&discordVoiceStateUpdate{
				VoiceState: &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-2", Member: &discordMember{User: &discordUser{ID: "poolbot", Bot: true}}},
			})

			time.Sleep(50 * time.Millisecond)
			if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
				t.Fatalf("expected %s TTS session to remain while bot move lacked before snapshot", tt.awaitState)
			}

			close(playbackBlocked)
			awaitTTSSessionClear(t, manager, "guild-1")
		})
	}
}

func TestOnVoiceStateUpdateKeepsConnectingTTSSessionWhenBotNotYetPresent(t *testing.T) {
	b := newTestBot()
	b.config = &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: 2}
	session := newTestSessionWithUser("poolbot", "PoolBot", true)
	bindTestDiscordSession(b, session)

	selectedBotUserID := "poolbot"
	channelID := "tts-text"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.scheduleGuildTTSAccessReconcileFn = func(string) {}

	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{
		{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "author-1", Bot: false}}},
		{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener-1", Bot: false}}},
	}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}

	playbackBlocked := make(chan struct{})
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		control.SetConnecting()
		<-playbackBlocked
		return context.Canceled
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-connecting", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: 1, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnecting)

	guild, err := session.State.Guild("guild-1")
	if err != nil {
		t.Fatalf("failed to fetch seeded guild state: %v", err)
	}
	guild.VoiceStates = []*discordVoiceState{{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "author-1", Bot: false}}}}

	b.onVoiceStateUpdate(&discordVoiceStateUpdate{
		VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: ""},
		BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1", Member: &discordMember{User: &discordUser{ID: "listener-1", Bot: false}}},
	})

	time.Sleep(50 * time.Millisecond)
	if _, _, _, _, ok := manager.sessionSnapshot("guild-1"); !ok {
		t.Fatal("expected connecting TTS session to remain while bot is not yet present in voice")
	}

	close(playbackBlocked)
	awaitTTSSessionClear(t, manager, "guild-1")
}

func TestLoadPersistentDataSkipsUnknownMode(t *testing.T) {
	b := newTestBot()
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return []*models.Channel{{
			GuildID:   "guild-1",
			ChannelID: "channel-unknown",
			Enabled:   true,
			Option:    "mystery",
			Interval:  300,
		}}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("channel lookup should not happen for invalid mode %s", channelID)
		return nil, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("API fetch should not happen for invalid mode %s", channelID)
		return nil, nil
	}
	b.launchInactiveStartupRestoreFn = func(guildID, channelID string, _ int, _ *time.Time) {
		t.Fatalf("invalid mode should not schedule inactive restore for %s/%s", guildID, channelID)
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, _ time.Duration) {
		t.Fatalf("invalid mode should not schedule timer recovery for %s/%s", guildID, channelID)
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}
}

func TestLoadPersistentDataSkipsInvalidIntervalBeforeChannelFetch(t *testing.T) {
	tests := []struct {
		name     string
		option   string
		interval int
	}{
		{name: "inactive interval must be positive", option: CleanupModeInactive, interval: 0},
		{name: "timer interval must be at least one minute", option: CleanupModeTimer, interval: models.TimerCleanupMinimumIntervalSeconds - 1},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			b := newTestBot()
			b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
				return []*models.Channel{{
					GuildID:   "guild-1",
					ChannelID: "channel-invalid",
					Enabled:   true,
					Option:    test.option,
					Interval:  test.interval,
				}}, nil
			}
			b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
				t.Fatalf("cached channel lookup should not happen for %s", channelID)
				return nil, nil
			}
			b.getChannelFn = func(channelID string) (*discordChannel, error) {
				t.Fatalf("API fetch should not happen for %s", channelID)
				return nil, nil
			}
			b.launchInactiveStartupRestoreFn = func(guildID, channelID string, _ int, _ *time.Time) {
				t.Fatalf("invalid interval should not schedule inactive restore for %s/%s", guildID, channelID)
			}
			b.launchTimerStartupRestoreFn = func(guildID, channelID string, _ time.Duration) {
				t.Fatalf("invalid interval should not schedule timer queue recovery for %s/%s", guildID, channelID)
			}

			if err := b.loadPersistentData(); err != nil {
				t.Fatalf("loadPersistentData returned error: %v", err)
			}
		})
	}
}

func TestOnMessageCreateUpdatesInactiveLastActivity(t *testing.T) {
	updates := 0

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeInactive,
			Interval:  300,
		}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("channel fetch should not be needed when GuildID is present for %s", channelID)
		return nil, nil
	}
	b.refreshInactiveLastActivityFn = func(guildID, channelID string, lastActivity *time.Time) error {
		updates++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected last activity update: %s/%s", guildID, channelID)
		}
		if lastActivity == nil {
			t.Fatal("expected last activity timestamp")
		}
		if lastActivity.Location() != time.UTC {
			t.Fatalf("expected UTC timestamp, got %s", lastActivity.Location())
		}
		if lastActivity.Nanosecond()%1000 != 0 {
			t.Fatalf("expected microsecond precision timestamp, got %d", lastActivity.Nanosecond())
		}
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Author:    &discordUser{ID: "user-1"},
	}})

	if updates != 1 {
		t.Fatalf("expected 1 last activity update, got %d", updates)
	}
}

func TestOnMessageCreateEnqueueTimerExpiry(t *testing.T) {
	messageTime := time.Date(2026, time.March, 15, 12, 34, 56, 789000000, time.UTC)
	messageID := snowflakeID(messageTime)
	configGeneration := int64(9)
	inserts := 0

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         300,
			ConfigGeneration: configGeneration,
		}, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer mode should not update last activity")
		return nil
	}

	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		inserts++
		if expiry == nil {
			t.Fatal("expected message expiry payload")
		}
		if expiry.GuildID != "guild-1" || expiry.ChannelID != "channel-1" || expiry.MessageID != messageID {
			t.Fatalf("unexpected expiry identity: %+v", expiry)
		}
		if expiry.Source != models.MessageExpirySourceUserMessage {
			t.Fatalf("expected user message source, got %+v", expiry)
		}
		if expectedInterval != 300 {
			t.Fatalf("expected guarded insert interval 300, got %d", expectedInterval)
		}
		if expectedConfigGeneration != configGeneration {
			t.Fatalf("expected guarded insert generation %d, got %d", configGeneration, expectedConfigGeneration)
		}
		expectedCreatedAt := normalizeTimestamp(messageTime)
		if !expiry.CreatedAt.Equal(expectedCreatedAt) {
			t.Fatalf("expected created_at %v, got %+v", expectedCreatedAt, expiry)
		}
		expectedExpiresAt := expectedCreatedAt.Add(300 * time.Second)
		if !expiry.ExpiresAt.Equal(expectedExpiresAt) {
			t.Fatalf("expected expires_at %v, got %+v", expectedExpiresAt, expiry)
		}
		if !expiry.AvailableAt.Equal(expectedExpiresAt) {
			t.Fatalf("expected available_at to match expires_at %v, got %+v", expectedExpiresAt, expiry)
		}
		if expiry.ConfigGeneration != configGeneration {
			t.Fatalf("expected config generation %d, got %+v", configGeneration, expiry)
		}
		return true, nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	if inserts != 1 {
		t.Fatalf("expected exactly one guarded expiry insert, got %d", inserts)
	}
}

func TestOnMessageCreateSkipsRecoveryWhenGuildIDRemainsEmpty(t *testing.T) {
	b := newTestBot()
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != "channel-1" {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return &discordChannel{ID: channelID}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("message create should skip config lookup when guild ID remains empty after channel lookup")
		return nil, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		t.Fatal("message create should not launch recovery when guild ID remains empty")
		return false
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		ChannelID: "channel-1",
		ID:        snowflakeID(time.Date(2026, time.March, 15, 12, 34, 56, 0, time.UTC)),
		Author:    &discordUser{ID: "user-1"},
	}})

	b.messageCreateRecoveriesMux.Lock()
	defer b.messageCreateRecoveriesMux.Unlock()
	if len(b.messageCreateRecoveries) != 0 {
		t.Fatalf("expected no message create recovery state, got %+v", b.messageCreateRecoveries)
	}
}

func TestOnMessageCreateEnqueueFailureLaunchesTimerQueueRecovery(t *testing.T) {
	messageTime := time.Date(2026, time.March, 15, 12, 34, 56, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	launches := 0

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  300,
		}, nil
	}

	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		return false, fmt.Errorf("database unavailable")
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launches++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected queue recovery launch to ignore discord sweep delay, got %v", firstSweepDelay)
		}
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	if launches != 1 {
		t.Fatalf("expected failed live enqueue to launch one timer queue recovery, got %d", launches)
	}
}

func TestOnMessageCreateConfigLookupFailureRecoversAffectedTimerChannelOnly(t *testing.T) {
	messageID := snowflakeID(time.Date(2026, time.March, 15, 12, 40, 0, 0, time.UTC))
	var loadCalls atomic.Int32
	var configLookups atomic.Int32
	recoveryStarted := make(chan struct{}, 1)

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		if configLookups.Add(1) == 1 {
			return nil, fmt.Errorf("temporary db error")
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300}, nil
	}
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		loadCalls.Add(1)
		return nil, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer recovery should not update inactive last activity")
		return nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		t.Fatal("message-create config lookup recovery should reconcile via channel recovery, not guarded enqueue")
		return false, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
		select {
		case recoveryStarted <- struct{}{}:
		default:
		}
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	select {
	case <-recoveryStarted:
	case <-time.After(time.Second):
		t.Fatal("expected config lookup failure to launch scoped timer recovery")
	}
	if got := loadCalls.Load(); got != 0 {
		t.Fatalf("expected no startup-wide persistent-data recovery load, got %d", got)
	}
	if got := configLookups.Load(); got != 2 {
		t.Fatalf("expected one failed lookup and one scoped recovery lookup, got %d", got)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		b.messageCreateRecoveriesMux.Lock()
		_, exists := b.messageCreateRecoveries["guild-1:channel-1"]
		b.messageCreateRecoveriesMux.Unlock()
		if !exists {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	b.messageCreateRecoveriesMux.Lock()
	defer b.messageCreateRecoveriesMux.Unlock()
	if recoveryState := b.messageCreateRecoveries["guild-1:channel-1"]; recoveryState != nil {
		t.Fatal("expected message-create recovery state to clear after timer recovery launch")
	}
}

func TestOnMessageCreateConfigLookupFailureRecoversInactiveLastActivity(t *testing.T) {
	messageTime := time.Date(2026, time.March, 15, 12, 40, 0, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	var loadCalls atomic.Int32
	var configLookups atomic.Int32
	updated := make(chan *time.Time, 1)

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		if configLookups.Add(1) == 1 {
			return nil, fmt.Errorf("temporary db error")
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300}, nil
	}
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		loadCalls.Add(1)
		return nil, nil
	}
	b.launchTimerStartupRestoreFn = func(string, string, time.Duration) {
		t.Fatal("inactive recovery should not launch timer queue recovery")
	}
	b.refreshInactiveLastActivityFn = func(guildID, channelID string, lastActivity *time.Time) error {
		if guildID != "guild-1" || channelID != "channel-1" {
			return fmt.Errorf("unexpected inactive recovery target: %s/%s", guildID, channelID)
		}
		if lastActivity == nil {
			t.Fatal("expected recovered last activity timestamp")
		}
		select {
		case updated <- normalizeTimePtr(lastActivity):
		default:
		}
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	select {
	case lastActivity := <-updated:
		if lastActivity == nil || !lastActivity.Equal(normalizeTimestamp(messageTime)) {
			t.Fatalf("expected recovered last activity %v, got %v", normalizeTimestamp(messageTime), lastActivity)
		}
	case <-time.After(time.Second):
		t.Fatal("expected config lookup failure to recover inactive last activity")
	}
	if got := loadCalls.Load(); got != 0 {
		t.Fatalf("expected no startup-wide persistent-data recovery load, got %d", got)
	}
	if got := configLookups.Load(); got != 2 {
		t.Fatalf("expected one failed lookup and one scoped recovery lookup, got %d", got)
	}
}

func TestOnMessageCreateConfigLookupFailureCoalescesTimerRecoveryPerChannel(t *testing.T) {
	firstMessageID := snowflakeID(time.Date(2026, time.March, 15, 12, 40, 0, 0, time.UTC))
	secondMessageID := snowflakeID(time.Date(2026, time.March, 15, 12, 41, 0, 0, time.UTC))
	var configLookups atomic.Int32
	var launches atomic.Int32
	waitStarted := make(chan struct{}, 1)
	releaseWait := make(chan struct{})

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		switch configLookups.Add(1) {
		case 1, 2, 3:
			return nil, fmt.Errorf("temporary db error")
		default:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300}, nil
		}
	}
	b.cleanupWaitFn = func(ctx context.Context, delay time.Duration) bool {
		if delay <= 0 {
			t.Fatalf("expected positive retry delay, got %v", delay)
		}
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		select {
		case <-releaseWait:
			return true
		case <-ctx.Done():
			return false
		}
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
		launches.Add(1)
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        firstMessageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected first scoped recovery to enter retry wait")
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        secondMessageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	close(releaseWait)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if launches.Load() == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := launches.Load(); got != 1 {
		t.Fatalf("expected one coalesced timer recovery launch, got %d", got)
	}
	if got := configLookups.Load(); got != 4 {
		t.Fatalf("expected two message lookups, one recovery retry lookup, and one successful scoped recovery lookup, got %d", got)
	}
}

func TestOnMessageCreateConfigChangeBeforeGuardedInsertLaunchesTimerQueueRecovery(t *testing.T) {
	messageTime := time.Date(2026, time.March, 15, 12, 34, 56, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	lookupCalls := 0
	inserts := 0
	launches := 0

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if lookupCalls == 1 {
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300, ConfigGeneration: 9}, nil
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600, ConfigGeneration: 10}, nil
	}

	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		inserts++
		if expiry == nil || expiry.MessageID != messageID {
			t.Fatalf("unexpected guarded insert payload: %+v", expiry)
		}
		if expectedInterval != 300 || expectedConfigGeneration != 9 {
			t.Fatalf("unexpected guarded insert snapshot interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return false, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launches++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "user-1"},
	}})

	if inserts != 1 {
		t.Fatalf("expected one guarded insert attempt before config drift recovery, got %d", inserts)
	}
	if launches != 1 {
		t.Fatalf("expected one timer queue recovery launch after config drift, got %d", launches)
	}
	if lookupCalls != 2 {
		t.Fatalf("expected one snapshot lookup and one drift revalidation, got %d", lookupCalls)
	}
}

func TestEnqueueGuardedTimerExpiryInsertedRowStillLaunchesRecoveryWhenConfigChanged(t *testing.T) {
	messageTime := time.Date(2026, time.March, 15, 12, 34, 56, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	lookupCalls := 0
	launches := 0

	b := newTestBot()
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		if expiry == nil || expiry.MessageID != messageID {
			t.Fatalf("unexpected guarded insert payload: %+v", expiry)
		}
		if expectedInterval != 300 || expectedConfigGeneration != 9 {
			t.Fatalf("unexpected guarded insert snapshot interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return true, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 600, ConfigGeneration: 10}, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launches++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	b.enqueueGuardedTimerExpiry("guild-1", "channel-1", messageID, models.MessageExpirySourceUserMessage, 300, 9, 1)

	if launches != 1 {
		t.Fatalf("expected inserted stale row to trigger one timer queue recovery launch, got %d", launches)
	}
	if lookupCalls != 1 {
		t.Fatalf("expected one live config revalidation after guarded insert, got %d", lookupCalls)
	}
}

func TestOnMessageCreateSkipsInactive(t *testing.T) {
	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeInactive,
			Interval:  300,
		}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		t.Fatal("inactive mode should not enqueue timer expiry rows")
		return false, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        snowflakeID(time.Date(2026, time.March, 15, 12, 34, 56, 0, time.UTC)),
		Author:    &discordUser{ID: "user-1"},
	}})
}

func TestOnMessageCreateEnqueuesThirdPartyBotTimerExpiry(t *testing.T) {
	messageTime := time.Date(2026, time.March, 15, 12, 34, 56, 123000000, time.UTC)
	messageID := snowflakeID(messageTime)
	configGeneration := int64(13)
	inserts := 0

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         300,
			ConfigGeneration: configGeneration,
		}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		inserts++
		if expiry == nil {
			t.Fatal("expected message expiry payload")
		}
		if expiry.GuildID != "guild-1" || expiry.ChannelID != "channel-1" || expiry.MessageID != messageID {
			t.Fatalf("unexpected expiry identity: %+v", expiry)
		}
		if expiry.Source != models.MessageExpirySourceUserMessage {
			t.Fatalf("expected gateway message source, got %+v", expiry)
		}
		if expectedInterval != 300 || expectedConfigGeneration != configGeneration {
			t.Fatalf("unexpected guarded insert snapshot interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		expectedCreatedAt := normalizeTimestamp(messageTime)
		if !expiry.CreatedAt.Equal(expectedCreatedAt) {
			t.Fatalf("expected created_at %v, got %+v", expectedCreatedAt, expiry)
		}
		return true, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer mode should not update last activity for bot-authored messages")
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "bot-1", Bot: true},
	}})

	if inserts != 1 {
		t.Fatalf("expected bot-authored timer message to enqueue one guarded expiry insert, got %d", inserts)
	}
}

func TestOnMessageCreateSkipsSelfAuthoredBotTimerExpiry(t *testing.T) {
	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-1"}}}})
	configLookups := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configLookups++
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		t.Fatalf("self-authored bot gateway messages should not enqueue timer expiry rows: %+v", expiry)
		return false, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer mode should not update last activity for self-authored bot messages")
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        snowflakeID(time.Date(2026, time.March, 15, 12, 34, 56, 123000000, time.UTC)),
		Author:    &discordUser{ID: "bot-1", Bot: true},
	}})

	if configLookups != 0 {
		t.Fatalf("expected self-authored bot timer message to skip config lookup, got %d", configLookups)
	}
}

func TestOnMessageCreateSkipsSelfAuthoredBotTimerExpiryUsingHandlerSession(t *testing.T) {
	b := newTestBot()
	configLookups := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configLookups++
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		t.Fatalf("self-authored bot gateway messages should not enqueue timer expiry rows when handler session identifies the bot: %+v", expiry)
		return false, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("timer mode should not update last activity for self-authored bot messages")
		return nil
	}

	session := &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-1"}}}}
	bindTestDiscordSession(b, session)
	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        snowflakeID(time.Date(2026, time.March, 15, 12, 34, 56, 123000000, time.UTC)),
		Author:    &discordUser{ID: "bot-1", Bot: true},
	}})

	if configLookups != 0 {
		t.Fatalf("expected self-authored bot timer message to skip config lookup when handler session identifies the bot, got %d", configLookups)
	}
}

func TestOnMessageCreateBotInactiveMessageSkipsLastActivityUpdate(t *testing.T) {
	b := newTestBot()
	configLookups := 0
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configLookups++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeInactive,
			Interval:  300,
		}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		t.Fatal("bot-authored inactive messages should not enqueue timer expiry rows")
		return false, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("bot-authored inactive messages should not update last activity")
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		ID:        snowflakeID(time.Date(2026, time.March, 15, 12, 34, 56, 0, time.UTC)),
		Author:    &discordUser{ID: "bot-1", Bot: true},
	}})

	if configLookups != 1 {
		t.Fatalf("expected one config lookup for bot-authored inactive message, got %d", configLookups)
	}
}

func TestOnMessageCreateSelfBotTimerMessageWithoutGuildIDResolvesChannelThenSkipsTimerExpiry(t *testing.T) {
	b := newTestBot()
	bindTestDiscordSession(b, &discordSession{State: &discordState{Ready: discordReady{User: &discordUser{ID: "bot-1"}}}})
	messageTime := time.Date(2026, time.March, 15, 12, 35, 56, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	channelLookups := 0
	configLookups := 0
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		channelLookups++
		if channelID != "channel-1" {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return &discordChannel{ID: channelID, GuildID: "guild-1"}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		configLookups++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  300,
		}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		t.Fatalf("self-authored bot gateway messages should not enqueue timer expiry rows after guild resolution: %+v", expiry)
		return false, nil
	}
	b.refreshInactiveLastActivityFn = func(string, string, *time.Time) error {
		t.Fatal("self-authored bot timer messages should not update last activity")
		return nil
	}

	b.onMessageCreate(&discordMessageCreate{Message: &discordMessage{
		ChannelID: "channel-1",
		ID:        messageID,
		Author:    &discordUser{ID: "bot-1", Bot: true},
	}})

	if channelLookups != 1 {
		t.Fatalf("expected one guild-resolution channel lookup, got %d", channelLookups)
	}
	if configLookups != 0 {
		t.Fatalf("expected self-authored bot timer message to skip config lookup after guild resolution, got %d", configLookups)
	}
}

func TestCreateFollowupMessageEnqueueTimerExpiry(t *testing.T) {
	messageTime := time.Date(2026, time.March, 16, 9, 45, 12, 456000000, time.UTC)
	messageID := snowflakeID(messageTime)
	configGeneration := int64(11)
	inserts := 0

	b := newTestBot()
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		if !wait {
			t.Fatal("expected followup send to request wait=true")
		}
		if params == nil || params.Flags != 0 {
			t.Fatalf("expected non-ephemeral followup params, got %+v", params)
		}
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         180,
			ConfigGeneration: configGeneration,
		}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("channel fetch should not be needed when interaction guild ID is present for %s", channelID)
		return nil, nil
	}

	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		inserts++
		if expiry == nil {
			t.Fatal("expected followup expiry payload")
		}
		if expiry.GuildID != "guild-1" || expiry.ChannelID != "channel-1" || expiry.MessageID != messageID {
			t.Fatalf("unexpected expiry identity: %+v", expiry)
		}
		if expiry.Source != models.MessageExpirySourceBotFollowup {
			t.Fatalf("expected bot followup source, got %+v", expiry)
		}
		if expectedInterval != 180 {
			t.Fatalf("expected guarded insert interval 180, got %d", expectedInterval)
		}
		if expectedConfigGeneration != configGeneration {
			t.Fatalf("expected guarded insert generation %d, got %d", configGeneration, expectedConfigGeneration)
		}
		expectedCreatedAt := normalizeTimestamp(messageTime)
		if !expiry.CreatedAt.Equal(expectedCreatedAt) {
			t.Fatalf("expected created_at %v, got %+v", expectedCreatedAt, expiry)
		}
		expectedExpiresAt := expectedCreatedAt.Add(180 * time.Second)
		if !expiry.ExpiresAt.Equal(expectedExpiresAt) {
			t.Fatalf("expected expires_at %v, got %+v", expectedExpiresAt, expiry)
		}
		if !expiry.AvailableAt.Equal(expectedExpiresAt) {
			t.Fatalf("expected available_at %v, got %+v", expectedExpiresAt, expiry)
		}
		if expiry.ConfigGeneration != configGeneration {
			t.Fatalf("expected config generation %d, got %+v", configGeneration, expiry)
		}
		return true, nil
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
	if inserts != 1 {
		t.Fatalf("expected exactly one guarded followup expiry insert, got %d", inserts)
	}
}

func TestCreateFollowupMessageEnqueuesTimerExpiryForNativeHandle(t *testing.T) {
	messageID := snowflakeID(time.Date(2026, time.March, 16, 10, 15, 0, 0, time.UTC))
	inserts := 0

	b := newTestBot()
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return &models.Channel{
			GuildID:          guildID,
			ChannelID:        channelID,
			Enabled:          true,
			Option:           CleanupModeTimer,
			Interval:         90,
			ConfigGeneration: 7,
		}, nil
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		inserts++
		if expiry == nil {
			t.Fatal("expected followup expiry payload")
		}
		if expiry.GuildID != "guild-1" || expiry.ChannelID != "channel-1" || expiry.MessageID != messageID {
			t.Fatalf("unexpected expiry identity: %+v", expiry)
		}
		if expectedInterval != 90 || expectedConfigGeneration != 7 {
			t.Fatalf("unexpected guarded insert config: interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return true, nil
	}

	handle := commandInteractionHandle{
		guildID:   "guild-1",
		channelID: "channel-1",
		followupSpecFn: func(spec commandMessageSpec) (*discordMessage, error) {
			if spec.Ephemeral {
				t.Fatalf("expected non-ephemeral native followup spec, got %+v", spec)
			}
			return &discordMessage{ID: messageID}, nil
		},
	}

	message, err := b.createFollowupMessageHandle(handle, true, commandMessageSpec{})
	if err != nil {
		t.Fatalf("createFollowupMessageHandle returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
	if inserts != 1 {
		t.Fatalf("expected native followup expiry insert, got %d", inserts)
	}
}

func TestRespondToInteractionUsesConfiguredHandler(t *testing.T) {
	b := newTestBot()

	b.interactionRespondHandleFn = func(_ commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		response := spec.discordInteractionResponse(responseType)
		_ = response
		if response == nil || response.Type != discordInteractionResponseDeferredMessageWithSource {
			t.Fatalf("unexpected interaction response: %+v", response)
		}
		return nil
	}

	err := b.respondToInteractionHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{}}, ""), commandMessageSpec{Ephemeral: true}, commandInteractionResponseDeferredMessage)
	if err != nil {
		t.Fatalf("respondToInteraction returned error: %v", err)
	}
}

func TestRespondToInteractionReturnsErrorWithoutHandler(t *testing.T) {
	b := newTestBot()

	err := b.respondToInteractionHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{}}, ""), commandMessageSpec{Ephemeral: true}, commandInteractionResponseDeferredMessage)
	if err == nil || !strings.Contains(err.Error(), "interaction response handler is unavailable") {
		t.Fatalf("expected interaction handler unavailable error, got %v", err)
	}
}

func TestCreateFollowupMessageUsesConfiguredHandler(t *testing.T) {
	b := newTestBot()
	messageID := snowflakeID(time.Date(2026, time.March, 16, 10, 20, 0, 0, time.UTC))

	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		if !wait {
			t.Fatal("expected wait=true")
		}
		if params == nil || params.Flags != discordMessageFlagEphemeral {
			t.Fatalf("expected ephemeral params, got %+v", params)
		}
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("ephemeral followups should skip config lookup")
		return nil, nil
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{Ephemeral: true})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
}

func TestCreateFollowupMessageReturnsErrorWithoutHandler(t *testing.T) {
	b := newTestBot()

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{Ephemeral: true})
	if err == nil || !strings.Contains(err.Error(), "followup message handler is unavailable") {
		t.Fatalf("expected followup handler unavailable error, got message=%+v err=%v", message, err)
	}
}

func TestCreateFollowupMessageEnqueueFailureLaunchesTimerQueueRecovery(t *testing.T) {
	messageTime := time.Date(2026, time.March, 16, 9, 45, 12, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	launches := 0

	b := newTestBot()
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{
			GuildID:   guildID,
			ChannelID: channelID,
			Enabled:   true,
			Option:    CleanupModeTimer,
			Interval:  180,
		}, nil
	}

	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		return false, fmt.Errorf("database unavailable")
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launches++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected queue recovery launch to ignore discord sweep delay, got %v", firstSweepDelay)
		}
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
	if launches != 1 {
		t.Fatalf("expected failed followup enqueue to launch one timer queue recovery, got %d", launches)
	}
}

func TestCreateFollowupMessageConfigChangeBeforeGuardedInsertLaunchesTimerQueueRecovery(t *testing.T) {
	messageTime := time.Date(2026, time.March, 16, 9, 45, 12, 0, time.UTC)
	messageID := snowflakeID(messageTime)
	lookupCalls := 0
	inserts := 0
	launches := 0

	b := newTestBot()
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		lookupCalls++
		if lookupCalls == 1 {
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 180, ConfigGeneration: 11}, nil
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeTimer, Interval: 300, ConfigGeneration: 12}, nil
	}

	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(expiry *models.MessageExpiry, expectedInterval int, expectedConfigGeneration int64) (bool, error) {
		inserts++
		if expiry == nil || expiry.MessageID != messageID {
			t.Fatalf("unexpected guarded insert payload: %+v", expiry)
		}
		if expectedInterval != 180 || expectedConfigGeneration != 11 {
			t.Fatalf("unexpected guarded insert snapshot interval=%d generation=%d", expectedInterval, expectedConfigGeneration)
		}
		return false, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launches++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
	if inserts != 1 {
		t.Fatalf("expected one guarded followup insert attempt before config drift recovery, got %d", inserts)
	}
	if launches != 1 {
		t.Fatalf("expected one timer queue recovery launch after followup config drift, got %d", launches)
	}
	if lookupCalls != 2 {
		t.Fatalf("expected one snapshot lookup and one drift revalidation, got %d", lookupCalls)
	}
}

func TestCreateFollowupMessageConfigLookupFailureLaunchesTimerQueueRecovery(t *testing.T) {
	messageID := snowflakeID(time.Date(2026, time.March, 16, 10, 5, 0, 0, time.UTC))
	launches := 0

	b := newTestBot()
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		return nil, fmt.Errorf("temporary db error")
	}
	b.ensureMessageExpiryIfTimerConfigMatchesFn = func(*models.MessageExpiry, int, int64) (bool, error) {
		t.Fatal("config lookup failure should trigger queue recovery before guarded followup enqueue")
		return false, nil
	}
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, firstSweepDelay time.Duration) {
		launches++
		if guildID != "guild-1" || channelID != "channel-1" {
			t.Fatalf("unexpected recovery launch target: %s/%s", guildID, channelID)
		}
		if firstSweepDelay != 0 {
			t.Fatalf("expected immediate timer queue recovery launch, got %v", firstSweepDelay)
		}
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
	if launches != 1 {
		t.Fatalf("expected config lookup failure to launch one timer queue recovery, got %d", launches)
	}
}

func TestCreateFollowupMessageSkipsRecoveryWhenGuildIDRemainsEmpty(t *testing.T) {
	messageID := snowflakeID(time.Date(2026, time.March, 16, 10, 5, 0, 0, time.UTC))

	b := newTestBot()
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != "channel-1" {
			t.Fatalf("unexpected channel lookup: %s", channelID)
		}
		return &discordChannel{ID: channelID}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("followup enqueue should skip config lookup when guild ID remains empty after channel lookup")
		return nil, nil
	}
	b.launchTimerStartupRestoreFn = func(string, string, time.Duration) {
		t.Fatal("followup enqueue should not launch timer recovery when guild ID remains empty")
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
}

func TestCreateFollowupMessageSkipsEphemeral(t *testing.T) {
	b := newTestBot()
	b.createFollowupMessageHandleFn = func(_ commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		params := spec.discordWebhookParams()
		_ = params
		if params == nil || params.Flags != discordMessageFlagEphemeral {
			t.Fatalf("expected ephemeral followup params, got %+v", params)
		}
		return &discordMessage{ID: snowflakeID(time.Date(2026, time.March, 16, 10, 0, 0, 0, time.UTC))}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("ephemeral followups should skip config lookup")
		return nil, nil
	}

	message, err := b.createFollowupMessageHandle(newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{
		GuildID:   "guild-1",
		ChannelID: "channel-1",
	}}, ""), true, commandMessageSpec{Ephemeral: true})
	if err != nil {
		t.Fatalf("createFollowupMessage returned error: %v", err)
	}
	if message == nil {
		t.Fatal("expected ephemeral followup message to be returned")
	}
}

func TestUpdateLastActivitySkipsRestartWhenConditionalUpdateFails(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(guildID, channelID string, lastActivity *time.Time) (*models.InactiveRearmDecision, error) {
		if guildID != "guild-1" || channelID != "channel-1" || lastActivity == nil {
			t.Fatalf("unexpected conditional update call: %s/%s %v", guildID, channelID, lastActivity)
		}
		return nil, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("config lookup should not happen when conditional update fails")
		return nil, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("channel lookup should not happen when conditional update fails")
		return nil, nil
	}

	now := time.Date(2026, time.March, 12, 0, 0, 0, 0, time.UTC)
	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected timer task to remain untouched, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks["guild-1:channel-1"]; task != existingTask {
		t.Fatalf("expected existing timer task to remain registered, got %p", task)
	}
}

func TestUpdateLastActivitySchedulesRecoveryWhenCurrentRuntimeIsTimer(t *testing.T) {
	cancelled := 0
	releaseWait := make(chan struct{})
	waitStarted := make(chan struct{}, 1)
	rearmGeneration := int64(7)
	now := time.Date(2026, time.March, 12, 0, 0, 0, 0, time.UTC)
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: rearmGeneration}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now, ConfigGeneration: rearmGeneration}, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		<-releaseWait
		return false
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("channel lookup should not happen when a timer task is already running")
		return nil, nil
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected timer task not to be cancelled, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks["guild-1:channel-1"]; task != existingTask {
		t.Fatalf("expected existing timer task to remain registered, got %p", task)
	}
	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected inactive recovery to be scheduled")
	}

	b.inactiveStartupRestoresMux.Lock()
	restoreState := b.inactiveStartupRestores["guild-1:channel-1"]
	b.inactiveStartupRestoresMux.Unlock()
	if restoreState == nil {
		t.Fatal("expected inactive recovery state to be registered")
	}
	if restoreState.active.interval != 300 {
		t.Fatalf("expected recovery interval 300, got %d", restoreState.active.interval)
	}
	if !timestampsEqual(restoreState.active.lastActivity, &now) {
		t.Fatalf("expected recovery snapshot %v, got %v", now, restoreState.active.lastActivity)
	}
	if restoreState.active.generation != rearmGeneration {
		t.Fatalf("expected recovery generation %d, got %d", rearmGeneration, restoreState.active.generation)
	}

	close(releaseWait)
}

func TestUpdateLastActivitySchedulesRecoveryWhenLiveConfigRevalidationFails(t *testing.T) {
	cancelled := 0
	releaseWait := make(chan struct{})
	waitStarted := make(chan struct{}, 1)
	previousGeneration := int64(4)
	rearmGeneration := int64(9)
	previousLastActivity := normalizeTimestamp(time.Now().UTC().Add(-10 * time.Minute))
	now := normalizeTimestamp(time.Now().UTC().Add(5 * time.Minute))
	existingTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&previousLastActivity),
		generation: previousGeneration,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: rearmGeneration}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		return nil, fmt.Errorf("temporary db error")
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		<-releaseWait
		return false
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected existing inactive task not to be cancelled, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks["guild-1:channel-1"]; task != existingTask {
		t.Fatalf("expected existing inactive task to remain registered, got %p", task)
	}
	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected inactive recovery to be scheduled after revalidation failure")
	}

	b.inactiveStartupRestoresMux.Lock()
	restoreState := b.inactiveStartupRestores["guild-1:channel-1"]
	b.inactiveStartupRestoresMux.Unlock()
	if restoreState == nil {
		t.Fatal("expected inactive recovery state to be registered")
	}
	if restoreState.active.interval != 300 {
		t.Fatalf("expected recovery interval 300, got %d", restoreState.active.interval)
	}
	if !timestampsEqual(restoreState.active.lastActivity, &now) {
		t.Fatalf("expected recovery snapshot %v, got %v", now, restoreState.active.lastActivity)
	}
	if restoreState.active.generation != rearmGeneration {
		t.Fatalf("expected recovery generation %d, got %d", rearmGeneration, restoreState.active.generation)
	}

	close(releaseWait)
}

func TestUpdateLastActivitySchedulesRecoveryWhenRuntimeOwnershipChangesBeforeRestart(t *testing.T) {
	const rearmGeneration int64 = 11
	now := normalizeTimestamp(time.Date(2026, time.March, 12, 1, 0, 0, 0, time.UTC))
	taskKey := "guild-1:channel-1"
	observedCancelled := 0
	timerCancelled := 0
	releaseWait := make(chan struct{})
	waitStarted := make(chan struct{}, 1)
	var configLookups int32

	observedTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&now),
		generation: rearmGeneration - 1,
		cancel: func() {
			observedCancelled++
		},
	}
	timerTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  600,
		Mode:      CleanupModeTimer,
		cancel: func() {
			timerCancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks[taskKey] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: rearmGeneration}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		if atomic.AddInt32(&configLookups, 1) == 2 {
			b.cleanupTasksMux.Lock()
			b.cleanupTasks[taskKey] = timerTask
			b.cleanupTasksMux.Unlock()
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now, ConfigGeneration: rearmGeneration}, nil
	}
	b.cleanupWaitFn = func(context.Context, time.Duration) bool {
		select {
		case waitStarted <- struct{}{}:
		default:
		}
		<-releaseWait
		return false
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if observedCancelled != 0 {
		t.Fatalf("expected observed inactive task not to be cancelled, got %d cancellations", observedCancelled)
	}
	if timerCancelled != 0 {
		t.Fatalf("expected timer task not to be cancelled, got %d cancellations", timerCancelled)
	}
	if task := b.cleanupTasks[taskKey]; task != timerTask {
		t.Fatalf("expected timer task to remain registered after restart miss, got %p", task)
	}
	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("expected inactive recovery to be scheduled after runtime ownership changed before restart")
	}

	b.inactiveStartupRestoresMux.Lock()
	restoreState := b.inactiveStartupRestores[taskKey]
	b.inactiveStartupRestoresMux.Unlock()
	if restoreState == nil {
		t.Fatal("expected inactive recovery state to be registered after restart miss")
	}
	if restoreState.active.generation != rearmGeneration {
		t.Fatalf("expected recovery generation %d, got %d", rearmGeneration, restoreState.active.generation)
	}
	if !timestampsEqual(restoreState.active.lastActivity, &now) {
		t.Fatalf("expected recovery snapshot %v, got %v", now, restoreState.active.lastActivity)
	}

	close(releaseWait)
}

func TestUpdateLastActivitySkipsRecoveryWhenEqualInactiveRuntimeWinsBeforeRestart(t *testing.T) {
	const rearmGeneration int64 = 11
	now := normalizeTimestamp(time.Date(2026, time.March, 12, 1, 0, 0, 0, time.UTC))
	taskKey := "guild-1:channel-1"
	observedCancelled := 0
	launchCalls := 0
	var configLookups int32

	observedTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&now),
		generation: rearmGeneration - 1,
		cancel: func() {
			observedCancelled++
		},
	}
	replacementTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&now),
		generation: rearmGeneration,
		cancel:     func() {},
	}

	b := newTestBot()
	b.cleanupTasks[taskKey] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: rearmGeneration}, nil
	}
	b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {
		launchCalls++
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		if atomic.AddInt32(&configLookups, 1) == 2 {
			b.cleanupTasksMux.Lock()
			b.cleanupTasks[taskKey] = replacementTask
			b.cleanupTasksMux.Unlock()
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now, ConfigGeneration: rearmGeneration}, nil
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if observedCancelled != 0 {
		t.Fatalf("expected observed inactive task not to be cancelled, got %d cancellations", observedCancelled)
	}
	if launchCalls != 0 {
		t.Fatalf("expected no recovery launch when an equal inactive runtime already satisfies the snapshot, got %d launches", launchCalls)
	}
	if task := b.cleanupTasks[taskKey]; task != replacementTask {
		t.Fatalf("expected equal inactive replacement task to remain registered, got %p", task)
	}
}

func TestUpdateLastActivitySkipsRecoveryWhenSnapshotChangesBeforeRecoveryScheduling(t *testing.T) {
	const snapshotGeneration int64 = 11
	const advancedGeneration int64 = 12
	now := normalizeTimestamp(time.Date(2026, time.March, 12, 1, 0, 0, 0, time.UTC))
	taskKey := "guild-1:channel-1"
	launchCalls := 0
	var configLookups int32

	observedTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&now),
		generation: snapshotGeneration - 1,
		cancel:     func() {},
	}
	timerTask := &CleanupTask{ChannelID: "channel-1", Interval: 600, Mode: CleanupModeTimer}

	b := newTestBot()
	b.cleanupTasks[taskKey] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: snapshotGeneration}, nil
	}
	b.launchInactiveStartupRestoreFn = func(string, string, int, *time.Time) {
		launchCalls++
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if guildID != "guild-1" || channelID != "channel-1" {
			return nil, fmt.Errorf("unexpected config lookup: %s/%s", guildID, channelID)
		}
		switch atomic.AddInt32(&configLookups, 1) {
		case 2:
			b.cleanupTasksMux.Lock()
			b.cleanupTasks[taskKey] = timerTask
			b.cleanupTasksMux.Unlock()
			fallthrough
		case 1:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now, ConfigGeneration: snapshotGeneration}, nil
		default:
			return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now, ConfigGeneration: advancedGeneration}, nil
		}
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if launchCalls != 0 {
		t.Fatalf("expected no recovery launch after snapshot changed, got %d launches", launchCalls)
	}
	if task := b.cleanupTasks[taskKey]; task != timerTask {
		t.Fatalf("expected timer task to remain registered after snapshot changed, got %p", task)
	}
	if restoreState := b.inactiveStartupRestores[taskKey]; restoreState != nil {
		t.Fatal("expected no inactive recovery state to be registered after snapshot changed")
	}
}

func TestUpdateLastActivityUsesDecisionGenerationForRestartedInactiveTask(t *testing.T) {
	cancelled := 0
	rearmGeneration := int64(9)
	previousGeneration := int64(4)
	previousLastActivity := normalizeTimestamp(time.Now().UTC().Add(-10 * time.Minute))
	now := normalizeTimestamp(time.Now().UTC().Add(5 * time.Minute))
	existingTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&previousLastActivity),
		generation: previousGeneration,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: rearmGeneration}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now, ConfigGeneration: rearmGeneration}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 1 {
		t.Fatalf("expected existing inactive task to be cancelled once, got %d cancellations", cancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected restarted inactive task to remain registered")
	}
	if task == existingTask {
		t.Fatal("expected restarted inactive task to replace the previous runtime")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected restarted task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected restarted task to arm at %v, got %v", now, task.armedAt)
	}
	if got := inactiveCleanupTaskGeneration(task); got != rearmGeneration {
		t.Fatalf("expected restarted task generation %d, got %d", rearmGeneration, got)
	}

	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivitySkipsRestartWhenRearmDecisionInvalid(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 0}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("channel lookup should not happen for invalid rearm decision")
		return nil, nil
	}

	now := time.Date(2026, time.March, 12, 0, 0, 0, 0, time.UTC)
	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 0 {
		t.Fatalf("expected invalid rearm decision not to cancel runtime, got %d cancellations", cancelled)
	}
	if task := b.cleanupTasks["guild-1:channel-1"]; task != existingTask {
		t.Fatalf("expected existing inactive task to remain registered, got %p", task)
	}
}

func TestUpdateLastActivityRearmsDiscordPeriodicDecision(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: "periodic", Interval: 300}, nil
	}
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "discord-room"}, nil
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		t.Fatal("API lookup should not be needed when cache has the channel")
		return nil, nil
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 1 {
		t.Fatalf("expected discord periodic decision to restart inactive runtime once, got %d cancellations", cancelled)
	}

	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected restarted inactive task to remain registered")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected restarted task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected restarted task to arm at %v, got %v", normalizeTimestamp(now), task.armedAt)
	}

	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityRearmsInactiveTaskWhenChannelLookupFails(t *testing.T) {
	cancelled := 0
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("cache miss")
	}
	b.getChannelFn = func(string) (*discordChannel, error) {
		return nil, fmt.Errorf("api unavailable")
	}

	if err := b.updateLastActivity("guild-1", "channel-1", &now); err != nil {
		t.Fatalf("updateLastActivity returned error: %v", err)
	}
	if cancelled != 1 {
		t.Fatalf("expected existing inactive task to be cancelled once, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive task to be registered")
	}
	if task == existingTask {
		t.Fatal("expected existing inactive task to be replaced")
	}
	if task.ChannelID != "channel-1" {
		t.Fatalf("expected replacement task channel ID channel-1, got %s", task.ChannelID)
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected replacement task to arm to %v, got %v", normalizeTimestamp(now), task.armedAt)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityRearmsStaleTaskThatAppearsDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	staleArmedAt := now.Add(-15 * time.Minute)
	insertedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&staleArmedAt),
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = insertedTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if cancelled != 1 {
		t.Fatalf("expected stale inserted task to be cancelled once, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive task to be registered")
	}
	if task == insertedTask {
		t.Fatal("expected stale inserted task to be replaced")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected replacement task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected replacement task to arm to %v, got %v", normalizeTimestamp(now), task.armedAt)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityKeepsMatchingTaskThatAppearsDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Add(123456 * time.Microsecond).Truncate(time.Microsecond)
	insertedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&now),
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = insertedTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if cancelled != 0 {
		t.Fatalf("expected matching inserted task not to be cancelled, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task != insertedTask {
		t.Fatalf("expected matching inserted task to remain registered, got %p", task)
	}
}

func TestUpdateLastActivityKeepsNewerTaskThatAppearsDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	newerArmedAt := now.Add(15 * time.Minute)
	insertedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&newerArmedAt),
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = insertedTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if cancelled != 0 {
		t.Fatalf("expected newer inserted task not to be cancelled, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task != insertedTask {
		t.Fatalf("expected newer inserted task to remain registered, got %p", task)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityRearmsWhenObservedTaskDisappearsDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	cancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	existingTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&now),
		cancel: func() {
			cancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = existingTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	delete(b.cleanupTasks, "guild-1:channel-1")
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if cancelled != 0 {
		t.Fatalf("expected disappeared task not to be cancelled again, got %d cancellations", cancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive task to be registered")
	}
	if task == existingTask {
		t.Fatal("expected disappeared task to be replaced")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if !timestampsEqual(task.armedAt, &now) {
		t.Fatalf("expected replacement task to arm to %v, got %v", normalizeTimestamp(now), task.armedAt)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityKeepsNewerReplacementTaskDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	observedCancelled := 0
	replacementCancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	currentArmedAt := now.Add(15 * time.Minute)
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&now),
		cancel: func() {
			observedCancelled++
		},
	}
	replacementTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&currentArmedAt),
		cancel: func() {
			replacementCancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = replacementTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if observedCancelled != 0 {
		t.Fatalf("expected originally observed task not to be cancelled by older caller, got %d cancellations", observedCancelled)
	}
	if replacementCancelled != 0 {
		t.Fatalf("expected newer replacement task not to be cancelled, got %d cancellations", replacementCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task != replacementTask {
		t.Fatalf("expected newer replacement task to remain registered, got %p", task)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityKeepsNewerIntervalMismatchedInactiveTaskWhenConfigChangesDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	replacedCancelled := 0
	observedGeneration := int64(2)
	advancedGeneration := int64(3)
	t4 := time.Now().UTC().Add(10 * time.Minute).Truncate(time.Microsecond)
	t3 := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	t2 := t3.Add(-5 * time.Minute)
	t1 := t2.Add(-5 * time.Minute)
	observedTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   300,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&t1),
		generation: observedGeneration,
	}
	intervalMismatchedTask := &CleanupTask{
		ChannelID:  "channel-1",
		Interval:   600,
		Mode:       CleanupModeInactive,
		armedAt:    normalizeTimePtr(&t4),
		generation: advancedGeneration,
		cancel: func() {
			replacedCancelled++
		},
	}
	liveConfig := &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &t3, ConfigGeneration: observedGeneration}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: 300, ConfigGeneration: observedGeneration}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return liveConfig, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &t3)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = intervalMismatchedTask
	b.cleanupTasksMux.Unlock()
	liveConfig = &models.Channel{GuildID: "guild-1", ChannelID: "channel-1", Enabled: true, Option: CleanupModeInactive, Interval: 600, LastActivity: &t4, ConfigGeneration: advancedGeneration}
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if replacedCancelled != 0 {
		t.Fatalf("expected newer interval-mismatched task not to be cancelled, got %d cancellations", replacedCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected newer inactive task to remain registered")
	}
	if task != intervalMismatchedTask {
		t.Fatalf("expected newer interval-mismatched task to remain registered, got %p", task)
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected newer task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 600 {
		t.Fatalf("expected newer task interval 600, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &t4) {
		t.Fatalf("expected newer task to remain armed at %v, got %v", t4, task.armedAt)
	}
	if got := inactiveCleanupTaskGeneration(task); got != advancedGeneration {
		t.Fatalf("expected newer task generation %d to remain registered, got %d", advancedGeneration, got)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityReplacesOlderInactiveTaskWhenIntervalMatchesDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	staleCancelled := 0
	t1 := normalizeTimestamp(time.Now().UTC().Add(-10 * time.Minute))
	t2 := t1.Add(5 * time.Minute)
	t3 := t2.Add(5 * time.Minute)
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&t1),
	}
	staleTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&t2),
		cancel: func() {
			staleCancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &t3}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &t3)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = staleTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if staleCancelled != 1 {
		t.Fatalf("expected stale same-interval task to be cancelled once, got %d cancellations", staleCancelled)
	}
	b.cleanupTasksMux.RLock()
	task := b.cleanupTasks["guild-1:channel-1"]
	b.cleanupTasksMux.RUnlock()
	if task == nil {
		t.Fatal("expected replacement inactive task to be registered")
	}
	if task == staleTask {
		t.Fatal("expected stale same-interval task to be replaced")
	}
	if task.Mode != CleanupModeInactive {
		t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
	}
	if task.Interval != 300 {
		t.Fatalf("expected replacement task interval 300, got %d", task.Interval)
	}
	if !timestampsEqual(task.armedAt, &t3) {
		t.Fatalf("expected replacement task to arm at %v, got %v", t3, task.armedAt)
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestUpdateLastActivityRearmsStaleReplacementTaskDuringLookup(t *testing.T) {
	lookupStarted := make(chan struct{})
	allowLookup := make(chan struct{})
	replacementCancelled := 0
	now := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	observedArmedAt := now.Add(-30 * time.Minute)
	replacementArmedAt := now.Add(-15 * time.Minute)
	observedTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&observedArmedAt),
	}
	replacementTask := &CleanupTask{
		ChannelID: "channel-1",
		Interval:  300,
		Mode:      CleanupModeInactive,
		armedAt:   normalizeTimePtr(&replacementArmedAt),
		cancel: func() {
			replacementCancelled++
		},
	}

	b := newTestBot()
	b.cleanupTasks["guild-1:channel-1"] = observedTask
	b.updateInactiveLastActivityIfCurrentFn = func(string, string, *time.Time) (*models.InactiveRearmDecision, error) {
		return inactiveRearmDecision(300), nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &now}, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		select {
		case <-lookupStarted:
		default:
			close(lookupStarted)
		}
		<-allowLookup
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-room"}, nil
	}
	b.getChannelFn = func(channelID string) (*discordChannel, error) {
		t.Fatalf("unexpected API lookup for %s", channelID)
		return nil, nil
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- b.updateLastActivity("guild-1", "channel-1", &now)
	}()

	select {
	case <-lookupStarted:
	case <-time.After(time.Second):
		t.Fatal("expected channel lookup to start")
	}

	b.cleanupTasksMux.Lock()
	b.cleanupTasks["guild-1:channel-1"] = replacementTask
	b.cleanupTasksMux.Unlock()
	close(allowLookup)

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("updateLastActivity returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("expected updateLastActivity to return")
	}

	if replacementCancelled != 1 {
		t.Fatalf("expected stale replacement task to be cancelled once, got %d cancellations", replacementCancelled)
	}
	deadline := time.After(time.Second)
	for {
		b.cleanupTasksMux.RLock()
		task := b.cleanupTasks["guild-1:channel-1"]
		b.cleanupTasksMux.RUnlock()
		if task != nil && task != replacementTask {
			if task.Mode != CleanupModeInactive {
				t.Fatalf("expected replacement task mode %q, got %q", CleanupModeInactive, task.Mode)
			}
			if !timestampsEqual(task.armedAt, &now) {
				t.Fatalf("expected replacement task to arm to %v, got %v", normalizeTimestamp(now), task.armedAt)
			}
			break
		}
		select {
		case <-deadline:
			if task == nil {
				t.Fatal("expected replacement inactive task to be registered")
			}
			t.Fatal("expected stale replacement task to be replaced")
		case <-time.After(10 * time.Millisecond):
		}
	}
	b.cancelCleanupTaskRuntime("guild-1", "channel-1")
}

func TestLoadPersistentDataRestoresInactiveOwnerAndDispatchesTimerRecovery(t *testing.T) {
	inactiveLastActivity := normalizeTimestamp(time.Now())
	channels := []*models.Channel{
		{GuildID: "guild-1", ChannelID: "timer-1", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		{GuildID: "guild-1", ChannelID: "inactive-1", Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &inactiveLastActivity},
		{GuildID: "guild-1", ChannelID: "timer-2", Enabled: true, Option: CleanupModeTimer, Interval: 600},
		{GuildID: "guild-1", ChannelID: "timer-3", Enabled: true, Option: CleanupModeTimer, Interval: 600},
	}

	b := newTestBot()
	defer b.cancelCleanupTaskRuntime("guild-1", "inactive-1")
	b.getAllEnabledChannelsFn = func() ([]*models.Channel, error) {
		return channels, nil
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		if channelID != "inactive-1" {
			t.Fatalf("unexpected startup lookup for %s", channelID)
		}
		return &discordChannel{ID: channelID, GuildID: "guild-1", Name: "inactive-1"}, nil
	}
	b.getChannelConfigFn = func(guildID, channelID string) (*models.Channel, error) {
		if channelID != "inactive-1" {
			t.Fatalf("unexpected inline config lookup for %s/%s", guildID, channelID)
		}
		return &models.Channel{GuildID: guildID, ChannelID: channelID, Enabled: true, Option: CleanupModeInactive, Interval: 300, LastActivity: &inactiveLastActivity}, nil
	}
	var recoveredChannels []string
	b.launchTimerStartupRestoreFn = func(guildID, channelID string, delay time.Duration) {
		if guildID != "guild-1" || delay != 0 {
			t.Fatalf("unexpected timer recovery for %s/%s after %v", guildID, channelID, delay)
		}
		recoveredChannels = append(recoveredChannels, channelID)
	}

	if err := b.loadPersistentData(); err != nil {
		t.Fatalf("loadPersistentData returned error: %v", err)
	}

	if want := []string{"timer-1", "timer-2", "timer-3"}; !slices.Equal(recoveredChannels, want) {
		t.Fatalf("timer recovery dispatched for %v, want %v", recoveredChannels, want)
	}
	b.cleanupTasksMux.RLock()
	activeOwner, ownerCount := b.cleanupTasks["guild-1:inactive-1"], len(b.cleanupTasks)
	b.cleanupTasksMux.RUnlock()
	if ownerCount != 1 || activeOwner == nil || activeOwner.Mode != CleanupModeInactive {
		t.Fatalf("expected only an inactive cleanup owner, got %d owners and inactive slot %+v", ownerCount, activeOwner)
	}
}

func TestIsTerminalChannelLookupErrorFallsBackToHTTPStatus(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "not found without Discord code",
			err:  &discordRESTError{Response: &http.Response{StatusCode: http.StatusNotFound}},
			want: true,
		},
		{
			name: "forbidden without Discord code",
			err:  &discordRESTError{Response: &http.Response{StatusCode: http.StatusForbidden}},
			want: false,
		},
		{
			name: "server error remains retryable",
			err:  &discordRESTError{Response: &http.Response{StatusCode: http.StatusInternalServerError}},
			want: false,
		},
		{
			name: "non-rest error remains retryable",
			err:  fmt.Errorf("temporary api failure"),
			want: false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := isTerminalChannelLookupError(test.err); got != test.want {
				t.Fatalf("expected %v, got %v", test.want, got)
			}
		})
	}
}

func inactiveRearmDecision(interval int) *models.InactiveRearmDecision {
	return &models.InactiveRearmDecision{Option: CleanupModeInactive, Interval: interval, ConfigGeneration: defaultTimerGeneration}
}

func setSessionGuildVoiceStates(t *testing.T, session *discordSession, guildID string, voiceStates ...*discordVoiceState) {
	t.Helper()

	guild, err := session.State.Guild(guildID)
	if err != nil {
		t.Fatalf("failed to load guild %s from session state: %v", guildID, err)
	}
	cloned := make([]*discordVoiceState, 0, len(voiceStates))
	for _, voiceState := range voiceStates {
		if voiceState == nil {
			continue
		}
		voiceStateCopy := *voiceState
		cloned = append(cloned, &voiceStateCopy)
	}
	updatedGuild := *guild
	updatedGuild.VoiceStates = cloned
	if err := session.State.GuildAdd(&updatedGuild); err != nil {
		t.Fatalf("failed to update guild %s voice states in session state: %v", guildID, err)
	}
}

func setSessionMemberRole(session *discordSession, guildID, userID, roleID string, present bool) error {
	member, err := session.State.Member(guildID, userID)
	if err != nil {
		member = &discordMember{GuildID: guildID, User: &discordUser{ID: userID}}
		if err := session.State.MemberAdd(member); err != nil {
			return err
		}
	}
	roleID = strings.TrimSpace(roleID)
	roles := make([]string, 0, len(member.Roles)+1)
	seen := false
	for _, memberRoleID := range member.Roles {
		trimmedRoleID := strings.TrimSpace(memberRoleID)
		if trimmedRoleID == roleID {
			seen = true
			if !present {
				continue
			}
		}
		roles = append(roles, memberRoleID)
	}
	if present && !seen {
		roles = append(roles, roleID)
	}
	member.Roles = roles
	return nil
}

func sessionGuildMembers(t *testing.T, session *discordSession, guildID string) []*discordMember {
	t.Helper()

	guild, err := session.State.Guild(guildID)
	if err != nil {
		t.Fatalf("failed to load guild %s from session state: %v", guildID, err)
	}
	return guild.Members
}

func newTestBot() *Bot {
	ctx, cancel := context.WithCancel(context.Background())
	journalReceipts := []*models.TTSRoleGrantReceipt{}
	var journalMux sync.Mutex
	return &Bot{
		cleanupTasks:                  make(map[string]*CleanupTask),
		cleanupTaskStops:              make(map[string]int),
		guildTTSAccessReconciles:      make(map[string]*guildTTSAccessReconcileState),
		messageCreateRecoveries:       make(map[string]*messageCreateRecoveryState),
		musicPanelRefreshes:           make(map[string]*musicPanelRefreshState),
		musicPanelEphemerals:          make(map[musicPanelEphemeralKey]*musicPanelEphemeralRecord),
		musicPlaybackFailureNotifiers: make(map[musicPlaybackFailureNotifierKey][]musicPlaybackFailureNotifier),
		timerQueueRecoveries:          make(map[string]*timerQueueRecoveryState),
		ttsChannelConfigCache:         newTTSChannelConfigCache(),
		ttsReadinessCache:             newTTSReadinessCache(),
		ttsUserVoiceCache:             newTTSUserVoiceCache(),
		timerQueueRecoveryLaunchQueue: make(chan timerQueueRecoveryLaunchRequest, timerQueueRecoveryMaxQueuedLaunches),
		timerQueueRecoveryDispatchSig: make(chan struct{}, 1),
		lifecycleCtx:                  ctx,
		lifecycleCancel:               cancel,
		fetchChannelMessagesPageFn: func(string, string) ([]*discordMessage, error) {
			return nil, nil
		},
		ensureMessageExpiryIfTimerConfigMatchesFn: func(*models.MessageExpiry, int, int64) (bool, error) {
			return false, nil
		},
		invalidateMessageExpiriesForChannelFn: func(string, string) (int64, error) {
			return 0, nil
		},
		requeueMessageExpiriesForChannelFn: func(string, string, time.Duration, int64) (int64, error) {
			return 0, nil
		},
		listTTSRoleGrantJournalReceiptsFn: func(guildID string) ([]*models.TTSRoleGrantReceipt, error) {
			journalMux.Lock()
			defer journalMux.Unlock()
			filtered := make([]*models.TTSRoleGrantReceipt, 0)
			for _, receipt := range journalReceipts {
				if receipt != nil && receipt.GuildID == guildID {
					copied := *receipt
					filtered = append(filtered, &copied)
				}
			}
			return filtered, nil
		},
		listAllTTSRoleGrantJournalGuildIDsFn: func() ([]string, error) {
			journalMux.Lock()
			defer journalMux.Unlock()
			seen := make(map[string]struct{})
			guildIDs := make([]string, 0)
			for _, receipt := range journalReceipts {
				if receipt == nil {
					continue
				}
				if _, exists := seen[receipt.GuildID]; exists {
					continue
				}
				seen[receipt.GuildID] = struct{}{}
				guildIDs = append(guildIDs, receipt.GuildID)
			}
			return guildIDs, nil
		},
		upsertTTSRoleGrantJournalReceiptFn: func(receipt *models.TTSRoleGrantReceipt) error {
			journalMux.Lock()
			defer journalMux.Unlock()
			copied := *receipt
			for idx, existing := range journalReceipts {
				if existing != nil && existing.GuildID == copied.GuildID && existing.UserID == copied.UserID && existing.RoleID == copied.RoleID {
					journalReceipts[idx] = &copied
					return nil
				}
			}
			journalReceipts = append(journalReceipts, &copied)
			return nil
		},
		deleteTTSRoleGrantJournalReceiptFn: func(guildID, userID, roleID string) error {
			journalMux.Lock()
			defer journalMux.Unlock()
			filtered := make([]*models.TTSRoleGrantReceipt, 0, len(journalReceipts))
			for _, receipt := range journalReceipts {
				if receipt != nil && receipt.GuildID == guildID && receipt.UserID == userID && receipt.RoleID == roleID {
					continue
				}
				filtered = append(filtered, receipt)
			}
			journalReceipts = filtered
			return nil
		},
		authorizeClaimedMessageExpiriesForDeleteFn: func(ctx context.Context, claimed []*models.MessageExpiry) ([]*models.MessageExpiry, error) {
			return claimed, nil
		},
	}
}

func TestNewMessageCreateHandleCapturesCore(t *testing.T) {
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "bot-user"}
	message := &discordMessageCreate{Message: &discordMessage{
		ID:        "message-1",
		GuildID:   "guild-1",
		ChannelID: "channel-1",
		Author:    &discordUser{ID: "user-1", Bot: true},
	}}

	handle := newMessageCreateHandleWithIdentity(message, session.State.User.ID)
	if handle.source != message {
		t.Fatal("expected message handle to preserve source message")
	}
	if handle.guildID != "guild-1" || handle.channelID != "channel-1" || handle.messageID != "message-1" {
		t.Fatalf("unexpected core ids in handle: %+v", handle)
	}
	if handle.authorID != "user-1" || !handle.authorIsBot {
		t.Fatalf("unexpected author fields in handle: %+v", handle)
	}
	if handle.selfUserID != "bot-user" {
		t.Fatalf("expected self user id to be captured from session state, got %q", handle.selfUserID)
	}
}

func TestNewLiveVoiceStateHandleCapturesTransition(t *testing.T) {
	voiceState := &discordVoiceStateUpdate{
		VoiceState: &discordVoiceState{
			GuildID:   "guild-1",
			UserID:    "user-1",
			ChannelID: "channel-2",
			Member:    &discordMember{User: &discordUser{ID: "user-1"}},
		},
		BeforeUpdate: &discordVoiceState{
			GuildID:   "guild-1",
			UserID:    "user-1",
			ChannelID: "channel-1",
		},
	}

	handle := newLiveVoiceStateHandle(voiceState)
	if handle.source != voiceState {
		t.Fatal("expected handle to preserve source voice state")
	}
	if handle.guildID != "guild-1" || handle.userID != "user-1" {
		t.Fatalf("unexpected guild/user ids: %+v", handle)
	}
	if handle.previousChannelID != "channel-1" || handle.currentChannelID != "channel-2" {
		t.Fatalf("unexpected channel transition: %+v", handle)
	}
	if !handle.membershipChanged {
		t.Fatal("expected membershipChanged=true for channel move")
	}
	if handle.member == nil || handle.member.User == nil || handle.member.User.ID != "user-1" {
		t.Fatalf("expected member snapshot to be preserved, got %+v", handle.member)
	}
}

func bindTestDiscordSession(b *Bot, session *discordSession) {
	if b == nil {
		return
	}
	if session == nil {
		b.runtime = nil
		b.stateCache = nil
		return
	}
	b.runtime = newDiscordRuntime(session)
	b.stateCache = newDiscordStateCache(session)
}

func newTestSessionWithUser(userID, username string, bot bool) *discordSession {
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: userID, Username: username, Bot: bot}
	return session
}

func TestRespondToInteractionHandleUsesHandleHook(t *testing.T) {
	b := newTestBot()
	handle := newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{ID: "interaction-1"}}, "")

	b.interactionRespondHandleFn = func(got commandInteractionHandle, spec commandMessageSpec, responseType commandInteractionResponseType) error {
		if got.inner == nil || got.inner.ID != "interaction-1" {
			t.Fatalf("expected handle inner interaction to be preserved, got %+v", got)
		}
		if responseType != commandInteractionResponseDeferredMessage {
			t.Fatalf("unexpected interaction response type: %v", responseType)
		}
		if !spec.Ephemeral {
			t.Fatalf("expected deferred interaction response to preserve ephemeral spec, got %+v", spec)
		}
		return nil
	}

	if err := b.respondToInteractionHandle(handle, commandMessageSpec{Ephemeral: true}, commandInteractionResponseDeferredMessage); err != nil {
		t.Fatalf("respondToInteractionHandle returned error: %v", err)
	}
}

func TestCreateFollowupMessageHandleUsesHandleHook(t *testing.T) {
	b := newTestBot()
	handle := newCommandInteractionHandleWithIdentity(&discordInteractionCreate{Interaction: &discordInteraction{GuildID: "guild-1", ChannelID: "channel-1"}}, "")
	messageID := snowflakeID(time.Date(2026, time.March, 16, 11, 0, 0, 0, time.UTC))

	b.createFollowupMessageHandleFn = func(got commandInteractionHandle, wait bool, spec commandMessageSpec) (*discordMessage, error) {
		if got.inner == nil || got.channelID != "channel-1" {
			t.Fatalf("expected followup handle to preserve interaction metadata, got %+v", got)
		}
		if !wait {
			t.Fatal("expected wait=true")
		}
		if !spec.Ephemeral {
			t.Fatalf("expected ephemeral followup spec, got %+v", spec)
		}
		return &discordMessage{ID: messageID}, nil
	}
	b.getChannelConfigFn = func(string, string) (*models.Channel, error) {
		t.Fatal("ephemeral followups should skip config lookup")
		return nil, nil
	}

	message, err := b.createFollowupMessageHandle(handle, true, commandMessageSpec{Ephemeral: true})
	if err != nil {
		t.Fatalf("createFollowupMessageHandle returned error: %v", err)
	}
	if message == nil || message.ID != messageID {
		t.Fatalf("expected created followup message %s, got %+v", messageID, message)
	}
}
