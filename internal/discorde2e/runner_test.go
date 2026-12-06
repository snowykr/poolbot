package discorde2e

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"poolbot/internal/database"
	"poolbot/internal/models"
	"poolbot/internal/tts"
)

type fakeProbeTTSStateStore struct {
	channelConfig              *models.TTSChannel
	userVoice                  *models.TTSUserVoice
	channelDeletes             int
	voiceDeletes               int
	failGetChannelAfterWrite   bool
	failGetUserVoiceAfterWrite bool
	hasCommittedProbeWrite     bool
}

func probeStringPtr(value string) *string {
	return &value
}

func (s *fakeProbeTTSStateStore) GetTTSChannelConfig(guildID string) (*models.TTSChannel, error) {
	if s.hasCommittedProbeWrite && s.failGetChannelAfterWrite {
		return nil, fmt.Errorf("post-write channel read failed")
	}
	if s.channelConfig == nil || s.channelConfig.GuildID != guildID {
		return nil, nil
	}
	config := *s.channelConfig
	return &config, nil
}

func (s *fakeProbeTTSStateStore) ReplaceTTSChannelConfig(config *models.TTSChannelConfig) (*models.TTSChannelConfig, error) {
	stored := *config
	s.channelConfig = &models.TTSChannel{
		GuildID:           stored.GuildID,
		ChannelID:         stored.ChannelID,
		ExternalBotUserID: stored.ExternalBotUserID,
		ChatRoleID:        stored.ChatRoleID,
		ConfigGeneration:  stored.ConfigGeneration,
		Enabled:           stored.Enabled,
	}
	return &stored, nil
}

func (s *fakeProbeTTSStateStore) RestoreProbeTTSStateIfUnchanged(previousChannelConfig, probeChannelConfig *models.TTSChannel, previousUserVoice, probeUserVoice *models.TTSUserVoice, guildID, listenerUserID string) (bool, error) {
	restored := true
	if fakeProbeTTSChannelsEqual(s.channelConfig, probeChannelConfig) {
		if previousChannelConfig == nil {
			s.channelConfig = nil
			s.channelDeletes++
		} else {
			stored := *previousChannelConfig
			s.channelConfig = &stored
		}
	} else if probeChannelConfig != nil {
		restored = false
	}

	if fakeProbeTTSUserVoicesEqual(s.userVoice, probeUserVoice) {
		if previousUserVoice == nil {
			s.userVoice = nil
			s.voiceDeletes++
		} else {
			stored := *previousUserVoice
			s.userVoice = &stored
		}
	} else if probeUserVoice != nil {
		restored = false
	}

	return restored, nil
}

func (s *fakeProbeTTSStateStore) RestoreTTSChannelConfig(config *models.TTSChannel) error {
	if config == nil {
		s.channelConfig = nil
		return nil
	}
	stored := *config
	s.channelConfig = &stored
	return nil
}

func (s *fakeProbeTTSStateStore) DeleteTTSChannelConfig(guildID string) error {
	if s.channelConfig != nil && s.channelConfig.GuildID == guildID {
		s.channelConfig = nil
	}
	s.channelDeletes++
	return nil
}

func (s *fakeProbeTTSStateStore) GetTTSUserVoice(guildID, userID string) (*models.TTSUserVoice, error) {
	if s.hasCommittedProbeWrite && s.failGetUserVoiceAfterWrite {
		return nil, fmt.Errorf("post-write user voice read failed")
	}
	if s.userVoice == nil || s.userVoice.GuildID != guildID || s.userVoice.UserID != userID {
		return nil, nil
	}
	voice := *s.userVoice
	return &voice, nil
}

func (s *fakeProbeTTSStateStore) UpsertTTSUserVoice(guildID, userID, voiceKey string) error {
	s.userVoice = &models.TTSUserVoice{GuildID: guildID, UserID: userID, VoiceKey: tts.NormalizeVoiceKey(voiceKey)}
	return nil
}

func (s *fakeProbeTTSStateStore) ProvisionProbeTTSStateIfUnchanged(previousChannelConfig *models.TTSChannel, previousUserVoice *models.TTSUserVoice, probeChannelConfig *models.TTSChannelConfig, guildID, listenerUserID, voiceKey string) (*models.TTSChannel, *models.TTSUserVoice, error) {
	if !fakeProbeTTSChannelsEqual(s.channelConfig, previousChannelConfig) || !fakeProbeTTSUserVoicesEqual(s.userVoice, previousUserVoice) {
		return nil, nil, database.ErrProbeTTSStateChanged
	}

	priorChannel := cloneProbeTTSChannel(s.channelConfig)
	priorVoice := cloneProbeTTSUserVoice(s.userVoice)
	_, _ = s.ReplaceTTSChannelConfig(probeChannelConfig)
	if err := s.UpsertTTSUserVoice(guildID, listenerUserID, voiceKey); err != nil {
		s.channelConfig = priorChannel
		s.userVoice = priorVoice
		return nil, nil, err
	}
	s.hasCommittedProbeWrite = true

	return cloneProbeTTSChannel(s.channelConfig), cloneProbeTTSUserVoice(s.userVoice), nil
}

func (s *fakeProbeTTSStateStore) RestoreTTSUserVoice(voice *models.TTSUserVoice) error {
	if voice == nil {
		s.userVoice = nil
		return nil
	}
	stored := *voice
	s.userVoice = &stored
	return nil
}

func (s *fakeProbeTTSStateStore) DeleteTTSUserVoice(guildID, userID string) error {
	if s.userVoice != nil && s.userVoice.GuildID == guildID && s.userVoice.UserID == userID {
		s.userVoice = nil
	}
	s.voiceDeletes++
	return nil
}

func captureFakeProbeOwnedTTSState(t *testing.T, store *fakeProbeTTSStateStore, state *probeTTSStateSnapshot) {
	t.Helper()

	channelConfig, err := store.GetTTSChannelConfig(state.guildID)
	if err != nil {
		t.Fatalf("GetTTSChannelConfig returned error: %v", err)
	}
	userVoice, err := store.GetTTSUserVoice(state.guildID, state.listenerUserID)
	if err != nil {
		t.Fatalf("GetTTSUserVoice returned error: %v", err)
	}
	state.probeChannelConfig = cloneProbeTTSChannel(channelConfig)
	state.probeUserVoice = cloneProbeTTSUserVoice(userVoice)
}

func fakeProbeTTSChannelsEqual(a, b *models.TTSChannel) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return a.GuildID == b.GuildID &&
		fakeProbeStringPtrsEqual(a.ChannelID, b.ChannelID) &&
		fakeProbeStringPtrsEqual(a.ExternalBotUserID, b.ExternalBotUserID) &&
		fakeProbeStringPtrsEqual(a.ChatRoleID, b.ChatRoleID) &&
		a.ConfigGeneration == b.ConfigGeneration &&
		a.Enabled == b.Enabled
}

func fakeProbeTTSUserVoicesEqual(a, b *models.TTSUserVoice) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return a.GuildID == b.GuildID &&
		a.UserID == b.UserID &&
		a.VoiceKey == b.VoiceKey
}

func fakeProbeStringPtrsEqual(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}

	return *a == *b
}

func TestLoadConfigDefaultsProbeBackendToDisgo(t *testing.T) {
	t.Setenv("DISCORD_TOKEN", "sender")
	t.Setenv("TTS_TEST_BOT_TOKEN", "listener")
	t.Setenv("TTS_E2E_VOICE_CHANNEL_ID", "voice-1")
	t.Setenv("TTS_E2E_TEXT_CHANNEL_ID", "text-1")
	t.Setenv("TTS_E2E_PROBE_BACKEND", "")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig returned error: %v", err)
	}
	if cfg.ProbeBackend != probeBackendDisgo {
		t.Fatalf("expected default probe backend %q, got %q", probeBackendDisgo, cfg.ProbeBackend)
	}
}

func TestLoadConfigDefaultsBurstCountToOne(t *testing.T) {
	t.Setenv("DISCORD_TOKEN", "sender")
	t.Setenv("TTS_TEST_BOT_TOKEN", "listener")
	t.Setenv("TTS_E2E_VOICE_CHANNEL_ID", "voice-1")
	t.Setenv("TTS_E2E_TEXT_CHANNEL_ID", "text-1")
	t.Setenv("TTS_E2E_BURST_COUNT", "")

	cfg, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig returned error: %v", err)
	}
	if cfg.BurstCount != 1 {
		t.Fatalf("expected default burst count 1, got %d", cfg.BurstCount)
	}
}

func TestLoadConfigRejectsInvalidProbeBackend(t *testing.T) {
	t.Setenv("DISCORD_TOKEN", "sender")
	t.Setenv("TTS_TEST_BOT_TOKEN", "listener")
	t.Setenv("TTS_E2E_VOICE_CHANNEL_ID", "voice-1")
	t.Setenv("TTS_E2E_TEXT_CHANNEL_ID", "text-1")
	t.Setenv("TTS_E2E_PROBE_BACKEND", "invalid")

	if _, err := LoadConfig(); err == nil {
		t.Fatal("expected invalid probe backend to be rejected")
	}
}

func TestNewProbeSessionForBackendCreatesDisgoSession(t *testing.T) {
	session, err := newProbeSessionForBackend(probeBackendDisgo, "MTIz.x.y")
	if err != nil {
		t.Fatalf("expected disgo probe backend to create session, got error: %v", err)
	}
	if session == nil {
		t.Fatal("expected disgo probe backend to return a session")
	}
	if _, ok := session.(*disgoProbeSession); !ok {
		t.Fatalf("expected disgo probe backend session type %T", session)
	}
}

func TestLoadPoolBotBaseConfigAppliesExplicitE2EConfigOverrides(t *testing.T) {
	t.Setenv("DISCORD_TOKEN", "")
	t.Setenv("DATABASE_PASSWORD", "test-password")
	t.Setenv("TTS_SYNTH_BASE_URL", "http://ambient-synth")
	t.Setenv("TTS_READY_TIMEOUT", "1s")
	t.Setenv("TTS_SYNTH_TIMEOUT", "2s")

	cfg, err := loadPoolBotBaseConfig(&Config{
		SenderToken:  " explicit-sender-token ",
		SynthBaseURL: " http://explicit-synth ",
		ReadyTimeout: 3 * time.Second,
		SynthTimeout: 4 * time.Second,
	}, " listener-user ")
	if err != nil {
		t.Fatalf("loadPoolBotBaseConfig returned error: %v", err)
	}

	if cfg.DiscordToken != "explicit-sender-token" {
		t.Fatalf("expected explicit sender token, got %q", cfg.DiscordToken)
	}
	if got := os.Getenv("DISCORD_TOKEN"); got != "" {
		t.Fatalf("expected DISCORD_TOKEN env to be restored to empty, got %q", got)
	}
	if cfg.TTSSynthBaseURL != "http://explicit-synth" {
		t.Fatalf("expected explicit synth base URL, got %q", cfg.TTSSynthBaseURL)
	}
	if cfg.TTSReadyTimeout != 3*time.Second {
		t.Fatalf("expected explicit ready timeout, got %v", cfg.TTSReadyTimeout)
	}
	if cfg.TTSSynthTimeout != 4*time.Second {
		t.Fatalf("expected explicit synth timeout, got %v", cfg.TTSSynthTimeout)
	}
	if cfg.TTSE2EAllowedBotAuthorID != "listener-user" {
		t.Fatalf("expected listener allowlist override, got %q", cfg.TTSE2EAllowedBotAuthorID)
	}
	if !cfg.DisableTTSAccessStartupReconcile {
		t.Fatal("expected startup reconcile to be disabled for E2E PoolBot runtime")
	}
}

func TestRestoreProbeTTSStateRestoresPriorChannelConfigAndUserVoice(t *testing.T) {
	store := &fakeProbeTTSStateStore{
		channelConfig: &models.TTSChannel{
			GuildID:           "guild-1",
			ChannelID:         probeStringPtr("channel-before"),
			ExternalBotUserID: probeStringPtr("bot-before"),
			ChatRoleID:        probeStringPtr("chat-role-before"),
			ConfigGeneration:  12,
			Enabled:           false,
		},
		userVoice: &models.TTSUserVoice{GuildID: "guild-1", UserID: "listener-1", VoiceKey: tts.VoiceKeyEdgeMale},
	}
	state, err := snapshotProbeTTSState(store, "guild-1", "listener-1")
	if err != nil {
		t.Fatalf("snapshotProbeTTSState returned error: %v", err)
	}
	_, _ = store.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         probeStringPtr("probe-channel"),
		ExternalBotUserID: probeStringPtr("probe-bot"),
		Enabled:           true,
	})
	if err := store.UpsertTTSUserVoice("guild-1", "listener-1", tts.VoiceKeyEdgeFemale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error: %v", err)
	}
	captureFakeProbeOwnedTTSState(t, store, state)

	if err := restoreProbeTTSState(store, state); err != nil {
		t.Fatalf("restoreProbeTTSState returned error: %v", err)
	}

	if store.channelConfig == nil {
		t.Fatal("expected channel config to be restored")
	}
	if *store.channelConfig.ChannelID != "channel-before" {
		t.Fatalf("expected restored channel ID, got %q", *store.channelConfig.ChannelID)
	}
	if *store.channelConfig.ExternalBotUserID != "bot-before" {
		t.Fatalf("expected restored selected bot ID, got %q", *store.channelConfig.ExternalBotUserID)
	}
	if store.channelConfig.ChatRoleID == nil || *store.channelConfig.ChatRoleID != "chat-role-before" {
		t.Fatalf("expected restored chat role ID, got %+v", store.channelConfig.ChatRoleID)
	}
	if store.channelConfig.Enabled {
		t.Fatal("expected restored enabled=false")
	}
	if store.userVoice == nil || store.userVoice.VoiceKey != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected restored listener voice %q, got %+v", tts.VoiceKeyEdgeMale, store.userVoice)
	}
}

func TestRestoreProbeTTSStateDeletesProbeCreatedRowsWhenPriorStateWasAbsent(t *testing.T) {
	store := &fakeProbeTTSStateStore{}
	state, err := snapshotProbeTTSState(store, "guild-1", "listener-1")
	if err != nil {
		t.Fatalf("snapshotProbeTTSState returned error: %v", err)
	}
	_, _ = store.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         probeStringPtr("probe-channel"),
		ExternalBotUserID: probeStringPtr("probe-bot"),
		Enabled:           true,
	})
	if err := store.UpsertTTSUserVoice("guild-1", "listener-1", tts.VoiceKeyEdgeFemale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error: %v", err)
	}
	captureFakeProbeOwnedTTSState(t, store, state)

	if err := restoreProbeTTSState(store, state); err != nil {
		t.Fatalf("restoreProbeTTSState returned error: %v", err)
	}

	if store.channelConfig != nil {
		t.Fatalf("expected probe-created channel config to be deleted, got %+v", store.channelConfig)
	}
	if store.userVoice != nil {
		t.Fatalf("expected probe-created listener voice to be deleted, got %+v", store.userVoice)
	}
	if store.channelDeletes != 1 {
		t.Fatalf("expected one channel delete, got %d", store.channelDeletes)
	}
	if store.voiceDeletes != 1 {
		t.Fatalf("expected one voice delete, got %d", store.voiceDeletes)
	}
}

func TestRestoreProbeTTSStatePreservesConcurrentChannelConfigChange(t *testing.T) {
	store := &fakeProbeTTSStateStore{
		channelConfig: &models.TTSChannel{
			GuildID:           "guild-1",
			ChannelID:         probeStringPtr("channel-before"),
			ExternalBotUserID: probeStringPtr("bot-before"),
			Enabled:           true,
		},
		userVoice: &models.TTSUserVoice{GuildID: "guild-1", UserID: "listener-1", VoiceKey: tts.VoiceKeyEdgeMale},
	}
	state, err := snapshotProbeTTSState(store, "guild-1", "listener-1")
	if err != nil {
		t.Fatalf("snapshotProbeTTSState returned error: %v", err)
	}
	_, _ = store.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         probeStringPtr("probe-channel"),
		ExternalBotUserID: probeStringPtr("probe-bot"),
		Enabled:           true,
	})
	if err := store.UpsertTTSUserVoice("guild-1", "listener-1", tts.VoiceKeyEdgeFemale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error: %v", err)
	}
	captureFakeProbeOwnedTTSState(t, store, state)
	_, _ = store.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         probeStringPtr("live-channel"),
		ExternalBotUserID: probeStringPtr("live-bot"),
		Enabled:           true,
	})

	if err := restoreProbeTTSState(store, state); !errors.Is(err, errProbeTTSStateNotRestored) {
		t.Fatalf("expected restoreProbeTTSState to report the skipped restore, got %v", err)
	}

	if store.channelConfig == nil || store.channelConfig.ChannelID == nil || *store.channelConfig.ChannelID != "live-channel" {
		t.Fatalf("expected concurrent channel config change to be preserved, got %+v", store.channelConfig)
	}
	if store.userVoice == nil || store.userVoice.VoiceKey != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected unchanged probe-owned voice to restore to pre-probe value, got %+v", store.userVoice)
	}
}

func TestRestoreProbeTTSStatePreservesConcurrentUserVoiceChange(t *testing.T) {
	store := &fakeProbeTTSStateStore{
		channelConfig: &models.TTSChannel{
			GuildID:           "guild-1",
			ChannelID:         probeStringPtr("channel-before"),
			ExternalBotUserID: probeStringPtr("bot-before"),
			Enabled:           true,
		},
		userVoice: &models.TTSUserVoice{GuildID: "guild-1", UserID: "listener-1", VoiceKey: tts.VoiceKeyEdgeMale},
	}
	state, err := snapshotProbeTTSState(store, "guild-1", "listener-1")
	if err != nil {
		t.Fatalf("snapshotProbeTTSState returned error: %v", err)
	}
	_, _ = store.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         probeStringPtr("probe-channel"),
		ExternalBotUserID: probeStringPtr("probe-bot"),
		Enabled:           true,
	})
	if err := store.UpsertTTSUserVoice("guild-1", "listener-1", tts.VoiceKeyEdgeFemale); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error: %v", err)
	}
	captureFakeProbeOwnedTTSState(t, store, state)
	if err := store.UpsertTTSUserVoice("guild-1", "listener-1", tts.VoiceKeyGTTSKo); err != nil {
		t.Fatalf("UpsertTTSUserVoice returned error for concurrent live change: %v", err)
	}

	if err := restoreProbeTTSState(store, state); !errors.Is(err, errProbeTTSStateNotRestored) {
		t.Fatalf("expected restoreProbeTTSState to report the skipped restore, got %v", err)
	}

	if store.channelConfig == nil || store.channelConfig.ChannelID == nil || *store.channelConfig.ChannelID != "channel-before" {
		t.Fatalf("expected unchanged probe-owned channel config to restore to pre-probe value, got %+v", store.channelConfig)
	}
	if store.userVoice == nil || store.userVoice.VoiceKey != tts.VoiceKeyGTTSKo {
		t.Fatalf("expected concurrent user voice change to be preserved, got %+v", store.userVoice)
	}
}

func TestProvisionProbeTTSStateUsesWriteMetadataWithoutPostWriteReads(t *testing.T) {
	store := &fakeProbeTTSStateStore{
		channelConfig: &models.TTSChannel{
			GuildID:           "guild-1",
			ChannelID:         probeStringPtr("channel-before"),
			ExternalBotUserID: probeStringPtr("bot-before"),
			Enabled:           true,
		},
		userVoice: &models.TTSUserVoice{GuildID: "guild-1", UserID: "listener-1", VoiceKey: tts.VoiceKeyEdgeMale},
	}
	store.failGetChannelAfterWrite = true
	store.failGetUserVoiceAfterWrite = true

	state, err := provisionProbeTTSState(store, &Config{TextChannelID: "probe-channel", VoiceKey: tts.VoiceKeyEdgeFemale}, "listener-1", "sender-1", "guild-1")
	if err != nil {
		t.Fatalf("provisionProbeTTSState returned error: %v", err)
	}
	if state.probeChannelConfig == nil || state.probeChannelConfig.ChannelID == nil || *state.probeChannelConfig.ChannelID != "probe-channel" {
		t.Fatalf("expected probe channel config from write metadata, got %+v", state.probeChannelConfig)
	}
	if state.probeUserVoice == nil || state.probeUserVoice.VoiceKey != tts.VoiceKeyEdgeFemale {
		t.Fatalf("expected probe user voice from write metadata, got %+v", state.probeUserVoice)
	}

	if err := restoreProbeTTSState(store, state); err != nil {
		t.Fatalf("restoreProbeTTSState returned error: %v", err)
	}
	if store.channelConfig == nil || store.channelConfig.ChannelID == nil || *store.channelConfig.ChannelID != "channel-before" {
		t.Fatalf("expected restored prior channel config, got %+v", store.channelConfig)
	}
	if store.userVoice == nil || store.userVoice.VoiceKey != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected restored prior user voice, got %+v", store.userVoice)
	}
}

func TestProvisionProbeTTSStateAbortsOnConcurrentLiveChangeDuringSetup(t *testing.T) {
	store := &fakeProbeTTSStateStore{
		channelConfig: &models.TTSChannel{
			GuildID:           "guild-1",
			ChannelID:         probeStringPtr("channel-before"),
			ExternalBotUserID: probeStringPtr("bot-before"),
			Enabled:           true,
		},
		userVoice: &models.TTSUserVoice{GuildID: "guild-1", UserID: "listener-1", VoiceKey: tts.VoiceKeyEdgeMale},
	}

	snapshot, err := snapshotProbeTTSState(store, "guild-1", "listener-1")
	if err != nil {
		t.Fatalf("snapshotProbeTTSState returned error: %v", err)
	}
	_, _ = store.ReplaceTTSChannelConfig(&models.TTSChannelConfig{
		GuildID:           "guild-1",
		ChannelID:         probeStringPtr("live-channel"),
		ExternalBotUserID: probeStringPtr("live-bot"),
		Enabled:           true,
	})

	_, _, err = store.ProvisionProbeTTSStateIfUnchanged(
		snapshot.previousChannelConfig,
		snapshot.previousUserVoice,
		&models.TTSChannelConfig{
			GuildID:           "guild-1",
			ChannelID:         probeStringPtr("probe-channel"),
			ExternalBotUserID: probeStringPtr("probe-bot"),
			Enabled:           true,
		},
		"guild-1",
		"listener-1",
		tts.VoiceKeyEdgeFemale,
	)
	if !errors.Is(err, database.ErrProbeTTSStateChanged) {
		t.Fatalf("expected concurrent probe setup conflict, got %v", err)
	}
	if store.channelConfig == nil || store.channelConfig.ChannelID == nil || *store.channelConfig.ChannelID != "live-channel" {
		t.Fatalf("expected live channel config to remain unchanged, got %+v", store.channelConfig)
	}
	if store.userVoice == nil || store.userVoice.VoiceKey != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected prior user voice to remain unchanged, got %+v", store.userVoice)
	}
}

func TestComputeResultDerivesListenerMetrics(t *testing.T) {
	now := time.Now()
	result := &Result{
		ListenerSpeakingStartedAt:    now.Add(100 * time.Millisecond),
		ListenerFirstPacketAt:        now.Add(180 * time.Millisecond),
		ListenerFirstNonDTXPacketAt:  now.Add(230 * time.Millisecond),
		ListenerLastPacketAt:         now.Add(1430 * time.Millisecond),
		ListenerSpeakingStoppedAt:    now.Add(1500 * time.Millisecond),
		MaxSpeakingToFirstAudioGapMS: 120,
	}

	computeResult(result)

	if result.ListenerSpeakingToFirstPacketMS != 80 {
		t.Fatalf("expected listener speaking-to-first-packet 80ms, got %d", result.ListenerSpeakingToFirstPacketMS)
	}
	if result.ListenerSpeakingToFirstNonDTXMS != 130 {
		t.Fatalf("expected listener speaking-to-first-non-DTX 130ms, got %d", result.ListenerSpeakingToFirstNonDTXMS)
	}
	if result.ListenerSpeakingDurationMS != 1400 {
		t.Fatalf("expected listener speaking duration 1400ms, got %d", result.ListenerSpeakingDurationMS)
	}
	if result.ListenerAudioDurationMS != 1200 {
		t.Fatalf("expected listener audio duration 1200ms, got %d", result.ListenerAudioDurationMS)
	}
	if !result.ListenerSpeakingToAudioGapExceeded {
		t.Fatal("expected listener speaking-to-audio threshold to be exceeded")
	}
}

func TestObservationTracksSpeakingAndFirstNonDTXPacket(t *testing.T) {
	now := time.Now()
	obs := &observation{senderUserID: "sender"}
	obs.recordSpeakingState("sender", 42, true, now)
	obs.recordOpusPacket(42, []byte{0xF8}, now.Add(20*time.Millisecond))
	obs.recordOpusPacket(42, []byte{0x01, 0x02, 0x03}, now.Add(40*time.Millisecond))
	obs.recordSpeakingState("sender", 42, false, now.Add(60*time.Millisecond))

	state := obs.snapshot()
	if state.speakingStartAt.IsZero() || state.speakingStopAt.IsZero() {
		t.Fatal("expected speaking start/stop to be recorded")
	}
	if state.firstPacketAt.IsZero() || state.firstNonDTXPacketAt.IsZero() {
		t.Fatal("expected first packet and first non-DTX packet to be recorded")
	}
	if !state.firstPacketWasDTX || state.initialDTXPacketCount != 1 || state.packetsReceived != 2 {
		t.Fatalf("unexpected DTX packet tracking state: firstPacketWasDTX=%t initialDTX=%d packets=%d", state.firstPacketWasDTX, state.initialDTXPacketCount, state.packetsReceived)
	}
}

func TestObservationTracksSenderDroppedPackets(t *testing.T) {
	obs := &observation{senderUserID: "sender", listenerUserID: "listener"}
	obs.recordDroppedPacket("listener")
	obs.recordDroppedPacket("other")
	obs.recordDroppedPacket("sender")

	state := obs.snapshot()
	if state.senderPacketsDropped != 1 {
		t.Fatalf("expected only sender-attributed dropped packets to be counted, got %d", state.senderPacketsDropped)
	}
}

func TestObservationDroppedPacketDoesNotLockWrongSenderBeforeSpeakingState(t *testing.T) {
	now := time.Now()
	obs := &observation{listenerUserID: "listener"}

	obs.recordDroppedPacket("other")
	obs.recordSpeakingState("sender", 42, true, now)
	obs.recordDroppedPacket("sender")

	state := obs.snapshot()
	if state.senderUserID != "sender" {
		t.Fatalf("expected speaking state to establish sender identity, got %q", state.senderUserID)
	}
	if state.senderPacketsDropped != 1 {
		t.Fatalf("expected sender drop after speaking state to be counted, got %d", state.senderPacketsDropped)
	}
	if state.senderSSRC != 42 {
		t.Fatalf("expected sender SSRC 42 after speaking state, got %d", state.senderSSRC)
	}
}

func TestObservationApplyCopiesSenderDroppedPackets(t *testing.T) {
	obs := &observation{senderUserID: "sender"}
	obs.recordDroppedPacket("sender")
	result := &Result{}

	applyObservationResult(result, obs)

	if result.SenderPacketsDropped != 1 {
		t.Fatalf("expected sender packet drops to be copied to result, got %d", result.SenderPacketsDropped)
	}
}

func TestObservationTracksSpeakingTransitionsInOrder(t *testing.T) {
	now := time.Now()
	obs := &observation{senderUserID: "sender"}
	obs.recordSpeakingState("sender", 42, true, now)
	obs.recordSpeakingState("sender", 42, false, now.Add(10*time.Millisecond))
	obs.recordSpeakingState("sender", 42, true, now.Add(20*time.Millisecond))
	obs.recordSpeakingState("sender", 42, false, now.Add(30*time.Millisecond))

	result := &Result{}
	obs.apply(result)

	if result.ListenerSpeakingStartedAt != now {
		t.Fatalf("expected first speaking start to remain the legacy start time, got %v", result.ListenerSpeakingStartedAt)
	}
	if result.ListenerSpeakingStoppedAt != now.Add(10*time.Millisecond) {
		t.Fatalf("expected first speaking stop to remain the legacy stop time, got %v", result.ListenerSpeakingStoppedAt)
	}
	if result.ListenerSpeakingTransitionCount != 4 {
		t.Fatalf("expected 4 recorded speaking transitions, got %d", result.ListenerSpeakingTransitionCount)
	}
	if len(result.ListenerSpeakingTransitions) != 4 {
		t.Fatalf("expected 4 transition entries, got %d", len(result.ListenerSpeakingTransitions))
	}
	want := []SpeakingTransition{
		{At: now, Speaking: true},
		{At: now.Add(10 * time.Millisecond), Speaking: false},
		{At: now.Add(20 * time.Millisecond), Speaking: true},
		{At: now.Add(30 * time.Millisecond), Speaking: false},
	}
	for i := range want {
		if result.ListenerSpeakingTransitions[i] != want[i] {
			t.Fatalf("unexpected transition at %d: got %+v want %+v", i, result.ListenerSpeakingTransitions[i], want[i])
		}
	}
}

func TestObservationIgnoresPacketsBeforeSenderSpeakingSSRCKnown(t *testing.T) {
	now := time.Now()
	obs := &observation{senderUserID: "sender", listenerUserID: "listener"}
	obs.recordOpusPacket(99, []byte{0x01, 0x02, 0x03}, now)
	obs.recordSpeakingState("sender", 42, true, now.Add(20*time.Millisecond))
	obs.recordOpusPacket(99, []byte{0x01, 0x02, 0x03}, now.Add(30*time.Millisecond))
	obs.recordOpusPacket(42, []byte{0x01, 0x02, 0x03}, now.Add(40*time.Millisecond))

	state := obs.snapshot()
	if state.packetsReceived != 1 {
		t.Fatalf("expected only sender-attributed packet to be counted, got %d", state.packetsReceived)
	}
	if state.firstPacketAt.IsZero() || state.firstNonDTXPacketAt.IsZero() {
		t.Fatal("expected first sender packet and first non-DTX packet to be recorded")
	}
}

func TestValidateResultFailsWhenSenderPacketsDropped(t *testing.T) {
	err := validateResult(&Result{SenderPacketsDropped: 2})
	if !errors.Is(err, errSenderPacketsDropped) {
		t.Fatalf("expected sender packet drop validation error, got %v", err)
	}
}

func TestValidateResultIdentifiesDelayedBurstPacketGap(t *testing.T) {
	now := time.Now()
	result := &Result{
		RequestedMessageCount:        5,
		TriggerMessageIDs:            []string{"1", "2", "3", "4", "5"},
		MaxSpeakingToFirstAudioGapMS: 500,
		ObservedPlaybackCycles:       1,
		MaxInterPacketGapMS:          1100,
		PlaybackCycles: []PlaybackCycle{{
			SpeakingStartedAt:   now,
			FirstNonDTXPacketAt: now.Add(50 * time.Millisecond),
			MaxInterPacketGapMS: 1100,
		}},
	}

	computeResult(result)
	err := validateResult(result)
	if err == nil || !strings.Contains(err.Error(), "inter-packet") {
		t.Fatalf("expected delayed burst packet-gap validation error, got %v", err)
	}
}

func TestValidateResultRejectsBurstWithMissingPlaybackCycles(t *testing.T) {
	// Given
	result := &Result{
		RequestedMessageCount:  3,
		TriggerMessageIDs:      []string{"1", "2", "3"},
		ObservedPlaybackCycles: 1,
	}

	// When
	err := validateResult(result)

	// Then
	if err == nil || !strings.Contains(err.Error(), "observed 1 playback cycles, expected 3") {
		t.Fatalf("expected missing playback-cycle validation error, got %v", err)
	}
}

func TestValidateResultRejectsBurstWithoutPacketAfterFinalTrigger(t *testing.T) {
	now := time.Now()
	result := &Result{
		LastTriggerSentAt:               now.Add(time.Second),
		ListenerLastNonTerminalPacketAt: now,
	}

	err := validateResult(result)
	if err == nil || !strings.Contains(err.Error(), "no non-terminal packet after final trigger") {
		t.Fatalf("expected final-trigger coverage validation error, got %v", err)
	}
}

func TestWaitForObservationRequiresPacketAfterFinalTrigger(t *testing.T) {
	now := time.Now()
	obs := &observation{senderUserID: "sender"}
	obs.recordSpeakingState("sender", 42, true, now)
	obs.recordOpusPacket(42, []byte{0x01, 0x02, 0x03}, now.Add(time.Millisecond))

	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Millisecond)
	defer cancel()
	err := waitForObservation(ctx, obs, time.Millisecond, now.Add(time.Second))
	if err == nil || !strings.Contains(err.Error(), "packet after final trigger") {
		t.Fatalf("expected final-trigger wait error, got %v", err)
	}
}

func TestWaitForObservationDoesNotTreatBridgeSilenceAsFinalTriggerCoverage(t *testing.T) {
	now := time.Now()
	obs := &observation{senderUserID: "sender"}
	obs.recordSpeakingState("sender", 42, true, now)
	obs.recordOpusPacket(42, []byte{0x01, 0x02, 0x03}, now.Add(time.Millisecond))
	finalTriggerAt := now.Add(2 * time.Millisecond)
	obs.recordOpusPacket(42, []byte{0xF8, 0xFF, 0xFE}, finalTriggerAt.Add(time.Millisecond))

	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Millisecond)
	defer cancel()
	err := waitForObservation(ctx, obs, time.Millisecond, finalTriggerAt)
	if err == nil || !strings.Contains(err.Error(), "non-terminal packet after final trigger") {
		t.Fatalf("expected bridge silence to be insufficient final-trigger coverage, got %v", err)
	}
}
