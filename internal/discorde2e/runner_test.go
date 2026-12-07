package discorde2e

import (
	"context"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"poolbot/internal/database"
	"poolbot/internal/models"
	"poolbot/internal/tts"
)

func ptr(value string) *string { return &value }

type provisionCall struct {
	previousChannel *models.TTSChannel
	previousVoice   *models.TTSUserVoice
	probeConfig     models.TTSChannelConfig
	guildID         string
	listenerUserID  string
	voiceKey        string
}

type restoreCall struct {
	previousChannel, probeChannel *models.TTSChannel
	previousVoice, probeVoice     *models.TTSUserVoice
	guildID, listenerUserID       string
}

type scriptedProbeStore struct {
	channel         *models.TTSChannel
	voice           *models.TTSUserVoice
	channelErr      error
	voiceErr        error
	provisionedRows [2]any
	provisionErr    error
	restored        bool
	restoreErr      error

	calls      []string
	provisions []provisionCall
	restores   []restoreCall
}

func (s *scriptedProbeStore) GetTTSChannelConfig(guildID string) (*models.TTSChannel, error) {
	s.calls = append(s.calls, "GetTTSChannelConfig "+guildID)
	return s.channel, s.channelErr
}

func (s *scriptedProbeStore) GetTTSUserVoice(guildID, userID string) (*models.TTSUserVoice, error) {
	s.calls = append(s.calls, "GetTTSUserVoice "+guildID+" "+userID)
	return s.voice, s.voiceErr
}

func (s *scriptedProbeStore) ProvisionProbeTTSStateIfUnchanged(previousChannel *models.TTSChannel, previousVoice *models.TTSUserVoice, probeConfig *models.TTSChannelConfig, guildID, listenerUserID, voiceKey string) (*models.TTSChannel, *models.TTSUserVoice, error) {
	s.calls = append(s.calls, "ProvisionProbeTTSStateIfUnchanged")
	s.provisions = append(s.provisions, provisionCall{previousChannel, previousVoice, *probeConfig, guildID, listenerUserID, voiceKey})
	channel, _ := s.provisionedRows[0].(*models.TTSChannel)
	voice, _ := s.provisionedRows[1].(*models.TTSUserVoice)
	return channel, voice, s.provisionErr
}

func (s *scriptedProbeStore) RestoreProbeTTSStateIfUnchanged(previousChannel, probeChannel *models.TTSChannel, previousVoice, probeVoice *models.TTSUserVoice, guildID, listenerUserID string) (bool, error) {
	s.calls = append(s.calls, "RestoreProbeTTSStateIfUnchanged")
	s.restores = append(s.restores, restoreCall{previousChannel, probeChannel, previousVoice, probeVoice, guildID, listenerUserID})
	return s.restored, s.restoreErr
}

func liveTTSRows() (*models.TTSChannel, *models.TTSUserVoice) {
	return &models.TTSChannel{GuildID: "guild-1", ChannelID: ptr("channel-before"), ChatRoleID: ptr("role"), ConfigGeneration: 12},
		&models.TTSUserVoice{GuildID: "guild-1", UserID: "listener-1", VoiceKey: tts.VoiceKeyEdgeMale}
}

func probeTTSRows() (*models.TTSChannel, *models.TTSUserVoice) {
	return &models.TTSChannel{GuildID: "guild-1", ChannelID: ptr("text-1"), ExternalBotUserID: ptr("sender-1"), ConfigGeneration: 13, Enabled: true},
		&models.TTSUserVoice{GuildID: "guild-1", UserID: "listener-1", VoiceKey: tts.VoiceKeyEdgeFemale}
}

func TestProbeTTSStateIsProvisionedFromASnapshotAndRestoredAgainstIt(t *testing.T) {
	liveChannel, liveVoice := liveTTSRows()
	probeChannel, probeVoice := probeTTSRows()
	store := &scriptedProbeStore{channel: liveChannel, voice: liveVoice, provisionedRows: [2]any{probeChannel, probeVoice}, restored: true}

	state, err := provisionProbeTTSState(store, &Config{TextChannelID: " text-1 ", VoiceKey: tts.VoiceKeyEdgeFemale}, "listener-1", "sender-1", "guild-1")
	if err != nil {
		t.Fatalf("provisionProbeTTSState returned error: %v", err)
	}
	if err := restoreProbeTTSState(store, state); err != nil {
		t.Fatalf("restoreProbeTTSState returned error: %v", err)
	}

	wantCalls := []string{"GetTTSChannelConfig guild-1", "GetTTSUserVoice guild-1 listener-1", "ProvisionProbeTTSStateIfUnchanged", "RestoreProbeTTSStateIfUnchanged"}
	if !slices.Equal(store.calls, wantCalls) {
		t.Fatalf("store calls = %q, want %q", store.calls, wantCalls)
	}
	wantProvision := provisionCall{
		previousChannel: liveChannel,
		previousVoice:   liveVoice,
		probeConfig:     models.TTSChannelConfig{GuildID: "guild-1", ChannelID: ptr("text-1"), ExternalBotUserID: ptr("sender-1"), Enabled: true},
		guildID:         "guild-1",
		listenerUserID:  "listener-1",
		voiceKey:        tts.VoiceKeyEdgeFemale,
	}
	if !reflect.DeepEqual(store.provisions[0], wantProvision) {
		t.Fatalf("provision call = %+v, want %+v", store.provisions[0], wantProvision)
	}
	wantRestore := restoreCall{liveChannel, probeChannel, liveVoice, probeVoice, "guild-1", "listener-1"}
	if !reflect.DeepEqual(store.restores[0], wantRestore) {
		t.Fatalf("restore call = %+v, want %+v", store.restores[0], wantRestore)
	}
}

func TestProvisionProbeTTSStateFailures(t *testing.T) {
	errRead := errors.New("read failed")
	errWrite := errors.New("write failed")
	probeChannel, probeVoice := probeTTSRows()
	tests := []struct {
		name          string
		store         scriptedProbeStore
		wantErr       error
		wantProvision bool
	}{
		{name: "channel snapshot fails", store: scriptedProbeStore{channelErr: errRead}, wantErr: errRead},
		{name: "voice snapshot fails", store: scriptedProbeStore{voiceErr: errRead}, wantErr: errRead},
		{name: "live state changed since the snapshot", store: scriptedProbeStore{provisionErr: database.ErrProbeTTSStateChanged}, wantErr: database.ErrProbeTTSStateChanged, wantProvision: true},
		{name: "write fails", store: scriptedProbeStore{provisionErr: errWrite}, wantErr: errWrite, wantProvision: true},
		{name: "write returns no channel row", store: scriptedProbeStore{provisionedRows: [2]any{nil, probeVoice}}, wantProvision: true},
		{name: "write returns no voice row", store: scriptedProbeStore{provisionedRows: [2]any{probeChannel, nil}}, wantProvision: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := tt.store

			state, err := provisionProbeTTSState(&store, &Config{TextChannelID: "text-1"}, "listener-1", "sender-1", "guild-1")

			if err == nil || state != nil {
				t.Fatalf("provisionProbeTTSState = %+v, %v; want an error", state, err)
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			if provisioned := len(store.provisions) == 1; provisioned != tt.wantProvision {
				t.Fatalf("provision called = %t, want %t", provisioned, tt.wantProvision)
			}
		})
	}
}

func TestRestoreProbeTTSStateReportsWhatTheStoreDid(t *testing.T) {
	errWrite := errors.New("write failed")
	tests := []struct {
		name     string
		store    *scriptedProbeStore
		state    *probeTTSStateSnapshot
		wantErr  error
		wantNoOp bool
	}{
		{name: "restored", store: &scriptedProbeStore{restored: true}, state: &probeTTSStateSnapshot{}},
		{name: "left alone because live state changed", store: &scriptedProbeStore{}, state: &probeTTSStateSnapshot{guildID: "guild-1"}, wantErr: errProbeTTSStateNotRestored},
		{name: "store error", store: &scriptedProbeStore{restoreErr: errWrite}, state: &probeTTSStateSnapshot{}, wantErr: errWrite},
		{name: "nothing provisioned", store: &scriptedProbeStore{}, wantNoOp: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := restoreProbeTTSState(tt.store, tt.state)

			if tt.wantErr == nil && err != nil || tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("restoreProbeTTSState = %v, want %v", err, tt.wantErr)
			}
			if noOp := len(tt.store.calls) == 0; noOp != tt.wantNoOp {
				t.Fatalf("store calls = %q, want none %t", tt.store.calls, tt.wantNoOp)
			}
		})
	}
}

func TestLoadPoolBotBaseConfigOverlaysTheProbeConfig(t *testing.T) {
	tests := []struct {
		name           string
		probe          *Config
		wantToken      string
		wantSynthURL   string
		wantReady      time.Duration
		wantSynthLimit time.Duration
	}{
		{name: "explicit probe values win", probe: &Config{
			SenderToken:  " explicit-sender-token ",
			SynthBaseURL: " http://explicit-synth ",
			ReadyTimeout: 3 * time.Second,
			SynthTimeout: 4 * time.Second,
		}, wantToken: "explicit-sender-token", wantSynthURL: "http://explicit-synth", wantReady: 3 * time.Second, wantSynthLimit: 4 * time.Second},
		{name: "unset probe values keep the environment", probe: &Config{}, wantToken: "ambient-token", wantSynthURL: "http://ambient-synth", wantReady: time.Second, wantSynthLimit: 2 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			t.Setenv("DISCORD_TOKEN", "ambient-token")
			t.Setenv("DATABASE_PASSWORD", "test-password")
			t.Setenv("TTS_SYNTH_BASE_URL", "http://ambient-synth")
			t.Setenv("TTS_READY_TIMEOUT", "1s")
			t.Setenv("TTS_SYNTH_TIMEOUT", "2s")

			cfg, err := loadPoolBotBaseConfig(tt.probe, " listener-user ")

			if err != nil {
				t.Fatalf("loadPoolBotBaseConfig returned error: %v", err)
			}
			if cfg.DiscordToken != tt.wantToken || cfg.TTSSynthBaseURL != tt.wantSynthURL || cfg.TTSReadyTimeout != tt.wantReady || cfg.TTSSynthTimeout != tt.wantSynthLimit {
				t.Fatalf("config token/synth/ready/timeout = %q/%q/%v/%v, want %q/%q/%v/%v", cfg.DiscordToken, cfg.TTSSynthBaseURL, cfg.TTSReadyTimeout, cfg.TTSSynthTimeout, tt.wantToken, tt.wantSynthURL, tt.wantReady, tt.wantSynthLimit)
			}
			if cfg.TTSE2EAllowedBotAuthorID != "listener-user" || !cfg.DisableTTSAccessStartupReconcile {
				t.Fatalf("allowed author %q, reconcile disabled %t; want the listener allowed and reconcile disabled", cfg.TTSE2EAllowedBotAuthorID, cfg.DisableTTSAccessStartupReconcile)
			}
			if got := os.Getenv("DISCORD_TOKEN"); got != "ambient-token" {
				t.Fatalf("DISCORD_TOKEN after load = %q, want the caller's value restored", got)
			}
		})
	}
}

func TestComputeResultDerivesListenerMetrics(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	result := &Result{
		ListenerSpeakingStartedAt:    start.Add(100 * time.Millisecond),
		ListenerFirstPacketAt:        start.Add(180 * time.Millisecond),
		ListenerFirstNonDTXPacketAt:  start.Add(230 * time.Millisecond),
		ListenerLastPacketAt:         start.Add(1430 * time.Millisecond),
		ListenerSpeakingStoppedAt:    start.Add(1500 * time.Millisecond),
		MaxSpeakingToFirstAudioGapMS: 120,
		PlaybackCycles: []PlaybackCycle{{
			SpeakingStartedAt:   start,
			FirstPacketAt:       start.Add(40 * time.Millisecond),
			FirstNonDTXPacketAt: start.Add(90 * time.Millisecond),
		}},
	}

	computeResult(result)

	got := [5]int64{result.ListenerSpeakingToFirstPacketMS, result.ListenerSpeakingToFirstNonDTXMS, result.ListenerSpeakingDurationMS, result.ListenerAudioDurationMS, result.PlaybackCycles[0].SpeakingToFirstPacketMS}
	if want := [5]int64{80, 130, 1400, 1200, 40}; got != want {
		t.Fatalf("speaking-to-packet, speaking-to-audio, speaking, audio, cycle speaking-to-packet = %v, want %v", got, want)
	}
	if result.PlaybackCycles[0].SpeakingToFirstNonDTXMS != 90 || !result.ListenerSpeakingToAudioGapExceeded {
		t.Fatalf("cycle speaking-to-audio = %d, gap exceeded = %t; want 90 and exceeded", result.PlaybackCycles[0].SpeakingToFirstNonDTXMS, result.ListenerSpeakingToAudioGapExceeded)
	}
}

func TestComputeResultFlagsOnlyGapsBeyondTheThreshold(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	tests := []struct {
		threshold int64
		want      bool
	}{
		{threshold: 129, want: true},
		{threshold: 130},
		{threshold: 0},
	}

	for _, tt := range tests {
		result := &Result{
			ListenerSpeakingStartedAt:    start,
			ListenerFirstPacketAt:        start.Add(-20 * time.Millisecond),
			ListenerFirstNonDTXPacketAt:  start.Add(130 * time.Millisecond),
			MaxSpeakingToFirstAudioGapMS: tt.threshold,
		}

		computeResult(result)

		if result.ListenerSpeakingToAudioGapExceeded != tt.want || result.ListenerSpeakingToFirstPacketMS != 0 {
			t.Errorf("threshold %dms: exceeded %t, speaking-to-early-packet %dms; want exceeded %t and 0ms", tt.threshold, result.ListenerSpeakingToAudioGapExceeded, result.ListenerSpeakingToFirstPacketMS, tt.want)
		}
	}
}

func TestValidateResult(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	healthy := func() *Result {
		return &Result{
			RequestedMessageCount:           2,
			TriggerMessageIDs:               []string{"m1", "m2"},
			ObservedPlaybackCycles:          2,
			MaxSpeakingToFirstAudioGapMS:    500,
			MaxInterPacketGapMS:             500,
			LastTriggerSentAt:               start,
			ListenerLastNonTerminalPacketAt: start,
			PlaybackCycles: []PlaybackCycle{
				{FirstNonDTXPacketAt: start, SpeakingToFirstNonDTXMS: 500},
				{FirstNonDTXPacketAt: start, SpeakingToFirstNonDTXMS: 100},
			},
		}
	}
	tests := []struct {
		name    string
		mutate  func(*Result)
		wantErr string
	}{
		{name: "healthy"},
		{name: "sender packets dropped", mutate: func(r *Result) { r.SenderPacketsDropped = 2 }, wantErr: errSenderPacketsDropped.Error()},
		{name: "first audio too late", mutate: func(r *Result) { r.ListenerSpeakingToAudioGapExceeded = true }, wantErr: "listener speaking-to-first-audio gap"},
		{name: "trigger message missing", mutate: func(r *Result) { r.TriggerMessageIDs = r.TriggerMessageIDs[:1] }, wantErr: "sent 1 trigger messages, expected 2"},
		{name: "playback cycle missing", mutate: func(r *Result) {
			r.ObservedPlaybackCycles = 1
			r.PlaybackCycles = r.PlaybackCycles[:1]
		}, wantErr: "observed 1 playback cycles, expected 2"},
		{name: "no audio after the final trigger", mutate: func(r *Result) { r.ListenerLastNonTerminalPacketAt = start.Add(-time.Millisecond) }, wantErr: "no non-terminal packet after final trigger"},
		{name: "no playback at all", mutate: func(r *Result) {
			r.RequestedMessageCount = 0
			r.ObservedPlaybackCycles = 0
			r.PlaybackCycles = nil
		}, wantErr: "no playback cycles"},
		{name: "audio stalled mid-playback", mutate: func(r *Result) { r.MaxInterPacketGapMS = 501 }, wantErr: "inter-packet gap 501ms"},
		{name: "cycle without audio", mutate: func(r *Result) { r.PlaybackCycles[1].FirstNonDTXPacketAt = time.Time{} }, wantErr: "cycle 2 has no non-DTX packet"},
		{name: "cycle audio too late", mutate: func(r *Result) { r.PlaybackCycles[1].SpeakingToFirstNonDTXMS = 501 }, wantErr: "cycle 2 speaking-to-first-audio gap 501ms"},
		{name: "gap checks off without a threshold", mutate: func(r *Result) {
			r.MaxSpeakingToFirstAudioGapMS = 0
			r.MaxInterPacketGapMS = 5000
			r.PlaybackCycles[1].SpeakingToFirstNonDTXMS = 5000
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := healthy()
			if tt.mutate != nil {
				tt.mutate(result)
			}

			err := validateResult(result)

			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("validateResult = %v, want nil", err)
				}
				return
			}
			if err == nil || strings.Contains(err.Error(), "\n") || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("validateResult = %v, want only %q", err, tt.wantErr)
			}
		})
	}
	if !errors.Is(validateResult(&Result{SenderPacketsDropped: 1, ObservedPlaybackCycles: 1}), errSenderPacketsDropped) {
		t.Fatal("dropped sender packets are not reported as errSenderPacketsDropped")
	}
}

func TestObservationAttributesPacketsToTheSpeakingSender(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	at := func(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }
	obs := &observation{listenerUserID: "listener"}
	audio := []byte{0x01, 0x02, 0x03}

	obs.recordOpusPacket(42, audio, at(0))
	obs.recordSpeakingState("listener", 7, true, at(1))
	obs.recordSpeakingState("sender", 41, true, at(2))
	obs.recordOpusPacket(41, audio, at(3))
	obs.recordSpeakingState("sender", 42, true, at(10))
	obs.recordSpeakingState("other", 99, true, at(11))
	obs.recordOpusPacket(99, audio, at(12))
	obs.recordOpusPacket(42, []byte{0xF8}, at(20))
	obs.recordOpusPacket(42, audio, at(40))
	obs.recordOpusPacket(42, []byte{0xF8, 0xFF, 0xFE}, at(100))

	state := obs.snapshot()
	if state.senderUserID != "sender" || state.senderSSRC != 42 {
		t.Fatalf("sender = %q/%d, want the first non-listener speaker on its latest SSRC", state.senderUserID, state.senderSSRC)
	}
	if state.packetsReceived != 3 || state.firstPacketAt != at(20) || !state.firstPacketWasDTX || state.initialDTXPacketCount != 1 || state.firstNonDTXPacketAt != at(40) {
		t.Fatalf("packets %d first %v (DTX %t, %d before audio) first audio %v; want counting restarted on the new SSRC", state.packetsReceived, state.firstPacketAt, state.firstPacketWasDTX, state.initialDTXPacketCount, state.firstNonDTXPacketAt)
	}
	if state.lastPacketAt != at(100) || state.lastNonTerminalPacketAt != at(40) || state.maxInterPacketGapMS != 60 {
		t.Fatalf("last %v, last non-silence %v, max gap %d; want the silence frame to end the audio", state.lastPacketAt, state.lastNonTerminalPacketAt, state.maxInterPacketGapMS)
	}
}

func TestObservationTracksSpeakingTransitionsAsPlaybackCycles(t *testing.T) {
	start := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	at := func(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }
	obs := &observation{senderUserID: "sender"}
	audio := []byte{0x01, 0x02, 0x03}

	obs.recordSpeakingState("sender", 42, true, at(0))
	obs.recordSpeakingState("sender", 42, true, at(5))
	obs.recordOpusPacket(42, []byte{0xF8}, at(10))
	obs.recordOpusPacket(42, audio, at(30))
	obs.recordSpeakingState("sender", 42, false, at(50))
	obs.recordSpeakingState("sender", 42, true, at(100))
	obs.recordOpusPacket(42, audio, at(120))
	obs.recordOpusPacket(42, audio, at(200))
	obs.recordSpeakingState("sender", 42, false, at(220))
	result := &Result{}
	applyObservationResult(result, obs)

	wantTransitions := []SpeakingTransition{{at(0), true}, {at(50), false}, {at(100), true}, {at(220), false}}
	if !slices.Equal(result.ListenerSpeakingTransitions, wantTransitions) || result.ListenerSpeakingTransitionCount != 4 {
		t.Fatalf("transitions = %+v (%d), want %+v", result.ListenerSpeakingTransitions, result.ListenerSpeakingTransitionCount, wantTransitions)
	}
	if result.ListenerSpeakingStartedAt != at(0) || result.ListenerSpeakingStoppedAt != at(50) {
		t.Fatalf("speaking %v-%v, want the first cycle", result.ListenerSpeakingStartedAt, result.ListenerSpeakingStoppedAt)
	}
	wantCycles := []PlaybackCycle{
		{SpeakingStartedAt: at(0), SpeakingStoppedAt: at(50), FirstPacketAt: at(10), FirstNonDTXPacketAt: at(30), LastPacketAt: at(30), ListenerPacketsReceived: 2, FirstPacketWasDTX: true, InitialDTXPacketCount: 1, SpeakingToFirstPacketMS: 10, SpeakingToFirstNonDTXMS: 30, MaxInterPacketGapMS: 20},
		{SpeakingStartedAt: at(100), SpeakingStoppedAt: at(220), FirstPacketAt: at(120), FirstNonDTXPacketAt: at(120), LastPacketAt: at(200), ListenerPacketsReceived: 2, SpeakingToFirstPacketMS: 20, SpeakingToFirstNonDTXMS: 20, MaxInterPacketGapMS: 80},
	}
	if !reflect.DeepEqual(result.PlaybackCycles, wantCycles) || result.ObservedPlaybackCycles != 2 {
		t.Fatalf("cycles =\n%+v\nwant\n%+v", result.PlaybackCycles, wantCycles)
	}
	if result.MaxInterPacketGapMS != 90 || result.PacketsReceived != 4 {
		t.Fatalf("max gap %d over %d packets, want 90 over 4", result.MaxInterPacketGapMS, result.PacketsReceived)
	}
}

func TestObservationCountsOnlySenderDrops(t *testing.T) {
	tests := []struct {
		name   string
		record func(*observation)
	}{
		{name: "known sender", record: func(o *observation) {
			o.senderUserID = "sender"
			o.recordDroppedPacket("listener")
			o.recordDroppedPacket("other")
			o.recordDroppedPacket(" sender ")
		}},
		{name: "a drop before anyone speaks does not pick the sender", record: func(o *observation) {
			o.recordDroppedPacket("other")
			o.recordSpeakingState("sender", 42, true, time.Now())
			o.recordDroppedPacket("sender")
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			obs := &observation{listenerUserID: "listener"}
			tt.record(obs)
			result := &Result{}

			applyObservationResult(result, obs)

			if result.SenderPacketsDropped != 1 || result.SenderBotUserID != "sender" {
				t.Fatalf("SenderPacketsDropped = %d for %q, want 1 for sender", result.SenderPacketsDropped, result.SenderBotUserID)
			}
		})
	}
}

func TestWaitForObservation(t *testing.T) {
	audio := []byte{0x01, 0x02, 0x03}
	silence := []byte{0xF8, 0xFF, 0xFE}
	tests := []struct {
		name        string
		idle        time.Duration
		record      func(o *observation, trigger time.Time)
		untriggered bool
		deadline    time.Duration
		wantErr     string
		wantWait    time.Duration
	}{
		{name: "returns once audio after the final trigger goes idle", idle: 120 * time.Millisecond, record: func(o *observation, trigger time.Time) {
			o.recordSpeakingState("sender", 42, true, trigger)
			o.recordOpusPacket(42, audio, trigger)
		}, wantWait: 150 * time.Millisecond},
		{name: "zero idle timeout uses the default", record: func(o *observation, trigger time.Time) {
			o.recordSpeakingState("sender", 42, true, trigger)
			o.recordOpusPacket(42, audio, trigger)
		}, wantWait: 750 * time.Millisecond},
		{name: "audio only before the final trigger", idle: time.Millisecond, deadline: time.Second, record: func(o *observation, trigger time.Time) {
			o.recordSpeakingState("sender", 42, true, trigger.Add(-time.Second))
			o.recordOpusPacket(42, audio, trigger.Add(-time.Millisecond))
		}, wantErr: "non-terminal packet after final trigger"},
		{name: "only bridge silence after the final trigger", idle: time.Millisecond, deadline: time.Second, record: func(o *observation, trigger time.Time) {
			o.recordSpeakingState("sender", 42, true, trigger.Add(-time.Second))
			o.recordOpusPacket(42, audio, trigger.Add(-time.Millisecond))
			o.recordOpusPacket(42, silence, trigger.Add(time.Millisecond))
		}, wantErr: "non-terminal packet after final trigger"},
		{name: "sender never spoke", untriggered: true, deadline: time.Second, wantErr: "speaking start"},
		{name: "sender sent only DTX", untriggered: true, deadline: time.Second, record: func(o *observation, trigger time.Time) {
			o.recordSpeakingState("sender", 42, true, trigger)
			o.recordOpusPacket(42, []byte{0xF8}, trigger)
		}, wantErr: "first non-DTX packet"},
		{name: "deadline while audio is still arriving", idle: time.Hour, deadline: time.Second, record: func(o *observation, trigger time.Time) {
			o.recordSpeakingState("sender", 42, true, trigger)
			o.recordOpusPacket(42, audio, trigger)
		}, wantWait: time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				trigger := time.Now()
				obs := &observation{senderUserID: "sender"}
				if tt.record != nil {
					tt.record(obs, trigger)
				}
				ctx := context.Background()
				if tt.deadline > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tt.deadline)
					defer cancel()
				}

				after := trigger
				if tt.untriggered {
					after = time.Time{}
				}

				err := waitForObservation(ctx, obs, tt.idle, after)

				if tt.wantErr == "" {
					if err != nil {
						t.Fatalf("waitForObservation = %v, want nil", err)
					}
					if waited := time.Since(trigger); waited != tt.wantWait {
						t.Fatalf("waitForObservation returned after %v, want %v", waited, tt.wantWait)
					}
					return
				}
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("waitForObservation = %v, want %q caused by the deadline", err, tt.wantErr)
				}
			})
		})
	}
}
