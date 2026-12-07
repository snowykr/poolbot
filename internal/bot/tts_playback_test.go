package bot

import (
	"bytes"
	"context"
	"encoding/binary"
	stdErrors "errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"poolbot/internal/config"
	"poolbot/internal/models"
	"poolbot/internal/tts"
)

func TestFFmpegOpusSmokeForwardsAudioThroughChannelFixture(t *testing.T) {
	runner := &ffmpegOpusRunner{commandContext: playbackProofCommandContext(t)}
	wav := buildTestToneWAV(t, 3*time.Second)

	ogg, err := runner.EncodeWAVToOggOpus(context.Background(), wav)
	if err != nil {
		t.Fatalf("EncodeWAVToOggOpus returned error: %v", err)
	}
	packets, err := readOggOpusPackets(ogg)
	if err != nil {
		t.Fatalf("readOggOpusPackets returned error: %v", err)
	}
	packets = slices.DeleteFunc(packets, func(packet []byte) bool {
		return bytes.HasPrefix(packet, []byte("OpusHead")) || bytes.HasPrefix(packet, []byte("OpusTags"))
	})
	if len(packets) < 2 {
		t.Fatalf("expected multiple nonheader Opus packets from canned WAV, got %d", len(packets))
	}
	opusSend := make(chan []byte, len(packets))
	voice := &discordVoiceConnection{GuildID: "guild-1", OpusSend: opusSend}
	setPlaybackProofVoiceDeadChannel(t, voice, make(chan struct{}))

	session := &playbackProofJoinSession{}
	session.joinVoiceFunc = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordVoiceConnection, error) {
		if ctx == nil {
			t.Fatal("expected non-nil voice join context")
		}
		if guildID != "guild-1" || channelID != "voice-1" {
			t.Fatalf("unexpected voice join args: %s/%s", guildID, channelID)
		}
		if mute || deaf {
			t.Fatalf("unexpected mute/deaf flags: %t/%t", mute, deaf)
		}
		return voice, nil
	}

	adapter := &transportBackedVoiceAdapter{session: session}
	conn, err := adapter.Join(context.Background(), "guild-1", "voice-1", false, false)
	if err != nil {
		t.Fatalf("adapter.Join returned error: %v", err)
	}
	joinCalls := session.snapshotJoinCalls()
	if len(joinCalls) != 1 {
		t.Fatalf("expected one channel fixture join call, got %d", len(joinCalls))
	}

	sendCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for i, packet := range packets {
		if err := conn.SendOpusFrame(sendCtx, packet); err != nil {
			t.Fatalf("SendOpusFrame(%d) returned error: %v", i, err)
		}
	}

	forwarded := make([][]byte, 0, len(packets))
	for range packets {
		select {
		case packet := <-opusSend:
			forwarded = append(forwarded, packet)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Opus packet on channel fixture")
		}
	}
	if len(forwarded) != len(packets) {
		t.Fatalf("expected %d forwarded opus packets, got %d", len(packets), len(forwarded))
	}
	for i := range packets {
		if !bytes.Equal(forwarded[i], packets[i]) {
			t.Fatalf("forwarded packet %d = %x, want %x", i, forwarded[i], packets[i])
		}
	}
}

func TestRunTTSPlaybackJobStreamsOpusPacketsThroughVoiceConnection(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	waitCalls := 0
	setTTSPlaybackFrameWaitForTest(t, func(ctx context.Context, delay time.Duration) error {
		waitCalls++
		return nil
	})
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return append(buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), buildTestOggPage(1, 1, 0, []byte{2}, []byte{0x04, 0x05})...), nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
	if err := manager.Enqueue(job); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}

	awaitPlaybackFramesCount(t, conn, 2+ttsPlaybackTerminalSilenceFrameCount)

	waitReadyCalls, _, synthCalls, _ := synth.snapshot()
	if waitReadyCalls != 1 || synthCalls != 1 {
		t.Fatalf("expected one ready check and one synth call, got %d/%d", waitReadyCalls, synthCalls)
	}
	assertLastSynthVoiceKey(t, synth, tts.DefaultCanonicalVoiceKey)
	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected one voice join, got %d", adapter.joinCallCount())
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
	frames, speakingStates, disconnectCalls := conn.snapshot()
	if len(frames) != 2+ttsPlaybackTerminalSilenceFrameCount {
		t.Fatalf("expected two opus packets plus terminal silence frames, got %d", len(frames))
	}
	if waitCalls != 2+ttsPlaybackTerminalSilenceFrameCount {
		t.Fatalf("expected packet pacing plus terminal silence waits, got %d", waitCalls)
	}
	if len(speakingStates) != 2 || !speakingStates[0] || speakingStates[1] {
		t.Fatalf("expected speaking true/false toggle, got %v", speakingStates)
	}
	if disconnectCalls != 0 {
		t.Fatalf("expected connection to stay alive until idle timeout, got %d disconnects", disconnectCalls)
	}
}

func TestRunTTSPlaybackJobLogsDebugCompletionTimingFields(t *testing.T) {
	logs := captureBotLogs(t, func() {
		TestRunTTSPlaybackJobStreamsOpusPacketsThroughVoiceConnection(t)
	})
	requireTTSTimingFields(t, logs, `event="tts_playback"`, `reason="playback_sender_completion"`, `completion_boundary="sender_local"`, `message_id="job-1"`, `guild_id="guild-1"`)
}

func TestTTSPlaybackManagerSuppressesRoutineSuccessTelemetryAtInfoLevel(t *testing.T) {
	logs := captureBotLogsAtLevel(t, "info", func() {
		TestRunTTSPlaybackJobStreamsOpusPacketsThroughVoiceConnection(t)
	})

	for _, noisyReason := range []string{
		`reason="synth_success"`,
		`reason="playback_sender_completion"`,
	} {
		if strings.Contains(logs, noisyReason) {
			t.Fatalf("expected info-level logs to suppress routine TTS telemetry %s, got %q", noisyReason, logs)
		}
	}
}

func TestTTSPlaybackManagerWaitsForReadyOnReusedConnection(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	readyNow := time.Now()
	b.ttsReadinessCache.ttl = time.Second
	b.ttsReadinessCache.now = func() time.Time { return readyNow }
	synth.waitReadyFn = func(ctx context.Context, voiceKey string) error {
		time.Sleep(25 * time.Millisecond)
		return nil
	}
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		stream := append(
			buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")),
			append(
				buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03}),
				buildTestOggPage(1, 2, 0, []byte{2}, []byte{0x04, 0x05})...,
			)...,
		)
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	job1 := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-warm-ready-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "첫번째"}
	if err := manager.Enqueue(job1); err != nil {
		t.Fatalf("enqueue job1 returned error: %v", err)
	}
	awaitPlaybackFramesCount(t, conn, 2+ttsPlaybackTerminalSilenceFrameCount)
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
	readyNow = readyNow.Add(2 * time.Second)

	job2 := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-warm-ready-2", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "두번째"}
	if err := manager.Enqueue(job2); err != nil {
		t.Fatalf("enqueue job2 returned error: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		waitReadyCalls, waitReadyVoices, _, _ := synth.snapshot()
		streamCalls, streamRequests := synth.streamSnapshot()
		frames, _, _ := conn.snapshot()
		if waitReadyCalls == 2 && len(waitReadyVoices) == 2 && streamCalls == 2 && len(streamRequests) == 2 && len(frames) == 4+2*ttsPlaybackTerminalSilenceFrameCount {
			if waitReadyVoices[0] != tts.VoiceKeyGTTSKo || waitReadyVoices[1] != tts.VoiceKeyGTTSKo {
				t.Fatalf("expected ready probes for %q, got %v", tts.VoiceKeyGTTSKo, waitReadyVoices)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}

	waitReadyCalls, waitReadyVoices, _, _ := synth.snapshot()
	streamCalls, streamRequests := synth.streamSnapshot()
	frames, _, _ := conn.snapshot()
	if waitReadyCalls != 2 {
		t.Fatalf("expected cold and warm ready probes, got %d calls; streamCalls=%d streamRequests=%d frames=%d", waitReadyCalls, streamCalls, len(streamRequests), len(frames))
	}
	if len(waitReadyVoices) != 2 || waitReadyVoices[0] != tts.VoiceKeyGTTSKo || waitReadyVoices[1] != tts.VoiceKeyGTTSKo {
		t.Fatalf("expected cold and warm ready probes for %q, got %v", tts.VoiceKeyGTTSKo, waitReadyVoices)
	}
	if streamCalls != 2 || len(streamRequests) != 2 {
		t.Fatalf("expected two streaming synth calls, got %d %#v", streamCalls, streamRequests)
	}
	if len(frames) != 4+2*ttsPlaybackTerminalSilenceFrameCount {
		t.Fatalf("expected four opus frames plus terminal silence across two warm playbacks, got %d", len(frames))
	}
}

func TestTTSPlaybackManagerDiagnosticForceReconnectsWarmConnection(t *testing.T) {
	conn1 := &playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	conn2 := &playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	b, synth, adapter, currentConfig := newPlaybackTestBotWithConnection(t, conn1)
	b.config.TTSForceVoiceReconnect = true
	joins := []voiceConnection{conn1, conn2}
	adapter.joinFn = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (voiceConnection, error) {
		if len(joins) == 0 {
			return nil, fmt.Errorf("unexpected extra join")
		}
		joined := joins[0]
		joins = joins[1:]
		if joined == conn2 {
			b.onVoiceStateUpdate(&discordVoiceStateUpdate{
				VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: ""},
				BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1"},
			})
		}
		return joined, nil
	}
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		stream := append(
			buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")),
			buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...,
		)
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	job1 := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-diagnostic-reconnect-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "첫번째"}
	if err := manager.Enqueue(job1); err != nil {
		t.Fatalf("enqueue job1 returned error: %v", err)
	}
	awaitPlaybackFramesCount(t, conn1, 1)
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)

	job2 := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-diagnostic-reconnect-2", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "두번째"}
	if err := manager.Enqueue(job2); err != nil {
		t.Fatalf("enqueue job2 returned error: %v", err)
	}
	awaitPlaybackFramesCount(t, conn2, 1)
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)

	if got := adapter.joinCallCount(); got != 2 {
		t.Fatalf("expected cold join plus diagnostic reconnect join, got %d", got)
	}
	if got := conn1.disconnectCount(); got != 1 {
		t.Fatalf("expected warm connection to be disconnected before second playback, got %d", got)
	}
	if got := conn2.disconnectCount(); got != 0 {
		t.Fatalf("expected replacement connection to remain active, got %d disconnects", got)
	}
}

func TestTTSPlaybackManagerRestoresWarmConnectionWhenDiagnosticReconnectDisconnectFails(t *testing.T) {
	conn := &playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	b, synth, adapter, currentConfig := newPlaybackTestBotWithConnection(t, conn)
	b.config.TTSForceVoiceReconnect = true
	disconnectErr := stdErrors.New("diagnostic disconnect failed")
	conn.disconnectFn = func() error { return disconnectErr }
	joinCalls := 0
	adapter.joinFn = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (voiceConnection, error) {
		joinCalls++
		if joinCalls > 1 {
			return nil, fmt.Errorf("unexpected replacement join after failed diagnostic disconnect")
		}
		return conn, nil
	}
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		stream := append(
			buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")),
			buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...,
		)
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	job1 := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-diagnostic-reconnect-disconnect-failure-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "첫번째"}
	if err := manager.Enqueue(job1); err != nil {
		t.Fatalf("enqueue job1 returned error: %v", err)
	}
	awaitPlaybackFramesCount(t, conn, 1)
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)

	job2 := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-diagnostic-reconnect-disconnect-failure-2", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "두번째"}
	if err := manager.Enqueue(job2); err != nil {
		t.Fatalf("enqueue job2 returned error: %v", err)
	}

	awaitPlaybackDisconnectCount(t, conn, 2)
	awaitPlaybackSessionClear(t, manager, "guild-1")
	if got := adapter.joinCallCount(); got != 1 {
		t.Fatalf("expected only the initial join when diagnostic disconnect fails, got %d", got)
	}
}

func TestTTSPlaybackWarmReuseLogsVoiceConnectionMetadata(t *testing.T) {
	logs := captureBotLogs(t, func() {
		b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
		synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
			stream := append(
				buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")),
				buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...,
			)
			return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
		}

		manager := b.getTTSSessionManager()
		defer manager.Shutdown()
		job1 := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-warm-metadata-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "첫번째"}
		job2 := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-warm-metadata-2", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "두번째"}
		if err := manager.Enqueue(job1); err != nil {
			t.Fatalf("enqueue job1 returned error: %v", err)
		}
		awaitPlaybackFramesCount(t, conn, 1+ttsPlaybackTerminalSilenceFrameCount)
		awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
		if err := manager.Enqueue(job2); err != nil {
			t.Fatalf("enqueue job2 returned error: %v", err)
		}
		awaitPlaybackFramesCount(t, conn, 2+2*ttsPlaybackTerminalSilenceFrameCount)
		awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
	})

	completionLine := requirePlaybackLogLineForMessage(t, logs, "job-warm-metadata-2", `reason="playback_sender_completion"`)
	for _, want := range []string{
		`warm_voice_connection_reused="true"`,
		`voice_connection_generation="1"`,
		`diagnostic_voice_reconnect_before_attempt="false"`,
	} {
		if !strings.Contains(completionLine, want) {
			t.Fatalf("expected %q in warm reuse completion line %q", want, completionLine)
		}
	}
}

func TestTTSPlaybackDiagnosticReconnectLogsAttemptMetadata(t *testing.T) {
	logs := captureBotLogs(t, func() {
		conn1 := &playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
		conn2 := &playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
		b, synth, adapter, currentConfig := newPlaybackTestBotWithConnection(t, conn1)
		b.config.TTSForceVoiceReconnect = true
		joins := []voiceConnection{conn1, conn2}
		adapter.joinFn = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (voiceConnection, error) {
			if len(joins) == 0 {
				return nil, fmt.Errorf("unexpected extra join")
			}
			joined := joins[0]
			joins = joins[1:]
			if joined == conn2 {
				b.onVoiceStateUpdate(&discordVoiceStateUpdate{
					VoiceState:   &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: ""},
					BeforeUpdate: &discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1"},
				})
			}
			return joined, nil
		}
		synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
			stream := append(
				buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")),
				buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...,
			)
			return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
		}

		manager := b.getTTSSessionManager()
		defer manager.Shutdown()
		job1 := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-diagnostic-metadata-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "첫번째"}
		job2 := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-diagnostic-metadata-2", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "두번째"}
		if err := manager.Enqueue(job1); err != nil {
			t.Fatalf("enqueue job1 returned error: %v", err)
		}
		awaitPlaybackFramesCount(t, conn1, 1+ttsPlaybackTerminalSilenceFrameCount)
		awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
		if err := manager.Enqueue(job2); err != nil {
			t.Fatalf("enqueue job2 returned error: %v", err)
		}
		awaitPlaybackFramesCount(t, conn2, 1+ttsPlaybackTerminalSilenceFrameCount)
		awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
	})

	if !strings.Contains(logs, `reason="diagnostic_voice_reconnect"`) {
		t.Fatalf("expected explicit diagnostic reconnect event, got %q", logs)
	}
	completionLine := requirePlaybackLogLineForMessage(t, logs, "job-diagnostic-metadata-2", `reason="playback_sender_completion"`)
	for _, want := range []string{
		`diagnostic_voice_reconnect_before_attempt="true"`,
		`voice_connection_generation="2"`,
		`warm_voice_connection_reused="false"`,
	} {
		if !strings.Contains(completionLine, want) {
			t.Fatalf("expected %q in diagnostic reconnect completion line %q", want, completionLine)
		}
	}
}

func requirePlaybackLogLineForMessage(t *testing.T, logs, messageID string, requiredFragments ...string) string {
	t.Helper()
	for _, line := range strings.Split(logs, "\n") {
		if !strings.Contains(line, `message_id="`+messageID+`"`) {
			continue
		}
		matched := true
		for _, fragment := range requiredFragments {
			if !strings.Contains(line, fragment) {
				matched = false
				break
			}
		}
		if matched {
			return line
		}
	}
	t.Fatalf("expected playback log line for message %q with fragments %v in logs %q", messageID, requiredFragments, logs)
	return ""
}

func TestTTSPlaybackManagerIdleDisconnect(t *testing.T) {
	b, _, _, conn, currentConfig := newPlaybackTestBot(t)
	b.config.TTSPlaybackIdleTimeout = 20 * time.Millisecond
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return append(buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), buildTestOggPage(1, 1, 0, []byte{2}, []byte{0x04, 0x05})...), nil
	}
	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-idle", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")
	if conn.disconnectCount() == 0 {
		t.Fatal("expected idle timeout to disconnect the voice connection")
	}
}

func TestTTSPlaybackManagerDropsWhenSelectedBotIsNotSelf(t *testing.T) {
	TestRunTTSPlaybackJobDropsWhenSelectedBotIsExternalBeforeConnect(t)
}

func TestRunTTSPlaybackJobSkipsOggOpusHeaderPacketsBeforeSending(t *testing.T) {
	b, synth, _, _, _ := newPlaybackTestBot(t)
	synth.audio = []byte("ignored")
	synth.contentType = "audio/ogg"
	b.parseTTSOpusPacketsFn = func(ogg []byte) ([][]byte, error) {
		headPacket := []byte("OpusHead")
		tagPacket := []byte("OpusTags")
		audioPacket1 := []byte{0x01, 0x02, 0x03}
		audioPacket2 := []byte{0x04, 0x05}
		return [][]byte{
			headPacket,
			tagPacket,
			audioPacket1,
			audioPacket2,
		}, nil
	}
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, NormalizedText: "안녕하세요"}
	prepared, err := b.prepareBufferedTTSPlaybackWithRequest(
		context.Background(),
		synth,
		cloneTTSIngressJob(job),
		tts.SynthesizeRequest{Text: job.NormalizedText, VoiceKey: tts.VoiceKeyEdgeFemale, Speed: 1.0, GuildID: job.GuildID, MessageID: job.MessageID, JobID: "guild-1:job-1", AcceptOgg: true},
	)
	if err != nil {
		t.Fatalf("prepareBufferedTTSPlaybackWithRequest returned error: %v", err)
	}

	waitReadyCalls, _, synthCalls, _ := synth.snapshot()
	if waitReadyCalls != 0 || synthCalls != 1 {
		t.Fatalf("expected no ready checks and one synth call, got %d/%d", waitReadyCalls, synthCalls)
	}
	assertLastSynthVoiceKey(t, synth, tts.VoiceKeyEdgeFemale)
	if prepared == nil {
		t.Fatal("expected prepared playback")
	}
	if len(prepared.audioPackets) != 2 {
		t.Fatalf("expected only two real opus frames, got %d", len(prepared.audioPackets))
	}
	if string(prepared.audioPackets[0]) != string([]byte{0x01, 0x02, 0x03}) || string(prepared.audioPackets[1]) != string([]byte{0x04, 0x05}) {
		t.Fatalf("unexpected prepared frames: %#v", prepared.audioPackets)
	}
	_, _, _, requests := synth.snapshot()
	if len(requests) != 1 || !requests[0].AcceptOgg {
		t.Fatalf("expected first synth request to opt into ogg fast path, got %#v", requests)
	}
}

func TestRunTTSPlaybackJobRejectsHeaderOnlyOggOpusPackets(t *testing.T) {
	b, synth, _, _, _ := newPlaybackTestBot(t)
	synth.audio = []byte("ignored")
	synth.contentType = "audio/ogg"
	b.parseTTSOpusPacketsFn = func(ogg []byte) ([][]byte, error) {
		return [][]byte{
			[]byte("OpusHead"),
			[]byte("OpusTags"),
		}, nil
	}
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-header-only", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, NormalizedText: "안녕하세요"}
	_, err := b.prepareBufferedTTSPlaybackWithRequest(
		context.Background(),
		synth,
		cloneTTSIngressJob(job),
		tts.SynthesizeRequest{Text: job.NormalizedText, VoiceKey: tts.VoiceKeyEdgeFemale, Speed: 1.0, GuildID: job.GuildID, MessageID: job.MessageID, JobID: "guild-1:job-header-only", AcceptOgg: true},
	)
	if !stdErrors.Is(err, errTTSPlaybackNoPackets) {
		t.Fatalf("expected header-only ogg fast path to fail with no packets, got %v", err)
	}

	waitReadyCalls, _, synthCalls, _ := synth.snapshot()
	if waitReadyCalls != 0 || synthCalls != 1 {
		t.Fatalf("expected no ready checks and one synth call, got %d/%d", waitReadyCalls, synthCalls)
	}
	assertLastSynthVoiceKey(t, synth, tts.VoiceKeyEdgeFemale)
}

func TestTTSPlaybackConsumesOggOpusFastPath(t *testing.T) {
	b, synth, _, _, _ := newPlaybackTestBot(t)
	synth.audio = []byte("OggS-fast-path")
	synth.contentType = "audio/ogg"
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		t.Fatal("encodeTTSAudio should be bypassed for valid ogg fast path")
		return nil, nil
	}
	b.parseTTSOpusPacketsFn = func(ogg []byte) ([][]byte, error) {
		if !bytes.Equal(ogg, []byte("OggS-fast-path")) {
			t.Fatalf("expected parser to receive sidecar ogg bytes, got %q", string(ogg))
		}
		return [][]byte{
			[]byte("OpusHead"),
			{0x01, 0x02},
			{0x03, 0x04},
		}, nil
	}
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-fast-path", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, NormalizedText: "안녕하세요"}
	prepared, err := b.prepareBufferedTTSPlaybackWithRequest(
		context.Background(),
		synth,
		cloneTTSIngressJob(job),
		tts.SynthesizeRequest{Text: job.NormalizedText, VoiceKey: tts.VoiceKeyEdgeFemale, Speed: 1.0, GuildID: job.GuildID, MessageID: job.MessageID, JobID: "guild-1:job-fast-path", AcceptOgg: true},
	)
	if err != nil {
		t.Fatalf("prepareBufferedTTSPlaybackWithRequest returned error: %v", err)
	}
	if prepared == nil || len(prepared.audioPackets) != 2 {
		t.Fatalf("expected two prepared audio frames, got %#v", prepared)
	}
	_, _, _, requests := synth.snapshot()
	if len(requests) != 1 || !requests[0].AcceptOgg {
		t.Fatalf("expected a single ogg-preferred synth request, got %#v", requests)
	}
}

func TestTTSPlaybackRejectsMalformedOggOpusFastPath(t *testing.T) {
	b, synth, _, _, _ := newPlaybackTestBot(t)
	synth.responses = []tts.SynthesizeResponse{
		{Audio: []byte("broken-ogg"), ContentType: "audio/ogg"},
		{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"},
	}
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		if !bytes.Equal(wav, []byte("RIFF....WAVE")) {
			t.Fatalf("expected wav fallback bytes, got %q", string(wav))
		}
		return []byte("encoded-wav"), nil
	}
	parseCalls := 0
	b.parseTTSOpusPacketsFn = func(ogg []byte) ([][]byte, error) {
		parseCalls++
		switch parseCalls {
		case 1:
			if !bytes.Equal(ogg, []byte("broken-ogg")) {
				t.Fatalf("expected first parse to receive broken ogg bytes, got %q", string(ogg))
			}
			return nil, stdErrors.New("invalid ogg")
		case 2:
			if !bytes.Equal(ogg, []byte("encoded-wav")) {
				t.Fatalf("expected second parse to receive encoded wav fallback, got %q", string(ogg))
			}
			return [][]byte{
				[]byte("OpusHead"),
				{0x01, 0x02, 0x03},
			}, nil
		default:
			t.Fatalf("unexpected parse call %d", parseCalls)
			return nil, nil
		}
	}
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-fast-path-fallback", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, NormalizedText: "안녕하세요"}
	prepared, err := b.prepareBufferedTTSPlaybackWithRequest(
		context.Background(),
		synth,
		cloneTTSIngressJob(job),
		tts.SynthesizeRequest{Text: job.NormalizedText, VoiceKey: tts.VoiceKeyEdgeFemale, Speed: 1.0, GuildID: job.GuildID, MessageID: job.MessageID, JobID: "guild-1:job-fast-path-fallback", AcceptOgg: true},
	)
	if err != nil {
		t.Fatalf("prepareBufferedTTSPlaybackWithRequest returned error: %v", err)
	}
	if prepared == nil || len(prepared.audioPackets) != 1 {
		t.Fatalf("expected one fallback audio frame, got %#v", prepared)
	}
	_, _, synthCalls, requests := synth.snapshot()
	if synthCalls != 2 {
		t.Fatalf("expected malformed ogg to trigger one bounded wav fallback request, got %d synth calls", synthCalls)
	}
	if len(requests) != 2 || !requests[0].AcceptOgg || requests[1].AcceptOgg {
		t.Fatalf("expected ogg request then wav fallback request, got %#v", requests)
	}
}

func TestTTSPlaybackUsesStreamingOnlyForAllowlistedVoice(t *testing.T) {
	t.Run("gtts uses stream", func(t *testing.T) {
		b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
		synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
			return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...))), ContentType: "audio/ogg"}, nil
		}

		manager := b.getTTSSessionManager()
		defer manager.Shutdown()
		if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-allowlist", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
			t.Fatalf("enqueue returned error: %v", err)
		}
		awaitPlaybackFramesCount(t, conn, 1)

		streamCalls, streamRequests := synth.streamSnapshot()
		if streamCalls != 1 || len(streamRequests) != 1 {
			t.Fatalf("expected one streaming request, got %d %#v", streamCalls, streamRequests)
		}
		_, _, synthCalls, _ := synth.snapshot()
		if synthCalls != 0 {
			t.Fatalf("expected buffered synth path to stay unused, got %d calls", synthCalls)
		}
		if adapter.joinCallCount() != 1 {
			t.Fatalf("expected one voice join, got %d", adapter.joinCallCount())
		}
		awaitPlaybackFramesCount(t, conn, 1)
		frames, _, _ := conn.snapshot()
		if len(frames) != 1 {
			t.Fatalf("expected one streamed audio frame, got %d", len(frames))
		}
	})

	for _, tc := range []struct {
		name     string
		voiceKey string
	}{
		{name: "edge female uses synth", voiceKey: tts.VoiceKeyEdgeFemale},
		{name: "edge male uses synth", voiceKey: tts.VoiceKeyEdgeMale},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
			if canStreamTTSVoice(tc.voiceKey) {
				synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
					return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...))), ContentType: "audio/ogg"}, nil
				}
			} else {
				synth.responses = []tts.SynthesizeResponse{{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"}}
				b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
					if !bytes.Equal(wav, []byte("RIFF....WAVE")) {
						t.Fatalf("expected buffered wav bytes, got %q", string(wav))
					}
					return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
				}
			}

			manager := b.getTTSSessionManager()
			defer manager.Shutdown()
			if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-" + tc.voiceKey, AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tc.voiceKey, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
				t.Fatalf("enqueue returned error: %v", err)
			}
			awaitPlaybackFramesCount(t, conn, 1)

			streamCalls, streamRequests := synth.streamSnapshot()
			_, _, synthCalls, _ := synth.snapshot()
			if canStreamTTSVoice(tc.voiceKey) {
				if streamCalls != 1 || len(streamRequests) != 1 {
					t.Fatalf("expected one streaming request, got %d %#v", streamCalls, streamRequests)
				}
				if synthCalls != 0 {
					t.Fatalf("expected buffered synth path to stay unused, got %d calls", synthCalls)
				}
			} else {
				if streamCalls != 0 || len(streamRequests) != 0 {
					t.Fatalf("expected no streaming request, got %d %#v", streamCalls, streamRequests)
				}
				if synthCalls != 1 {
					t.Fatalf("expected one buffered synth call, got %d", synthCalls)
				}
			}
			if adapter.joinCallCount() != 1 {
				t.Fatalf("expected one voice join, got %d", adapter.joinCallCount())
			}
			frames, _, _ := conn.snapshot()
			if len(frames) != 1 {
				t.Fatalf("expected one audio frame, got %d", len(frames))
			}
		})
	}
}

func TestTTSPlaybackEdgeUsesBufferedPath(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		if !bytes.Equal(wav, []byte("RIFF....WAVE")) {
			t.Fatalf("expected buffered wav bytes, got %q", string(wav))
		}
		return append(buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), buildTestOggPage(1, 1, 0, []byte{2}, []byte{0x04, 0x05})...), nil
	}
	synth.responses = []tts.SynthesizeResponse{{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"}}

	manager := b.getTTSSessionManager()
	defer manager.Shutdown()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-edge-buffered", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackFramesCount(t, conn, 2)

	streamCalls, streamRequests := synth.streamSnapshot()
	if streamCalls != 0 || len(streamRequests) != 0 {
		t.Fatalf("expected no streaming synth request, got %d %#v", streamCalls, streamRequests)
	}
	_, _, synthCalls, requests := synth.snapshot()
	if synthCalls != 1 || len(requests) != 1 || requests[0].AcceptOgg {
		t.Fatalf("expected one buffered synth request for edge, got %d %#v", synthCalls, requests)
	}
	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected one voice join, got %d", adapter.joinCallCount())
	}
}

func TestTTSSessionManagerAllowsLookaheadForBufferedEdgeVoice(t *testing.T) {
	b, synth, _, _, _ := newPlaybackTestBot(t)
	manager := b.getTTSSessionManager()
	defer manager.Shutdown()

	playingJob := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-current", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo}
	edgeJob := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-edge-next", AuthorID: "author-2", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, NormalizedText: "다음"}
	manager.sessions = map[string]*guildTTSSession{
		"guild-1": {
			guildID:    "guild-1",
			ctx:        context.Background(),
			wakeCh:     make(chan struct{}, 1),
			queue:      []*ttsIngressJob{cloneTTSIngressJob(edgeJob)},
			currentJob: cloneTTSIngressJob(playingJob),
			state:      ttsSessionStatePlaying,
		},
	}
	synth.responses = []tts.SynthesizeResponse{{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"}}
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}

	manager.startBufferedLookahead("guild-1", playingJob)
	time.Sleep(20 * time.Millisecond)

	if manager.sessions["guild-1"].lookahead == nil {
		t.Fatal("expected buffered edge voice to prepare lookahead")
	}
	_, _, synthCalls, requests := synth.snapshot()
	if synthCalls != 1 || len(requests) != 1 {
		t.Fatalf("expected one buffered synth lookahead for buffered edge voice, got %d %#v", synthCalls, requests)
	}
	if requests[0].VoiceKey != tts.VoiceKeyEdgeFemale || requests[0].AcceptOgg {
		t.Fatalf("expected buffered lookahead synth request for %q with wav, got %#v", tts.VoiceKeyEdgeFemale, requests)
	}
}

func TestTTSSessionManagerAllowsLookaheadForStreamingGTTSVoice(t *testing.T) {
	b, synth, _, _, _ := newPlaybackTestBot(t)
	manager := b.getTTSSessionManager()
	defer manager.Shutdown()

	playingJob := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-current", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo}
	nextJob := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-gtts-next", AuthorID: "author-2", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, NormalizedText: "다음"}
	manager.sessions = map[string]*guildTTSSession{
		"guild-1": {
			guildID:    "guild-1",
			ctx:        context.Background(),
			wakeCh:     make(chan struct{}, 1),
			queue:      []*ttsIngressJob{cloneTTSIngressJob(nextJob)},
			currentJob: cloneTTSIngressJob(playingJob),
			state:      ttsSessionStatePlaying,
		},
	}
	synth.responses = []tts.SynthesizeResponse{{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"}}
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}

	manager.startBufferedLookahead("guild-1", playingJob)
	time.Sleep(20 * time.Millisecond)

	if manager.sessions["guild-1"].lookahead == nil {
		t.Fatal("expected streaming gTTS voice to prepare lookahead")
	}
	_, _, synthCalls, requests := synth.snapshot()
	if synthCalls != 1 || len(requests) != 1 {
		t.Fatalf("expected one buffered synth lookahead for streaming gTTS voice, got %d %#v", synthCalls, requests)
	}
	if requests[0].VoiceKey != tts.VoiceKeyGTTSKo || requests[0].AcceptOgg {
		t.Fatalf("expected buffered lookahead synth request for %q with wav, got %#v", tts.VoiceKeyGTTSKo, requests)
	}
}

func TestQueuedGTTSPlaybackConsumesBufferedLookaheadBeforeStreaming(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	setTTSPlaybackFrameWaitForTest(t, func(ctx context.Context, delay time.Duration) error { return nil })
	setTTSPlaybackSpeakingBoundaryWaitForTest(t, func(ctx context.Context, delay time.Duration) error { return nil })
	streamAudio := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		if req.MessageID != "job-gtts-1" {
			return nil, fmt.Errorf("unexpected streaming request for %s", req.MessageID)
		}
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(streamAudio)), ContentType: "audio/ogg"}, nil
	}
	synth.responses = []tts.SynthesizeResponse{{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"}}
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x04, 0x05, 0x06}), nil
	}

	manager := b.getTTSSessionManager()
	defer manager.Shutdown()
	for _, messageID := range []string{"job-gtts-1", "job-gtts-2"} {
		if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: messageID, AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
			t.Fatalf("enqueue %s returned error: %v", messageID, err)
		}
	}
	awaitPlaybackFramesCount(t, conn, 2)

	streamCalls, streamRequests := synth.streamSnapshot()
	if streamCalls != 1 || len(streamRequests) != 1 || streamRequests[0].MessageID != "job-gtts-1" {
		t.Fatalf("expected only the first job to use streaming synthesis, got %d %#v", streamCalls, streamRequests)
	}
	_, _, synthCalls, requests := synth.snapshot()
	if synthCalls != 1 || len(requests) != 1 || requests[0].MessageID != "job-gtts-2" {
		t.Fatalf("expected queued second job to use buffered lookahead, got %d %#v", synthCalls, requests)
	}
}

func TestApplyPreparedPlaybackMetricsCopiesSidecarProbeFields(t *testing.T) {
	job := &ttsIngressJob{}
	preparedJob := &ttsIngressJob{
		SynthMS:                       10,
		SidecarTranscodeMS:            11,
		SidecarFirstAudibleMS:         80,
		SidecarInitialLowEnergyFrames: 4,
		EncodeMS:                      12,
		PacketParseMS:                 13,
	}

	applyPreparedPlaybackMetrics(job, preparedJob)

	if job.SynthMS != 10 || job.SidecarTranscodeMS != 11 || job.EncodeMS != 12 || job.PacketParseMS != 13 {
		t.Fatalf("unexpected copied prepared playback metrics: %+v", job)
	}
	if job.SidecarFirstAudibleMS != 80 {
		t.Fatalf("expected sidecar first audible ms 80, got %d", job.SidecarFirstAudibleMS)
	}
	if job.SidecarInitialLowEnergyFrames != 4 {
		t.Fatalf("expected sidecar initial low-energy frames 4, got %d", job.SidecarInitialLowEnergyFrames)
	}
}

func TestTTSPlaybackStreamingSendsFirstPacketBeforeStreamCompletes(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	firstPage := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{8}, []byte("OpusTags"))...)
	firstAudioPage := buildTestOggPage(1, 2, 0, []byte{3}, []byte{0x01, 0x02, 0x03})
	lastAudioPage := buildTestOggPage(1, 3, 0, []byte{2}, []byte{0x04, 0x05})
	streamCompletedAt := make(chan time.Time, 1)
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		body := newScriptedStreamBody(
			streamChunk{data: firstPage},
			streamChunk{data: firstAudioPage},
			streamChunk{delay: 40 * time.Millisecond, data: lastAudioPage},
		)
		body.onEOF = func() { streamCompletedAt <- time.Now() }
		return &tts.SynthesizeStreamResponse{Body: body, ContentType: "audio/ogg"}, nil
	}
	firstFrameAt := make(chan time.Time, 1)
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		conn.mu.Lock()
		conn.frames = append(conn.frames, append([]byte(nil), frame...))
		conn.mu.Unlock()
		select {
		case firstFrameAt <- time.Now():
		default:
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	defer manager.Shutdown()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-first-packet", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackFramesCount(t, conn, 2)

	var firstAt time.Time
	select {
	case firstAt = <-firstFrameAt:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first streamed frame")
	}
	var completedAt time.Time
	select {
	case completedAt = <-streamCompletedAt:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for stream completion")
	}
	if !firstAt.Before(completedAt) {
		t.Fatalf("expected first frame at %s before stream completion %s", firstAt, completedAt)
	}
	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected one voice join, got %d", adapter.joinCallCount())
	}
}

func TestTTSPlaybackStreamingCancellationClosesBody(t *testing.T) {
	b, synth, _, _, currentConfig := newPlaybackTestBot(t)
	b.config.TTSSynthTimeout = time.Minute
	closed := make(chan struct{})
	readEntered := make(chan struct{})
	blocking := &blockingStreamBody{closed: closed, readEntered: readEntered}
	t.Cleanup(func() { _ = blocking.Close() })
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		return &tts.SynthesizeStreamResponse{Body: blocking, ContentType: "audio/ogg"}, nil
	}

	manager := b.getTTSSessionManager()
	defer manager.Shutdown()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-cancel", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	requireSignal(t, readEntered, "stream body read before shutdown")
	manager.Shutdown()
	awaitPlaybackSessionClear(t, manager, "guild-1")
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("expected stream body to close on manager shutdown")
	}
}

func TestTTSPlaybackStreamingVoiceDisconnectClosesBody(t *testing.T) {
	b, synth, _, _, currentConfig := newPlaybackTestBot(t)
	b.config.TTSSynthTimeout = time.Minute
	closed := make(chan struct{})
	readEntered := make(chan struct{})
	blocking := &blockingStreamBody{closed: closed, readEntered: readEntered}
	t.Cleanup(func() { _ = blocking.Close() })
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		return &tts.SynthesizeStreamResponse{Body: blocking, ContentType: "audio/ogg"}, nil
	}

	manager := b.getTTSSessionManager()
	defer manager.Shutdown()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-disconnect", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	requireSignal(t, readEntered, "stream body read before guild cancellation")
	manager.CancelGuild("guild-1")
	awaitPlaybackSessionClear(t, manager, "guild-1")
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("expected stream body to close on voice-session cancel")
	}
}

func TestTTSPlaybackStreamingIdleReadTimeoutFallsBackBeforeFirstPacket(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	b.config.TTSSynthTimeout = 20 * time.Millisecond
	closed := make(chan struct{}, 1)
	blocking := &blockingStreamBody{closed: closed}
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		return &tts.SynthesizeStreamResponse{Body: blocking, ContentType: "audio/ogg"}, nil
	}
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		if !bytes.Equal(wav, []byte("RIFF....WAVE")) {
			t.Fatalf("expected fallback wav bytes, got %q", string(wav))
		}
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}
	synth.responses = []tts.SynthesizeResponse{{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"}}

	manager := b.getTTSSessionManager()
	defer manager.Shutdown()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-idle-timeout", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("expected idle timeout to close stalled stream body")
	}
	deadline := time.Now().Add(time.Second)
	var streamCalls int
	var synthCalls int
	var requests []tts.SynthesizeRequest
	var frames [][]byte
	for time.Now().Before(deadline) {
		streamCalls, _ = synth.streamSnapshot()
		_, _, synthCalls, requests = synth.snapshot()
		frames, _, _ = conn.snapshot()
		if streamCalls == 1 && synthCalls == 1 && len(requests) == 1 && len(frames) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if streamCalls != 1 {
		t.Fatalf("expected one streaming attempt before fallback, got %d", streamCalls)
	}
	if synthCalls != 1 || len(requests) != 1 || requests[0].AcceptOgg {
		t.Fatalf("expected one buffered wav fallback request after idle timeout, got %d %#v", synthCalls, requests)
	}
	if len(frames) != 1 {
		t.Fatalf("expected one fallback frame after idle timeout, got %d", len(frames))
	}
}

func TestTTSPlaybackStreamingIdleReadTimeoutBeforeFirstPacketIgnoresLateBytesAndFallsBack(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	b.config.TTSSynthTimeout = 20 * time.Millisecond
	closed := make(chan struct{}, 1)
	blocking := &lateBytesAfterCloseStreamBody{closed: closed}
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		return &tts.SynthesizeStreamResponse{Body: blocking, ContentType: "audio/ogg"}, nil
	}
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		if !bytes.Equal(wav, []byte("RIFF....WAVE")) {
			t.Fatalf("expected fallback wav bytes, got %q", string(wav))
		}
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}
	synth.responses = []tts.SynthesizeResponse{{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"}}

	manager := b.getTTSSessionManager()
	defer manager.Shutdown()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-idle-timeout-late-bytes", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("expected idle timeout to close stalled stream body before accepting late bytes")
	}
	deadline := time.Now().Add(time.Second)
	var streamCalls int
	var synthCalls int
	var requests []tts.SynthesizeRequest
	var frames [][]byte
	for time.Now().Before(deadline) {
		streamCalls, _ = synth.streamSnapshot()
		_, _, synthCalls, requests = synth.snapshot()
		frames, _, _ = conn.snapshot()
		if streamCalls == 1 && synthCalls == 1 && len(requests) == 1 && len(frames) == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if streamCalls != 1 {
		t.Fatalf("expected one streaming attempt before fallback, got %d", streamCalls)
	}
	if synthCalls != 1 || len(requests) != 1 || requests[0].AcceptOgg {
		t.Fatalf("expected one buffered wav fallback request after late bytes, got %d %#v", synthCalls, requests)
	}
	if len(frames) != 1 {
		t.Fatalf("expected one fallback frame after late-byte timeout path, got %d", len(frames))
	}
	if !bytes.Equal(frames[0], []byte{0x01, 0x02, 0x03}) {
		t.Fatalf("expected fallback frame to win after idle timeout, got %x", frames[0])
	}
}

func TestTTSPlaybackStreamingIdleReadTimeoutAfterFirstPacketDropsOnlyThatJob(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	b.config.TTSSynthTimeout = 20 * time.Millisecond
	closed := make(chan struct{}, 1)
	blocking := &blockingAfterFirstPacketStreamBody{closed: closed}
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		return &tts.SynthesizeStreamResponse{Body: blocking, ContentType: "audio/ogg"}, nil
	}

	manager := b.getTTSSessionManager()
	defer manager.Shutdown()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-midstream-idle-timeout", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitTTSSessionKeptAfterJobDrop(t, manager, "guild-1", ttsSessionStateConnected)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("expected idle timeout to close stalled post-packet stream body")
	}
	streamCalls, _ := synth.streamSnapshot()
	_, _, synthCalls, _ := synth.snapshot()
	if streamCalls != 1 || synthCalls != 0 {
		t.Fatalf("expected post-packet idle timeout to avoid buffered fallback, got stream=%d synth=%d", streamCalls, synthCalls)
	}
	frames, _, _ := conn.snapshot()
	if len(frames) != 1 {
		t.Fatalf("expected one streamed frame before idle timeout, got %d", len(frames))
	}
}

func TestTTSPlaybackStreamingSetupTimeoutFallsBackOnce(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	synth.streamErr = fmt.Errorf("send tts synth stream request: %w", context.DeadlineExceeded)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		if !bytes.Equal(wav, []byte("RIFF....WAVE")) {
			t.Fatalf("expected fallback wav bytes, got %q", string(wav))
		}
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}
	synth.responses = []tts.SynthesizeResponse{{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"}}

	manager := b.getTTSSessionManager()
	defer manager.Shutdown()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-timeout-fallback", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackFramesCount(t, conn, 1)

	streamCalls, _ := synth.streamSnapshot()
	_, _, synthCalls, requests := synth.snapshot()
	if streamCalls != 1 {
		t.Fatalf("expected one streaming attempt, got %d", streamCalls)
	}
	if synthCalls != 1 || len(requests) != 1 || requests[0].AcceptOgg {
		t.Fatalf("expected one buffered wav fallback request after setup timeout, got %d %#v", synthCalls, requests)
	}
	frames, _, _ := conn.snapshot()
	if len(frames) != 1 {
		t.Fatalf("expected one fallback frame after stream setup timeout, got %d", len(frames))
	}
}

func TestTTSPlaybackStreamingParseFailureFallbackBoundary(t *testing.T) {
	streamFrame := []byte{0x01, 0x02, 0x03}
	fallbackFrame := []byte{0x04, 0x05, 0x06}

	for _, tc := range []struct {
		name       string
		afterAudio bool
		truncated  bool
		parseError string
	}{
		{name: "malformed_before_audio"},
		{name: "truncated_before_audio", truncated: true},
		{name: "malformed_after_audio", afterAudio: true, parseError: "invalid ogg capture pattern"},
		{name: "truncated_after_audio", afterAudio: true, truncated: true, parseError: "truncated ogg packet data"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
			b.currentTTSTargetVoiceChannelIDFn = func(string) string { return "voice-1" }
			setTTSPlaybackFrameWaitForTest(t, func(context.Context, time.Duration) error { return nil })

			parts := []streamChunk{{data: buildTestOggPage(1, 0, 2, []byte{8}, []byte("OpusHead"))}}
			if tc.afterAudio {
				parts = append(parts, streamChunk{data: buildTestOggPage(1, 1, 0, []byte{3}, streamFrame)})
			}
			tail := buildTestOggPage(1, uint32(len(parts)), 0, []byte{3}, []byte{0x07, 0x08, 0x09})
			if tc.truncated {
				tail = tail[:len(tail)-1] // A missing payload byte is only an error at EOF.
			} else {
				tail[0] = 'X' // A bad capture pattern is an error as soon as Feed sees it.
			}
			// Keep the good frame, when present, in an earlier read than the corrupt bytes.
			body := newScriptedStreamBody(append(parts, streamChunk{data: tail})...)
			framesAtEOF := make(chan [][]byte, 1)
			body.onEOF = func() {
				frames, _, _ := conn.snapshot()
				select {
				case framesAtEOF <- frames:
				default:
				}
			}
			synth.streamResponseFn = func(context.Context, tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
				return &tts.SynthesizeStreamResponse{Body: body, ContentType: "audio/ogg"}, nil
			}
			fallbackWAV := []byte("RIFF....WAVE")
			synth.responses = []tts.SynthesizeResponse{{Audio: fallbackWAV, ContentType: "audio/wav"}}
			encodeCalls := 0
			b.encodeTTSAudioFn = func(_ context.Context, wav []byte) ([]byte, error) {
				encodeCalls++
				if !bytes.Equal(wav, fallbackWAV) {
					t.Fatalf("fallback WAV bytes = %q, want %q", wav, fallbackWAV)
				}
				return buildTestOggPage(1, 0, 0, []byte{3}, fallbackFrame), nil
			}

			job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-parse-failure", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
			err := b.runTTSPlaybackJob(context.Background(), &ttsSessionPlaybackControl{}, job)

			wantBuffered := 1
			wantFrame := fallbackFrame
			if tc.afterAudio {
				wantBuffered = 0
				wantFrame = streamFrame
				if !stdErrors.Is(err, errTTSPlaybackPacketReadFailed) || !strings.Contains(err.Error(), tc.parseError) {
					t.Fatalf("playback error = %v, want packet-read failure wrapping %q", err, tc.parseError)
				}
			} else if err != nil {
				t.Fatalf("playback with buffered fallback returned error: %v", err)
			}

			select {
			case frames := <-framesAtEOF:
				if !tc.truncated {
					t.Error("malformed page should fail before EOF")
				} else if tc.afterAudio && (len(frames) != 1 || !bytes.Equal(frames[0], streamFrame)) {
					t.Errorf("frames at truncated EOF = %x, want only %x already sent", frames, streamFrame)
				}
			default:
				if tc.truncated {
					t.Error("truncated page should be read through EOF")
				}
			}
			body.mu.Lock()
			closed := body.closed
			body.mu.Unlock()
			if !closed {
				t.Error("playback returned without closing the stream body")
			}
			streamCalls, streamRequests := synth.streamSnapshot()
			if streamCalls != 1 || len(streamRequests) != 1 || !streamRequests[0].AcceptOgg || streamRequests[0].VoiceKey != job.VoiceKey {
				t.Fatalf("stream attempts = %d, requests = %+v; want one fast-Ogg request for %q", streamCalls, streamRequests, job.VoiceKey)
			}
			_, _, bufferedCalls, bufferedRequests := synth.snapshot()
			if bufferedCalls != wantBuffered || len(bufferedRequests) != wantBuffered || encodeCalls != wantBuffered {
				t.Fatalf("buffered synth attempts = %d, requests = %+v, encodes = %d; want %d of each", bufferedCalls, bufferedRequests, encodeCalls, wantBuffered)
			}
			if wantBuffered == 1 && (bufferedRequests[0].AcceptOgg || bufferedRequests[0].VoiceKey != job.VoiceKey) {
				t.Fatalf("buffered request = %+v; want fast Ogg disabled and voice %q retained", bufferedRequests[0], job.VoiceKey)
			}
			frames, _, _ := conn.snapshot()
			audioFrames := slices.DeleteFunc(frames, func(frame []byte) bool {
				return bytes.Equal(frame, []byte{0xF8, 0xFF, 0xFE}) // Terminal silence isn't replayed audio.
			})
			if len(audioFrames) != 1 || !bytes.Equal(audioFrames[0], wantFrame) {
				t.Fatalf("sent audio frames = %x, want only %x", audioFrames, wantFrame)
			}
		})
	}
}

func TestRunTTSPlaybackJobDropsWhenSelectedBotIsExternalBeforeConnect(t *testing.T) {
	b, synth, adapter, _, currentConfig := newPlaybackTestBot(t)
	external := "external-bot"
	currentConfig.ExternalBotUserID = &external

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"})
	if !stdErrors.Is(err, errTTSJobStale) {
		t.Fatalf("expected stale self-mode rejection, got %v", err)
	}

	waitReadyCalls, _, synthCalls, _ := synth.snapshot()
	if waitReadyCalls != 0 || synthCalls != 0 {
		t.Fatalf("expected no sidecar calls, got %d ready / %d synth", waitReadyCalls, synthCalls)
	}
	if adapter.joinCallCount() != 0 {
		t.Fatalf("expected no voice join, got %d", adapter.joinCallCount())
	}
}

func TestRunTTSPlaybackJobKeepsSessionConnectedAfterFFmpegFailure(t *testing.T) {
	b, _, adapter, conn, currentConfig := newPlaybackTestBot(t)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return nil, stdErrors.New("ffmpeg exploded")
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitTTSSessionKeptAfterJobDrop(t, manager, "guild-1", ttsSessionStateConnected)

	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected join before ffmpeg failure, got %d", adapter.joinCallCount())
	}
	if conn.disconnectCount() != 0 {
		t.Fatalf("expected job-scoped ffmpeg failure to keep the voice connection, got %d disconnects", conn.disconnectCount())
	}
}

func TestRunTTSPlaybackJobClearsSessionWhenFirstPacketSendTimesOut(t *testing.T) {
	conn := &playbackInternalSpeakingConnection{playbackVoiceConnection: playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}}
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		<-ctx.Done()
		return ctx.Err()
	}
	setTTSPlaybackFirstSendTimeoutForTest(t, 50*time.Millisecond)
	b, _, _, currentConfig := newPlaybackTestBotWithConnection(t, conn)
	b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}
	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-send-timeout", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")

	frames, speakingStates, disconnectCalls := conn.snapshot()
	if disconnectCalls != 1 {
		t.Fatalf("expected disconnect on terminal send timeout, got %d", disconnectCalls)
	}
	if len(frames) != 0 {
		t.Fatalf("expected timed out first send to avoid enqueuing frames, got %d", len(frames))
	}
	if len(speakingStates) != 0 {
		t.Fatalf("expected no explicit speaking toggles for internal-speaking connection, got %v", speakingStates)
	}
}

func TestRunTTSPlaybackJobWaitsForPendingOpusFramesBeforeCompletion(t *testing.T) {
	b, _, _, conn, currentConfig := newPlaybackTestBot(t)
	b.currentTTSTargetVoiceChannelIDFn = func(guildID string) string { return "voice-1" }
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return append(
			buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}),
			buildTestOggPage(1, 1, 0, []byte{2}, []byte{0x04, 0x05})...,
		), nil
	}

	var pendingMu sync.Mutex
	pendingFrames := 0
	transportDrainedAt := time.Time{}
	conn.pendingFramesFn = func() int {
		pendingMu.Lock()
		defer pendingMu.Unlock()
		return pendingFrames
	}
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		conn.mu.Lock()
		conn.frames = append(conn.frames, append([]byte(nil), frame...))
		conn.mu.Unlock()

		pendingMu.Lock()
		pendingFrames++
		pendingMu.Unlock()
		time.AfterFunc(90*time.Millisecond, func() {
			pendingMu.Lock()
			defer pendingMu.Unlock()
			pendingFrames--
			if pendingFrames == 0 {
				transportDrainedAt = time.Now()
			}
		})
		return nil
	}

	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-drain", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
	if err := b.runTTSPlaybackJob(context.Background(), &ttsSessionPlaybackControl{}, job); err != nil {
		t.Fatalf("runTTSPlaybackJob returned error: %v", err)
	}
	completedAt := time.Now()
	pendingMu.Lock()
	drainedAt := transportDrainedAt
	pendingMu.Unlock()
	if drainedAt.IsZero() {
		t.Fatal("expected transport drain timestamp to be recorded")
	}
	if completedAt.Before(drainedAt) {
		t.Fatalf("expected playback to return after transport drain, got completedAt=%s drainedAt=%s", completedAt, drainedAt)
	}
	frames, speakingStates, disconnectCalls := conn.snapshot()
	if len(frames) != 2+ttsPlaybackTerminalSilenceFrameCount {
		t.Fatalf("expected two opus frames plus terminal silence after drain-aware playback, got %d", len(frames))
	}
	if len(speakingStates) != 2 || !speakingStates[0] || speakingStates[1] {
		t.Fatalf("expected speaking true/false toggle, got %v", speakingStates)
	}
	if disconnectCalls != 0 {
		t.Fatalf("expected connection to stay alive after drain-aware playback, got %d disconnects", disconnectCalls)
	}
}

func TestRunTTSPlaybackJobAllowsLegitimateSlowTransportDrainBeyondBaseSlack(t *testing.T) {
	b, _, _, conn, currentConfig := newPlaybackTestBot(t)
	b.currentTTSTargetVoiceChannelIDFn = func(guildID string) string { return "voice-1" }
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}

	var pendingMu sync.Mutex
	pendingFrames := 30
	conn.pendingFramesFn = func() int {
		pendingMu.Lock()
		defer pendingMu.Unlock()
		return pendingFrames
	}
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		conn.mu.Lock()
		conn.frames = append(conn.frames, append([]byte(nil), frame...))
		conn.mu.Unlock()
		return nil
	}
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for range ticker.C {
			pendingMu.Lock()
			if pendingFrames <= 0 {
				pendingMu.Unlock()
				return
			}
			pendingFrames--
			pendingMu.Unlock()
		}
	}()

	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-slow-drain", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
	startedAt := time.Now()
	if err := b.runTTSPlaybackJob(context.Background(), &ttsSessionPlaybackControl{}, job); err != nil {
		t.Fatalf("runTTSPlaybackJob returned error: %v", err)
	}
	if elapsed := time.Since(startedAt); elapsed < 550*time.Millisecond {
		t.Fatalf("expected playback to allow legitimate slow drain beyond base slack, got elapsed=%s", elapsed)
	}
	frames, speakingStates, disconnectCalls := conn.snapshot()
	if len(frames) != 1+ttsPlaybackTerminalSilenceFrameCount {
		t.Fatalf("expected one opus frame plus terminal silence after slow-drain playback, got %d", len(frames))
	}
	if len(speakingStates) != 2 || !speakingStates[0] || speakingStates[1] {
		t.Fatalf("expected speaking true/false toggle, got %v", speakingStates)
	}
	if disconnectCalls != 0 {
		t.Fatalf("expected connection to stay alive after legitimate slow drain, got %d disconnects", disconnectCalls)
	}
}

func TestRunTTSPlaybackJobSkipsPreSpeakForPacketTriggeredTransport(t *testing.T) {
	b, _, _, conn, currentConfig := newPlaybackTestBot(t)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}
	conn.delaySpeakingFn = func() bool { return true }
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		if bytes.Equal(frame, []byte{0xF8, 0xFF, 0xFE}) {
			conn.mu.Lock()
			conn.frames = append(conn.frames, append([]byte(nil), frame...))
			conn.mu.Unlock()
			return nil
		}
		conn.mu.Lock()
		preSendSpeakingStates := append([]bool(nil), conn.speakingStates...)
		conn.frames = append(conn.frames, append([]byte(nil), frame...))
		conn.mu.Unlock()
		if len(preSendSpeakingStates) != 0 {
			return fmt.Errorf("expected no pre-send speaking toggle, got %v", preSendSpeakingStates)
		}
		return conn.Speaking(true)
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-delayed-speaking", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackFramesCount(t, conn, 1+ttsPlaybackTerminalSilenceFrameCount)
	awaitPlaybackSpeakingStates(t, conn, []bool{true, false})

	frames, speakingStates, disconnectCalls := conn.snapshot()
	if len(frames) != 1+ttsPlaybackTerminalSilenceFrameCount {
		t.Fatalf("expected one opus frame plus terminal silence, got %d", len(frames))
	}
	if len(speakingStates) != 2 || !speakingStates[0] || speakingStates[1] {
		t.Fatalf("expected transport-triggered speaking true/false toggle, got %v", speakingStates)
	}
	if disconnectCalls != 0 {
		t.Fatalf("expected connection to stay alive after delayed-speaking playback, got %d disconnects", disconnectCalls)
	}
}

func TestRunTTSPlaybackJobStopsDelayedSpeakingAfterFirstSendFailure(t *testing.T) {
	b, _, _, conn, currentConfig := newPlaybackTestBot(t)
	b.currentTTSTargetVoiceChannelIDFn = func(guildID string) string { return "voice-1" }
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}
	conn.delaySpeakingFn = func() bool { return true }
	sendErr := stdErrors.New("delayed first send failed")
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		if err := conn.Speaking(true); err != nil {
			return err
		}
		return sendErr
	}

	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-delayed-speaking-send-failure", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
	if err := b.runTTSPlaybackJob(context.Background(), &ttsSessionPlaybackControl{}, job); !stdErrors.Is(err, sendErr) {
		t.Fatalf("expected first send failure, got %v", err)
	}

	_, speakingStates, _ := conn.snapshot()
	if len(speakingStates) != 2 || !speakingStates[0] || speakingStates[1] {
		t.Fatalf("expected delayed first-send failure to stop speaking, got %v", speakingStates)
	}
}

func TestRunTTSPlaybackJobSendFailureLogRedactsSensitiveError(t *testing.T) {
	b, _, _, conn, currentConfig := newPlaybackTestBot(t)
	b.currentTTSTargetVoiceChannelIDFn = func(string) string { return "voice-1" }
	b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}
	sendErr := stdErrors.New("send failed https://stream.example/videoplayback?token=SECRET proxy=http://token@proxy.local:8080 path=/tmp/poolbot/SECRET.sock")
	conn.sendFrameFn = func(context.Context, []byte) error { return sendErr }
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-redaction", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}

	logs := captureBotLogsAtLevel(t, "info", func() {
		_ = b.runTTSPlaybackJob(context.Background(), &ttsSessionPlaybackControl{}, job)
	})

	for _, leaked := range []string{"token=SECRET", "token@proxy.local", "/tmp/poolbot/SECRET.sock", "stream.example/videoplayback"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected TTS playback send failure logs to redact %q, got logs:\n%s", leaked, logs)
		}
	}
	for _, want := range []string{
		`reason="send_failure"`,
		`error_class="tts_send_failure"`,
		`error_detail="send failed http://<redacted_url> proxy=<redacted> path=<path>"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected TTS playback send failure logs to include %q, got logs:\n%s", want, logs)
		}
	}
	assertNoLegacyTTSErrorField(t, logs)
}

func TestTTSPlaybackSidecarReadinessDiagnosticLog(t *testing.T) {
	b, synth, _, _, currentConfig := newPlaybackTestBot(t)
	b.currentTTSTargetVoiceChannelIDFn = func(string) string { return "voice-1" }
	synth.waitReadyErr = &tts.HTTPStatusError{Operation: "readyz", StatusCode: 503, Body: `{"code":"warming","detail":"private user text SECRET token@proxy.local /tmp/poolbot/raw.wav"}`}
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-ready-diagnostic", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}

	logs := captureBotLogsAtLevel(t, "info", func() {
		_ = b.runTTSPlaybackJob(context.Background(), &ttsSessionPlaybackControl{}, job)
	})

	line := requirePlaybackLogLineForMessage(t, logs, "job-ready-diagnostic", `reason="sidecar_not_ready"`)
	for _, want := range []string{
		`error_class="tts_sidecar_failure"`,
		`error_detail="status 503 code warming"`,
		`status_code="503"`,
		`body_code="warming"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("expected sidecar readiness diagnostic to include %q, got line:\n%s", want, line)
		}
	}
	for _, leaked := range []string{"private user text", "SECRET", "token@proxy.local", "/tmp/poolbot/raw.wav"} {
		if strings.Contains(line, leaked) {
			t.Fatalf("expected sidecar readiness diagnostic to omit %q, got line:\n%s", leaked, line)
		}
	}
	assertNoLegacyTTSErrorField(t, line)
}

func TestTTSPlaybackSynthStatusDiagnosticLog(t *testing.T) {
	b, synth, _, _, currentConfig := newPlaybackTestBot(t)
	b.currentTTSTargetVoiceChannelIDFn = func(string) string { return "voice-1" }
	synth.synthErr = &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 429, Body: `{"code":"rate_limited","detail":"private user text SECRET token@proxy.local /tmp/poolbot/raw.wav"}`}
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-synth-diagnostic", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}

	logs := captureBotLogsAtLevel(t, "info", func() {
		_ = b.runTTSPlaybackJob(context.Background(), &ttsSessionPlaybackControl{}, job)
	})

	line := requirePlaybackLogLineForMessage(t, logs, "job-synth-diagnostic", `reason="synth_failure"`)
	for _, want := range []string{
		`error_class="tts_synth_failure"`,
		`error_detail="status 429 code rate_limited"`,
		`status_code="429"`,
		`body_code="rate_limited"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("expected synth status diagnostic to include %q, got line:\n%s", want, line)
		}
	}
	for _, leaked := range []string{"private user text", "SECRET", "token@proxy.local", "/tmp/poolbot/raw.wav"} {
		if strings.Contains(line, leaked) {
			t.Fatalf("expected synth status diagnostic to omit %q, got line:\n%s", leaked, line)
		}
	}
	assertNoLegacyTTSErrorField(t, line)
}

func TestTTSPlaybackStreamSetupDiagnosticLog(t *testing.T) {
	b, synth, _, _, currentConfig := newPlaybackTestBot(t)
	b.currentTTSTargetVoiceChannelIDFn = func(string) string { return "voice-1" }
	synth.streamErr = &tts.HTTPStatusError{Operation: "synthesize-stream", StatusCode: 400, Body: `{"code":"model_rejected","detail":"private user text SECRET token@proxy.local /tmp/poolbot/raw.wav"}`}
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-diagnostic", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}

	logs := captureBotLogsAtLevel(t, "info", func() {
		_ = b.runTTSPlaybackJob(context.Background(), &ttsSessionPlaybackControl{}, job)
	})

	line := requirePlaybackLogLineForMessage(t, logs, "job-stream-diagnostic", `reason="synth_failure"`)
	for _, want := range []string{
		`error_class="tts_synth_failure"`,
		`error_detail="status 400 code model_rejected"`,
		`status_code="400"`,
		`body_code="model_rejected"`,
		`error_fingerprint="sha256:`,
	} {
		if !strings.Contains(line, want) {
			t.Fatalf("expected stream setup diagnostic to include %q, got line:\n%s", want, line)
		}
	}
	for _, leaked := range []string{"private user text", "SECRET", "token@proxy.local", "/tmp/poolbot/raw.wav"} {
		if strings.Contains(line, leaked) {
			t.Fatalf("expected stream setup diagnostic to omit %q, got line:\n%s", leaked, line)
		}
	}
	assertNoLegacyTTSErrorField(t, line)
}

func TestTTSPlaybackSpeakingCycleFinalizerStopsBeforeBoundaryWait(t *testing.T) {
	events := make([]string, 0, 2)
	conn := &playbackVoiceConnection{}
	conn.speakingFn = func(state bool) error {
		if state {
			events = append(events, "speak:true")
		} else {
			events = append(events, "speak:false")
		}
		return nil
	}
	setTTSPlaybackSpeakingBoundaryWaitForTest(t, func(ctx context.Context, delay time.Duration) error {
		if delay != ttsPlaybackSpeakingStopDwellDuration {
			t.Fatalf("expected speaking stop dwell %s, got %s", ttsPlaybackSpeakingStopDwellDuration, delay)
		}
		events = append(events, "boundary-wait")
		return nil
	})

	speakingEnabled := true
	connectionReusable, err := finalizeTTSPlaybackSpeakingCycle(context.Background(), conn, &speakingEnabled, false)
	if err != nil {
		t.Fatalf("finalizeTTSPlaybackSpeakingCycle returned error: %v", err)
	}
	if !connectionReusable {
		t.Fatal("expected successful speaking finalizer to keep connection reusable")
	}
	if speakingEnabled {
		t.Fatal("expected speaking finalizer to clear caller-owned speaking flag")
	}
	want := []string{"speak:false", "boundary-wait"}
	if !slices.Equal(events, want) {
		t.Fatalf("unexpected finalizer event order: got %v want %v", events, want)
	}
}

func TestTTSPlaybackSpeakingCycleFinalizerSendsFivePacedTerminalSilenceFramesBeforeStop(t *testing.T) {
	events := make([]string, 0, 12)
	conn := &playbackVoiceConnection{}
	conn.sendFrameFn = func(_ context.Context, frame []byte) error {
		if !bytes.Equal(frame, []byte{0xF8, 0xFF, 0xFE}) {
			t.Fatalf("expected terminal silence frame, got %x", frame)
		}
		events = append(events, "silence")
		return nil
	}
	conn.speakingFn = func(state bool) error {
		if state {
			t.Fatal("expected finalizer only to stop speaking")
		}
		events = append(events, "speak:false")
		return nil
	}
	setTTSPlaybackFrameWaitForTest(t, func(context.Context, time.Duration) error {
		events = append(events, "frame-wait")
		return nil
	})
	setTTSPlaybackSpeakingBoundaryWaitForTest(t, func(context.Context, time.Duration) error {
		events = append(events, "boundary-wait")
		return nil
	})

	speakingEnabled := true
	connectionReusable, err := finalizeTTSPlaybackSpeakingCycle(context.Background(), conn, &speakingEnabled, false)
	if err != nil {
		t.Fatalf("finalizeTTSPlaybackSpeakingCycle returned error: %v", err)
	}
	if !connectionReusable {
		t.Fatal("expected successful terminal silence finalizer to keep connection reusable")
	}
	if speakingEnabled {
		t.Fatal("expected finalizer to clear speaking state")
	}
	want := []string{
		"silence", "frame-wait",
		"silence", "frame-wait",
		"silence", "frame-wait",
		"silence", "frame-wait",
		"silence", "frame-wait",
		"speak:false", "boundary-wait",
	}
	if !slices.Equal(events, want) {
		t.Fatalf("unexpected terminal silence finalizer order: got %v want %v", events, want)
	}
}

func TestTTSPlaybackSpeakingStopDwellDefaultDurationIsZero(t *testing.T) {
	if got, want := ttsPlaybackSpeakingStopDwellDuration, time.Duration(0); got != want {
		t.Fatalf("unexpected speaking stop dwell: got %s want %s", got, want)
	}
}

func TestTTSPlaybackSpeakingCycleFinalizerCancelAbortsBoundaryDwell(t *testing.T) {
	events := make([]string, 0, 2)
	conn := &playbackVoiceConnection{speakingFn: func(state bool) error {
		if !state {
			events = append(events, "speak:false")
		}
		return nil
	}}
	setTTSPlaybackSpeakingBoundaryWaitForTest(t, func(ctx context.Context, delay time.Duration) error {
		events = append(events, "boundary-wait")
		<-ctx.Done()
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	speakingEnabled := true
	connectionReusable, err := finalizeTTSPlaybackSpeakingCycle(ctx, conn, &speakingEnabled, false)
	if !stdErrors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled boundary dwell, got %v", err)
	}
	if !connectionReusable {
		t.Fatal("expected cancellation during boundary dwell to keep connection reusable")
	}
	if speakingEnabled {
		t.Fatal("expected speaking finalizer to clear caller-owned speaking flag before canceled dwell")
	}
	want := []string{"speak:false", "boundary-wait"}
	if !slices.Equal(events, want) {
		t.Fatalf("unexpected canceled finalizer event order: got %v want %v", events, want)
	}
}

func TestTTSPlaybackSpeakingCycleFinalizerStopFailureMarksConnectionNotReusable(t *testing.T) {
	waitCalled := false
	conn := &playbackVoiceConnection{speakingFn: func(state bool) error {
		if !state {
			return stdErrors.New("stop failed")
		}
		return nil
	}}
	setTTSPlaybackSpeakingBoundaryWaitForTest(t, func(ctx context.Context, delay time.Duration) error {
		waitCalled = true
		return nil
	})

	speakingEnabled := true
	connectionReusable, err := finalizeTTSPlaybackSpeakingCycle(context.Background(), conn, &speakingEnabled, false)
	if !stdErrors.Is(err, errTTSPlaybackSpeakStopFailed) {
		t.Fatalf("expected stop failure sentinel, got %v", err)
	}
	if connectionReusable {
		t.Fatal("expected failed speaking stop to mark connection not reusable")
	}
	if speakingEnabled {
		t.Fatal("expected speaking flag to clear after failed stop attempt")
	}
	if waitCalled {
		t.Fatal("expected boundary dwell to be skipped after speaking stop failure")
	}
}

func TestTTSPlaybackSpeakingCycleFinalizerTerminalSilenceFailureMarksConnectionNotReusable(t *testing.T) {
	terminalSilenceErr := stdErrors.New("terminal silence send failed")
	waitCalled := false
	conn := &playbackVoiceConnection{sendFrameFn: func(context.Context, []byte) error {
		return terminalSilenceErr
	}, speakingFn: func(state bool) error {
		t.Fatalf("Speaking(%t) must not run after terminal silence send failure", state)
		return nil
	}}
	setTTSPlaybackFrameWaitForTest(t, func(context.Context, time.Duration) error {
		waitCalled = true
		return nil
	})
	setTTSPlaybackSpeakingBoundaryWaitForTest(t, func(context.Context, time.Duration) error {
		waitCalled = true
		return nil
	})

	speakingEnabled := true
	connectionReusable, err := finalizeTTSPlaybackSpeakingCycle(context.Background(), conn, &speakingEnabled, false)
	if !stdErrors.Is(err, errTTSPlaybackSpeakStopFailed) {
		t.Fatalf("expected terminal silence failure sentinel, got %v", err)
	}
	if !stdErrors.Is(err, terminalSilenceErr) {
		t.Fatalf("expected wrapped terminal silence send error, got %v", err)
	}
	if connectionReusable {
		t.Fatal("expected terminal silence send failure to mark connection not reusable")
	}
	if speakingEnabled {
		t.Fatal("expected terminal silence send failure to clear speaking state")
	}
	if waitCalled {
		t.Fatal("expected terminal silence send failure to skip waits")
	}
}

func appendTTSPlaybackTerminalSilenceCycleEvents(events []string, jobID string, preSignaled bool) []string {
	if preSignaled {
		events = append(events, jobID+":speak:true")
	}
	events = append(events, jobID+":audio")
	for range ttsPlaybackTerminalSilenceFrameCount {
		events = append(events, jobID+":terminal-silence")
	}
	return append(events, jobID+":speak:false", jobID+":boundary-wait")
}

func appendTTSPlaybackPacketTriggeredTerminalSilenceCycleEvents(events []string, jobID string) []string {
	events = append(events, jobID+":audio", jobID+":speak:true")
	for range ttsPlaybackTerminalSilenceFrameCount {
		events = append(events, jobID+":terminal-silence")
	}
	return append(events, jobID+":speak:false", jobID+":boundary-wait")
}

func TestBufferedPlaybackSpeakingCycleBoundaryOrdersNextJobAfterStopDwell(t *testing.T) {
	b, _, _, conn, currentConfig := newPlaybackTestBot(t)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}

	setTTSPlaybackFrameWaitForTest(t, func(ctx context.Context, delay time.Duration) error { return nil })

	var eventsMu sync.Mutex
	events := make([]string, 0, 24)
	eventCh := make(chan struct{}, 24)
	currentJobID := ""
	appendEvent := func(event string) {
		eventsMu.Lock()
		events = append(events, event)
		eventsMu.Unlock()
		select {
		case eventCh <- struct{}{}:
		default:
		}
	}
	jobID := func() string {
		eventsMu.Lock()
		defer eventsMu.Unlock()
		return currentJobID
	}
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		eventsMu.Lock()
		currentJobID = job.MessageID
		eventsMu.Unlock()
		return b.runTTSPlaybackJob(ctx, control, job)
	}
	conn.speakingFn = func(state bool) error {
		if state {
			appendEvent(jobID() + ":speak:true")
		} else {
			appendEvent(jobID() + ":speak:false")
		}
		return nil
	}
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		conn.mu.Lock()
		conn.frames = append(conn.frames, append([]byte(nil), frame...))
		conn.mu.Unlock()
		if bytes.Equal(frame, []byte{0xF8, 0xFF, 0xFE}) {
			appendEvent(jobID() + ":terminal-silence")
		} else {
			appendEvent(jobID() + ":audio")
		}
		return nil
	}
	setTTSPlaybackSpeakingBoundaryWaitForTest(t, func(ctx context.Context, delay time.Duration) error {
		if id := jobID(); id == "job1" || id == "job2" {
			appendEvent(id + ":boundary-wait")
		}
		return nil
	})

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job1 returned error: %v", err)
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job2", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue job2 returned error: %v", err)
	}

	want := appendTTSPlaybackTerminalSilenceCycleEvents(nil, "job1", true)
	want = appendTTSPlaybackTerminalSilenceCycleEvents(want, "job2", true)
	timeout := time.After(time.Second)
	for {
		select {
		case <-eventCh:
			eventsMu.Lock()
			got := append([]string(nil), events...)
			eventsMu.Unlock()
			if slices.Equal(got, want) {
				return
			}
			if len(got) >= len(want) {
				t.Fatalf("unexpected buffered speaking boundary order: got %v want %v", got, want)
			}
		case <-timeout:
			eventsMu.Lock()
			got := append([]string(nil), events...)
			eventsMu.Unlock()
			t.Fatalf("timed out waiting for buffered speaking boundary order: got %v want %v", got, want)
		}
	}
}

func TestBufferedPlaybackSpeakingStopFailureReplacesConnectionAndKeepsQueuedJob(t *testing.T) {
	conn1 := &playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	conn2 := &playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	b, _, adapter, currentConfig := newPlaybackTestBotWithConnection(t, conn1)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}
	setTTSPlaybackFrameWaitForTest(t, func(ctx context.Context, delay time.Duration) error { return nil })
	setTTSPlaybackSpeakingBoundaryWaitForTest(t, func(ctx context.Context, delay time.Duration) error { return nil })
	conn1.speakingFn = func(state bool) error {
		if !state {
			return stdErrors.New("stop speaking failed")
		}
		return nil
	}
	joins := []voiceConnection{conn1, conn2}
	adapter.joinFn = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (voiceConnection, error) {
		if len(joins) == 0 {
			return nil, fmt.Errorf("unexpected extra join")
		}
		joined := joins[0]
		joins = joins[1:]
		return joined, nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stop-failure-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue first job returned error: %v", err)
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stop-failure-2", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue second job returned error: %v", err)
	}

	awaitPlaybackFramesCount(t, conn2, 1)
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
	frames1, speaking1, disconnects1 := conn1.snapshot()
	frames2, speaking2, disconnects2 := conn2.snapshot()
	if len(frames1) != 1+ttsPlaybackTerminalSilenceFrameCount || len(frames2) != 1+ttsPlaybackTerminalSilenceFrameCount {
		t.Fatalf("expected one audio frame plus terminal silence frames on each connection, got conn1=%d conn2=%d", len(frames1), len(frames2))
	}
	if got := adapter.joinCallCount(); got != 2 {
		t.Fatalf("expected queued job to force a fresh join after stop failure, got %d joins", got)
	}
	if disconnects1 != 1 {
		t.Fatalf("expected stale connection to be disconnected once, got %d", disconnects1)
	}
	if disconnects2 != 0 {
		t.Fatalf("expected replacement connection to stay reusable, got %d disconnects", disconnects2)
	}
	if len(speaking1) != 1 || !speaking1[0] {
		t.Fatalf("expected failed-stop connection to avoid double Speaking(false), got %v", speaking1)
	}
	if len(speaking2) != 2 || !speaking2[0] || speaking2[1] {
		t.Fatalf("expected queued job to complete speaking cycle on replacement connection, got %v", speaking2)
	}
}

func TestStreamingPlaybackSpeakingCycleBoundaryOrdersNextJobAfterStopDwell(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		stream := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
	}
	b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}

	setTTSPlaybackFrameWaitForTest(t, func(ctx context.Context, delay time.Duration) error { return nil })

	var eventsMu sync.Mutex
	events := make([]string, 0, 24)
	eventCh := make(chan struct{}, 24)
	currentJobID := ""
	appendEvent := func(event string) {
		eventsMu.Lock()
		events = append(events, event)
		eventsMu.Unlock()
		select {
		case eventCh <- struct{}{}:
		default:
		}
	}
	jobID := func() string {
		eventsMu.Lock()
		defer eventsMu.Unlock()
		return currentJobID
	}
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		eventsMu.Lock()
		currentJobID = job.MessageID
		eventsMu.Unlock()
		return b.runTTSPlaybackJob(ctx, control, job)
	}
	conn.forcePreSignalFn = func() bool { return true }
	conn.speakingFn = func(state bool) error {
		if state {
			appendEvent(jobID() + ":speak:true")
		} else {
			appendEvent(jobID() + ":speak:false")
		}
		return nil
	}
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		conn.mu.Lock()
		conn.frames = append(conn.frames, append([]byte(nil), frame...))
		conn.mu.Unlock()
		if bytes.Equal(frame, []byte{0xF8, 0xFF, 0xFE}) {
			appendEvent(jobID() + ":terminal-silence")
		} else {
			appendEvent(jobID() + ":audio")
		}
		return nil
	}
	setTTSPlaybackSpeakingBoundaryWaitForTest(t, func(ctx context.Context, delay time.Duration) error {
		if id := jobID(); id == "job-stream-boundary-1" || id == "job-stream-boundary-2" {
			appendEvent(id + ":boundary-wait")
		}
		return nil
	})

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-boundary-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-stream-boundary-1 returned error: %v", err)
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-boundary-2", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue job-stream-boundary-2 returned error: %v", err)
	}

	want := appendTTSPlaybackTerminalSilenceCycleEvents(nil, "job-stream-boundary-1", true)
	want = appendTTSPlaybackTerminalSilenceCycleEvents(want, "job-stream-boundary-2", true)
	timeout := time.After(time.Second)
	for {
		select {
		case <-eventCh:
			eventsMu.Lock()
			got := append([]string(nil), events...)
			eventsMu.Unlock()
			if slices.Equal(got, want) {
				return
			}
			if len(got) >= len(want) {
				t.Fatalf("unexpected streaming speaking boundary order: got %v want %v", got, want)
			}
		case <-timeout:
			eventsMu.Lock()
			got := append([]string(nil), events...)
			eventsMu.Unlock()
			t.Fatalf("timed out waiting for streaming speaking boundary order: got %v want %v", got, want)
		}
	}
}

func TestPendingZeroDelayedTransportSpeakingCycleBoundaryOrdersNextJobAfterStopDwell(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		stream := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
	}
	b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}

	setTTSPlaybackFrameWaitForTest(t, func(ctx context.Context, delay time.Duration) error { return nil })

	var eventsMu sync.Mutex
	events := make([]string, 0, 24)
	eventCh := make(chan struct{}, 24)
	currentJobID := ""
	appendEvent := func(event string) {
		eventsMu.Lock()
		events = append(events, event)
		eventsMu.Unlock()
		select {
		case eventCh <- struct{}{}:
		default:
		}
	}
	jobID := func() string {
		eventsMu.Lock()
		defer eventsMu.Unlock()
		return currentJobID
	}
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		eventsMu.Lock()
		currentJobID = job.MessageID
		eventsMu.Unlock()
		return b.runTTSPlaybackJob(ctx, control, job)
	}
	conn.delaySpeakingFn = func() bool { return true }
	conn.pendingFramesFn = func() int { return 0 }
	conn.speakingFn = func(state bool) error {
		if state {
			appendEvent(jobID() + ":speak:true")
		} else {
			appendEvent(jobID() + ":speak:false")
		}
		return nil
	}
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		conn.mu.Lock()
		conn.frames = append(conn.frames, append([]byte(nil), frame...))
		conn.mu.Unlock()
		if bytes.Equal(frame, []byte{0xF8, 0xFF, 0xFE}) {
			appendEvent(jobID() + ":terminal-silence")
			return nil
		}
		appendEvent(jobID() + ":audio")
		return conn.Speaking(true)
	}
	setTTSPlaybackSpeakingBoundaryWaitForTest(t, func(ctx context.Context, delay time.Duration) error {
		if id := jobID(); id == "job-pending-zero-boundary-1" || id == "job-pending-zero-boundary-2" {
			appendEvent(id + ":boundary-wait")
		}
		return nil
	})

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-pending-zero-boundary-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-pending-zero-boundary-1 returned error: %v", err)
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-pending-zero-boundary-2", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue job-pending-zero-boundary-2 returned error: %v", err)
	}

	want := appendTTSPlaybackPacketTriggeredTerminalSilenceCycleEvents(nil, "job-pending-zero-boundary-1")
	want = appendTTSPlaybackPacketTriggeredTerminalSilenceCycleEvents(want, "job-pending-zero-boundary-2")
	timeout := time.After(time.Second)
	for {
		select {
		case <-eventCh:
			eventsMu.Lock()
			got := append([]string(nil), events...)
			eventsMu.Unlock()
			if slices.Equal(got, want) {
				return
			}
			if len(got) >= len(want) {
				t.Fatalf("unexpected pending-zero speaking boundary order: got %v want %v", got, want)
			}
		case <-timeout:
			eventsMu.Lock()
			got := append([]string(nil), events...)
			eventsMu.Unlock()
			t.Fatalf("timed out waiting for pending-zero speaking boundary order: got %v want %v", got, want)
		}
	}
}

func TestStreamingPlaybackSpeakingStopFailureReplacesConnectionAndKeepsQueuedJob(t *testing.T) {
	conn1 := &playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	conn2 := &playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	b, synth, adapter, currentConfig := newPlaybackTestBotWithConnection(t, conn1)
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		stream := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
	}
	b.encodeTTSAudioFn = func(context.Context, []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}
	setTTSPlaybackFrameWaitForTest(t, func(ctx context.Context, delay time.Duration) error { return nil })
	setTTSPlaybackSpeakingBoundaryWaitForTest(t, func(ctx context.Context, delay time.Duration) error { return nil })
	conn1.forcePreSignalFn = func() bool { return true }
	conn2.forcePreSignalFn = func() bool { return true }
	conn1.speakingFn = func(state bool) error {
		if !state {
			return stdErrors.New("stop speaking failed")
		}
		return nil
	}
	joins := []voiceConnection{conn1, conn2}
	adapter.joinFn = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (voiceConnection, error) {
		if len(joins) == 0 {
			return nil, fmt.Errorf("unexpected extra join")
		}
		joined := joins[0]
		joins = joins[1:]
		return joined, nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-stop-failure-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue first streaming job returned error: %v", err)
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-stop-failure-2", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue second streaming job returned error: %v", err)
	}

	awaitPlaybackFramesCount(t, conn2, 1+ttsPlaybackTerminalSilenceFrameCount)
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
	frames1, speaking1, disconnects1 := conn1.snapshot()
	frames2, speaking2, disconnects2 := conn2.snapshot()
	if len(frames1) != 1+ttsPlaybackTerminalSilenceFrameCount || len(frames2) != 1+ttsPlaybackTerminalSilenceFrameCount {
		t.Fatalf("expected one streamed frame plus terminal silence frames on each connection, got conn1=%d conn2=%d", len(frames1), len(frames2))
	}
	if got := adapter.joinCallCount(); got != 2 {
		t.Fatalf("expected queued streaming job to force a fresh join after stop failure, got %d joins", got)
	}
	if disconnects1 != 1 {
		t.Fatalf("expected stale streaming connection to be disconnected once, got %d", disconnects1)
	}
	if disconnects2 != 0 {
		t.Fatalf("expected replacement streaming connection to stay reusable, got %d disconnects", disconnects2)
	}
	if len(speaking1) != 1 || !speaking1[0] {
		t.Fatalf("expected failed-stop streaming connection to avoid double Speaking(false), got %v", speaking1)
	}
	if len(speaking2) != 2 || !speaking2[0] || speaking2[1] {
		t.Fatalf("expected queued streaming job to complete speaking cycle on replacement connection, got %v", speaking2)
	}
}

func TestApplyTTSPlaybackTransportMetricsUsesDelayedTransportSpeakingTimestamp(t *testing.T) {
	start := time.Now().Add(-250 * time.Millisecond)
	speakingAt := start.Add(40 * time.Millisecond)
	firstEgressAt := speakingAt.Add(15 * time.Millisecond)
	lastEgressAt := firstEgressAt.Add(20 * time.Millisecond)
	stoppedAt := lastEgressAt.Add(25 * time.Millisecond)
	conn := &playbackVoiceConnection{timingSnapshotFn: func() ttsTransportTimingSnapshot {
		return ttsTransportTimingSnapshot{
			SpeakingSignaledAt:     speakingAt,
			SpeakingStoppedAt:      stoppedAt,
			FirstTransportEgressAt: firstEgressAt,
			LastTransportEgressAt:  lastEgressAt,
		}
	}}
	job := &ttsIngressJob{IngressStartedAt: start, PlaybackStartedAt: start}
	applyTTSPlaybackTransportMetrics(job, conn)
	if job.TimeToSpeakingSignalMS <= 0 {
		t.Fatalf("expected delayed transport speaking timestamp to populate speaking metric, got %d", job.TimeToSpeakingSignalMS)
	}
	if job.TimeToSpeakingStopMS <= 0 {
		t.Fatalf("expected speaking stop metric to be populated, got %d", job.TimeToSpeakingStopMS)
	}
	if job.TimeToFirstTransportEgressMS <= 0 {
		t.Fatalf("expected transport egress metric to be populated, got %d", job.TimeToFirstTransportEgressMS)
	}
	if job.TimeToLastTransportEgressMS <= 0 {
		t.Fatalf("expected last transport egress metric to be populated, got %d", job.TimeToLastTransportEgressMS)
	}
	if job.SpeakingToFirstTransportEgressMS <= 0 {
		t.Fatalf("expected speaking-to-egress metric to be populated, got %d", job.SpeakingToFirstTransportEgressMS)
	}
}

func TestTTSPlaybackManagerWaitsForPendingOpusFramesBeforeStartingNextJob(t *testing.T) {
	b, _, _, conn, currentConfig := newPlaybackTestBot(t)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return append(
			buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}),
			buildTestOggPage(1, 1, 0, []byte{2}, []byte{0x04, 0x05})...,
		), nil
	}

	var pendingMu sync.Mutex
	pendingFrames := 0
	transportDrainedAt := time.Time{}
	conn.pendingFramesFn = func() int {
		pendingMu.Lock()
		defer pendingMu.Unlock()
		return pendingFrames
	}
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		conn.mu.Lock()
		conn.frames = append(conn.frames, append([]byte(nil), frame...))
		conn.mu.Unlock()

		pendingMu.Lock()
		pendingFrames++
		pendingMu.Unlock()
		time.AfterFunc(90*time.Millisecond, func() {
			pendingMu.Lock()
			defer pendingMu.Unlock()
			pendingFrames--
			if pendingFrames == 0 {
				transportDrainedAt = time.Now()
			}
		})
		return nil
	}

	type playbackStart struct {
		messageID string
		at        time.Time
	}
	starts := make(chan playbackStart, 2)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		starts <- playbackStart{messageID: job.MessageID, at: time.Now()}
		return b.runTTSPlaybackJob(ctx, control, job)
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-1 returned error: %v", err)
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-2", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue job-2 returned error: %v", err)
	}

	first := <-starts
	second := <-starts
	if first.messageID != "job-1" || second.messageID != "job-2" {
		t.Fatalf("unexpected playback order: first=%s second=%s", first.messageID, second.messageID)
	}
	pendingMu.Lock()
	drainedAt := transportDrainedAt
	pendingMu.Unlock()
	if drainedAt.IsZero() {
		t.Fatal("expected transport drain timestamp to be recorded before second playback")
	}
	if second.at.Before(drainedAt) {
		t.Fatalf("expected second playback to start after transport drain, got secondAt=%s drainedAt=%s", second.at, drainedAt)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
}

func TestTTSPlaybackStreamingWaitsForPendingOpusFramesBeforeStartingNextJob(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		stream := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
	}

	var pendingMu sync.Mutex
	pendingFrames := 0
	transportDrainedAt := time.Time{}
	conn.pendingFramesFn = func() int {
		pendingMu.Lock()
		defer pendingMu.Unlock()
		return pendingFrames
	}
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		conn.mu.Lock()
		conn.frames = append(conn.frames, append([]byte(nil), frame...))
		conn.mu.Unlock()

		pendingMu.Lock()
		pendingFrames++
		pendingMu.Unlock()
		time.AfterFunc(90*time.Millisecond, func() {
			pendingMu.Lock()
			defer pendingMu.Unlock()
			pendingFrames--
			if pendingFrames == 0 {
				transportDrainedAt = time.Now()
			}
		})
		return nil
	}

	type playbackStart struct {
		messageID string
		at        time.Time
	}
	starts := make(chan playbackStart, 2)
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		starts <- playbackStart{messageID: job.MessageID, at: time.Now()}
		return b.runTTSPlaybackJob(ctx, control, job)
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "첫번째"}); err != nil {
		t.Fatalf("enqueue job-stream-1 returned error: %v", err)
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-2", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "두번째"}); err != nil {
		t.Fatalf("enqueue job-stream-2 returned error: %v", err)
	}

	first := <-starts
	second := <-starts
	if first.messageID != "job-stream-1" || second.messageID != "job-stream-2" {
		t.Fatalf("unexpected playback order: first=%s second=%s", first.messageID, second.messageID)
	}
	pendingMu.Lock()
	drainedAt := transportDrainedAt
	pendingMu.Unlock()
	if drainedAt.IsZero() {
		t.Fatal("expected transport drain timestamp to be recorded before second streaming playback")
	}
	if second.at.Before(drainedAt) {
		t.Fatalf("expected second streaming playback to start after transport drain, got secondAt=%s drainedAt=%s", second.at, drainedAt)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
}

func TestStreamTTSPlaybackPacketParseMSExcludesPlaybackWaits(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	b.currentTTSTargetVoiceChannelIDFn = func(guildID string) string { return "voice-1" }
	conn.forcePreSignalFn = func() bool { return true }
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		firstChunk := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
		secondChunk := buildTestOggPage(1, 2, 0, []byte{2}, []byte{0x04, 0x05})
		return &tts.SynthesizeStreamResponse{
			Body:        newScriptedStreamBody(streamChunk{data: firstChunk}, streamChunk{data: secondChunk}),
			ContentType: "audio/ogg",
		}, nil
	}

	setTTSPlaybackFrameWaitForTest(t, func(ctx context.Context, delay time.Duration) error {
		time.Sleep(45 * time.Millisecond)
		return nil
	})

	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-parse-metric", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
	synthReq := ttsPlaybackSynthesizeRequest(job)
	synthReq.AcceptOgg = true
	streamed, err := b.streamTTSPlayback(context.Background(), &ttsSessionPlaybackControl{}, conn, synth, job, synthReq, time.Now())
	if err != nil {
		t.Fatalf("streamTTSPlayback returned error: %v", err)
	}
	if !streamed {
		t.Fatal("expected streaming playback to complete without fallback")
	}
	if job.PacketParseMS >= 25 {
		t.Fatalf("expected packet parse time to exclude playback waits, got %dms", job.PacketParseMS)
	}
}

func TestStreamTTSPlaybackCapturesStreamStartupBoundaryMetrics(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	b.currentTTSTargetVoiceChannelIDFn = func(guildID string) string { return "voice-1" }
	conn.forcePreSignalFn = func() bool { return true }
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		return &tts.SynthesizeStreamResponse{
			Body: newScriptedStreamBody(
				streamChunk{delay: 35 * time.Millisecond, data: buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead"))},
				streamChunk{delay: 45 * time.Millisecond, data: buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})},
			),
			ContentType: "audio/ogg",
		}, nil
	}
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		time.Sleep(25 * time.Millisecond)
		conn.mu.Lock()
		conn.frames = append(conn.frames, append([]byte(nil), frame...))
		conn.mu.Unlock()
		return nil
	}

	startedAt := time.Now().Add(-100 * time.Millisecond)
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-startup-metrics", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요", IngressStartedAt: startedAt, PlaybackStartedAt: startedAt}
	synthReq := ttsPlaybackSynthesizeRequest(job)
	streamed, err := b.streamTTSPlayback(context.Background(), &ttsSessionPlaybackControl{}, conn, synth, job, synthReq, time.Now())
	if err != nil {
		t.Fatalf("streamTTSPlayback returned error: %v", err)
	}
	if !streamed {
		t.Fatal("expected streaming playback to complete without fallback")
	}
	if job.TimeToStreamOpenMS <= 0 {
		t.Fatalf("expected stream open timing to be captured, got %d", job.TimeToStreamOpenMS)
	}
	if job.StreamOpenToFirstBodyByteMS < 30 {
		t.Fatalf("expected first body byte timing to include scripted delay, got %d", job.StreamOpenToFirstBodyByteMS)
	}
	if job.FirstBodyByteToFirstOpusPacketMS < 40 {
		t.Fatalf("expected first complete opus packet timing to include scripted delay, got %d", job.FirstBodyByteToFirstOpusPacketMS)
	}
	if job.FirstSendOpusFrameMS < 20 {
		t.Fatalf("expected first send duration to include send delay, got %d", job.FirstSendOpusFrameMS)
	}
}

func TestIsDTXOpusPacket(t *testing.T) {
	tests := []struct {
		name   string
		packet []byte
		want   bool
	}{
		{name: "empty is not dtx", packet: nil, want: false},
		{name: "one byte is dtx", packet: []byte{0xF8}, want: true},
		{name: "two bytes is dtx", packet: []byte{0xF8, 0xFF}, want: true},
		{name: "three bytes is audio", packet: []byte{0xF8, 0xFF, 0xFE}, want: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isDTXOpusPacket(tc.packet); got != tc.want {
				t.Fatalf("expected %t, got %t", tc.want, got)
			}
		})
	}
}

func TestStreamTTSPlaybackCapturesInitialDTXMetrics(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	b.currentTTSTargetVoiceChannelIDFn = func(guildID string) string { return "voice-1" }
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		stream := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{1}, []byte{0xF8})...)
		stream = append(stream, buildTestOggPage(1, 2, 0, []byte{2}, []byte{0xF8, 0xFF})...)
		stream = append(stream, buildTestOggPage(1, 3, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
	}

	startedAt := time.Now().Add(-100 * time.Millisecond)
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-dtx-metrics", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요", IngressStartedAt: startedAt, PlaybackStartedAt: startedAt}
	setTTSPlaybackSpeakingSignalMetrics(job, time.Now().Add(-20*time.Millisecond))
	synthReq := ttsPlaybackSynthesizeRequest(job)
	streamed, err := b.streamTTSPlayback(context.Background(), &ttsSessionPlaybackControl{}, conn, synth, job, synthReq, time.Now())
	if err != nil {
		t.Fatalf("streamTTSPlayback returned error: %v", err)
	}
	if !streamed {
		t.Fatal("expected streaming playback to complete without fallback")
	}
	if !job.FirstPacketWasDTX {
		t.Fatal("expected first packet to be classified as DTX")
	}
	if job.InitialDTXPacketCount != 2 {
		t.Fatalf("expected two initial DTX packets, got %d", job.InitialDTXPacketCount)
	}
	if job.TimeToFirstNonDTXOpusPacketMS <= 0 {
		t.Fatalf("expected time to first non-DTX packet to be captured, got %d", job.TimeToFirstNonDTXOpusPacketMS)
	}
	if job.TimeToFirstNonDTXOpusPacketMS <= job.TimeToFirstSendMS {
		t.Fatalf("expected first non-DTX packet to occur after first send, got non-dtx=%d first-send=%d", job.TimeToFirstNonDTXOpusPacketMS, job.TimeToFirstSendMS)
	}
	if job.SpeakingToFirstNonDTXOpusPacketMS <= 0 {
		t.Fatalf("expected speaking-to-first-non-DTX packet gap to be captured, got %d", job.SpeakingToFirstNonDTXOpusPacketMS)
	}
}

func TestTTSPlaybackStreamingSkipsPreSpeakForPacketTriggeredTransport(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	conn.delaySpeakingFn = func() bool { return true }
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		stream := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
	}
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		conn.mu.Lock()
		preSendSpeakingStates := append([]bool(nil), conn.speakingStates...)
		conn.frames = append(conn.frames, append([]byte(nil), frame...))
		conn.mu.Unlock()
		if bytes.Equal(frame, []byte{0xF8, 0xFF, 0xFE}) {
			return nil
		}
		if len(preSendSpeakingStates) != 0 {
			return fmt.Errorf("expected no pre-send speaking toggle, got %v", preSendSpeakingStates)
		}
		return conn.Speaking(true)
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-delayed-speaking", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackFramesCount(t, conn, 1)
	awaitPlaybackSpeakingStates(t, conn, []bool{true, false})

	frames, speakingStates, disconnectCalls := conn.snapshot()
	if len(frames) != 1+ttsPlaybackTerminalSilenceFrameCount {
		t.Fatalf("expected one streamed opus frame plus terminal silence frames, got %d", len(frames))
	}
	if len(speakingStates) != 2 || !speakingStates[0] || speakingStates[1] {
		t.Fatalf("expected transport-triggered speaking true/false toggle, got %v", speakingStates)
	}
	if disconnectCalls != 0 {
		t.Fatalf("expected connection to stay alive after delayed-speaking stream playback, got %d disconnects", disconnectCalls)
	}
}

func TestStreamTTSPlaybackStopsDelayedSpeakingAfterFirstSendFailure(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	b.currentTTSTargetVoiceChannelIDFn = func(guildID string) string { return "voice-1" }
	conn.delaySpeakingFn = func() bool { return true }
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		stream := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
	}
	sendErr := stdErrors.New("delayed stream first send failed")
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		if err := conn.Speaking(true); err != nil {
			return err
		}
		return sendErr
	}

	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-delayed-speaking-send-failure", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
	synthReq := ttsPlaybackSynthesizeRequest(job)
	streamed, err := b.streamTTSPlayback(context.Background(), &ttsSessionPlaybackControl{}, conn, synth, job, synthReq, time.Now())
	if !stdErrors.Is(err, sendErr) {
		t.Fatalf("expected first send failure, got streamed=%t err=%v", streamed, err)
	}

	_, speakingStates, _ := conn.snapshot()
	if len(speakingStates) != 2 || !speakingStates[0] || speakingStates[1] {
		t.Fatalf("expected delayed streaming first-send failure to stop speaking, got %v", speakingStates)
	}
}

func TestRunTTSPlaybackJobAddsSpeakingLeadBeforeFirstBufferedSend(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	b.currentTTSTargetVoiceChannelIDFn = func(guildID string) string { return "voice-1" }
	conn.forcePreSignalFn = func() bool { return true }
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		stream := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
	}
	firstSendAt := time.Time{}
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		conn.mu.Lock()
		conn.frames = append(conn.frames, append([]byte(nil), frame...))
		conn.mu.Unlock()
		if firstSendAt.IsZero() {
			firstSendAt = time.Now()
		}
		return nil
	}

	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-speaking-lead", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
	startedAt := time.Now()
	if err := b.runTTSPlaybackJob(context.Background(), &ttsSessionPlaybackControl{}, job); err != nil {
		t.Fatalf("runTTSPlaybackJob returned error: %v", err)
	}
	if firstSendAt.IsZero() {
		t.Fatal("expected first buffered send timestamp to be recorded")
	}
	if lead := firstSendAt.Sub(startedAt); lead < 50*time.Millisecond {
		t.Fatalf("expected speaking lead before first buffered send, got %s", lead)
	}
	_, speakingStates, _ := conn.snapshot()
	if len(speakingStates) < 1 || !speakingStates[0] {
		t.Fatalf("expected speaking to be enabled before first buffered send, got %v", speakingStates)
	}
}

func TestStreamTTSPlaybackAddsSpeakingLeadBeforeFirstSend(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	b.currentTTSTargetVoiceChannelIDFn = func(guildID string) string { return "voice-1" }
	conn.forcePreSignalFn = func() bool { return true }
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		return &tts.SynthesizeStreamResponse{
			Body:        newScriptedStreamBody(streamChunk{data: append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)}),
			ContentType: "audio/ogg",
		}, nil
	}

	startedAt := time.Now().Add(-100 * time.Millisecond)
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-prefetch", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요", IngressStartedAt: startedAt, PlaybackStartedAt: startedAt}
	synthReq := ttsPlaybackSynthesizeRequest(job)
	streamed, err := b.streamTTSPlayback(context.Background(), &ttsSessionPlaybackControl{}, conn, synth, job, synthReq, time.Now())
	if err != nil {
		t.Fatalf("streamTTSPlayback returned error: %v", err)
	}
	if !streamed {
		t.Fatal("expected streaming playback to complete without fallback")
	}
	if job.TimeToFirstSendMS < 150 {
		t.Fatalf("expected speaking lead to delay first stream send, got %dms", job.TimeToFirstSendMS)
	}
}

func TestRunTTSPlaybackJobOverlapsReadyWaitWithVoiceJoin(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	setTTSPlaybackFrameWaitForTest(t, func(context.Context, time.Duration) error { return nil })
	b.config.TTSReadyTimeout = time.Second
	synth.waitReadyFn = func(ctx context.Context, voiceKey string) error {
		time.Sleep(130 * time.Millisecond)
		return nil
	}
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		stream := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
	}
	adapter.joinFn = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (voiceConnection, error) {
		time.Sleep(130 * time.Millisecond)
		return conn, nil
	}

	job := &ttsIngressJob{GuildID: "guild-1", MessageID: "job-startup-overlap", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}
	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)
	manager.mux.Lock()
	session := manager.ensureSessionLocked(job.GuildID)
	session.currentJob = cloneTTSIngressJob(job)
	session.targetVoiceChannelID = job.TargetVoiceChannelID
	session.configGeneration = job.ConfigGeneration
	manager.mux.Unlock()
	control := &ttsSessionPlaybackControl{manager: manager, guildID: job.GuildID, job: cloneTTSIngressJob(job)}

	startedAt := time.Now()
	if err := b.runTTSPlaybackJob(context.Background(), control, job); err != nil {
		t.Fatalf("runTTSPlaybackJob returned error: %v", err)
	}
	if elapsed := time.Since(startedAt); elapsed >= 240*time.Millisecond {
		t.Fatalf("expected ready wait and voice join to overlap, got elapsed=%s", elapsed)
	}
	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected one voice join, got %d", adapter.joinCallCount())
	}
	waitReadyCalls, _, _, _ := synth.snapshot()
	if waitReadyCalls != 1 {
		t.Fatalf("expected one ready wait, got %d", waitReadyCalls)
	}
}

func TestRunTTSPlaybackJobCancelsReadyWaitWhenJoinFails(t *testing.T) {
	b, synth, adapter, currentConfig := newPlaybackTestBotWithConnection(t, nil)
	b.config.TTSReadyTimeout = time.Second
	b.newTTSSynthClientFn = func() ttsSynthClient { return synth }

	readyStartedCh := make(chan context.Context, 1)
	readyDoneCh := make(chan error, 1)
	synth.waitReadyFn = func(ctx context.Context, voiceKey string) error {
		readyStartedCh <- ctx
		<-ctx.Done()
		err := ctx.Err()
		readyDoneCh <- err
		return err
	}
	adapter.err = fmt.Errorf("join unavailable")

	var playbackErr error
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		playbackErr = b.runTTSPlaybackJob(ctx, control, job)
		return playbackErr
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-join-failure", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}

	select {
	case <-readyStartedCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for readiness wait to start")
	}
	select {
	case err := <-readyDoneCh:
		if !stdErrors.Is(err, context.Canceled) {
			t.Fatalf("expected readiness wait to end with context cancellation, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for readiness wait cancellation")
	}

	awaitPlaybackSessionClear(t, manager, "guild-1")

	if !stdErrors.Is(playbackErr, errTTSPlaybackConnectFailed) {
		t.Fatalf("expected connect failure playback error, got %v", playbackErr)
	}
	waitReadyCalls, _, _, _ := synth.snapshot()
	if waitReadyCalls != 1 {
		t.Fatalf("expected one ready wait, got %d", waitReadyCalls)
	}
	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected one voice join attempt, got %d", adapter.joinCallCount())
	}
}

func TestTTSPlaybackManagerClearsSessionWhenTransportDrainTimesOut(t *testing.T) {
	b, _, _, conn, currentConfig := newPlaybackTestBot(t)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}
	conn.pendingFramesFn = func() int { return 1 }

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	startedAt := time.Now()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-drain-timeout", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")
	if elapsed := time.Since(startedAt); elapsed < 450*time.Millisecond || elapsed > time.Second {
		t.Fatalf("expected bounded drain-timeout recovery, got elapsed=%s", elapsed)
	}
	frames, speakingStates, disconnectCalls := conn.snapshot()
	if len(frames) != 1 {
		t.Fatalf("expected one frame before drain timeout, got %d", len(frames))
	}
	if len(speakingStates) != 2 || !speakingStates[0] || speakingStates[1] {
		t.Fatalf("expected speaking true/false toggle before timeout recovery, got %v", speakingStates)
	}
	if disconnectCalls != 1 {
		t.Fatalf("expected disconnect after drain timeout recovery, got %d", disconnectCalls)
	}
}

func TestTTSPlaybackBufferedUsesRealTransportConnectionWithPreSpeak(t *testing.T) {
	b, _, _, _, currentConfig := newPlaybackTestBot(t)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}
	opusSend := make(chan []byte, 4)
	forwarded := make(chan []byte, 1)
	speakingEvents := make(chan bool, 2)
	go func() {
		for packet := range opusSend {
			select {
			case forwarded <- append([]byte(nil), packet...):
			default:
			}
		}
	}()
	voice := &discordVoiceConnection{GuildID: "guild-1", OpusSend: opusSend}
	setPlaybackProofVoiceDeadChannel(t, voice, make(chan struct{}))
	joinSession := &transportJoinSession{joinVoiceFunc: func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordVoiceConnection, error) {
		return voice, nil
	}}
	b.newTTSVoiceAdapterFn = func() voiceAdapter {
		return &transportBackedVoiceAdapter{session: joinSession, wrapPreSpeakSensitive: true, speakingEvents: speakingEvents}
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-real-transport-buffered", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)

	expectSpeakingEvent(t, speakingEvents, true)
	select {
	case <-forwarded:
	case <-time.After(time.Second):
		t.Fatal("expected buffered playback to enqueue a real transport opus frame")
	}
	expectSpeakingEvent(t, speakingEvents, false)
}

func TestTTSPlaybackStreamingUsesRealTransportConnectionWithPreSpeak(t *testing.T) {
	b, synth, _, _, currentConfig := newPlaybackTestBot(t)
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		stream := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(stream)), ContentType: "audio/ogg"}, nil
	}
	opusSend := make(chan []byte, 4)
	forwarded := make(chan []byte, 1)
	speakingEvents := make(chan bool, 2)
	go func() {
		for packet := range opusSend {
			select {
			case forwarded <- append([]byte(nil), packet...):
			default:
			}
		}
	}()
	voice := &discordVoiceConnection{GuildID: "guild-1", OpusSend: opusSend}
	setPlaybackProofVoiceDeadChannel(t, voice, make(chan struct{}))
	joinSession := &transportJoinSession{joinVoiceFunc: func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordVoiceConnection, error) {
		return voice, nil
	}}
	b.newTTSVoiceAdapterFn = func() voiceAdapter {
		return &transportBackedVoiceAdapter{session: joinSession, wrapPreSpeakSensitive: true, speakingEvents: speakingEvents}
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-real-transport-stream", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)

	expectSpeakingEvent(t, speakingEvents, true)
	select {
	case <-forwarded:
	case <-time.After(time.Second):
		t.Fatal("expected streaming playback to enqueue a real transport opus frame")
	}
	expectSpeakingEvent(t, speakingEvents, false)
}

func TestPlaybackRoutesSupportedVoicesWithoutGoSideFallbackLoop(t *testing.T) {
	tests := []struct {
		name         string
		jobVoiceKey  string
		wantVoiceKey string
	}{
		{name: "empty resolves to edge female", jobVoiceKey: "", wantVoiceKey: tts.VoiceKeyEdgeFemale},
		{name: "invalid resolves to edge female", jobVoiceKey: "kr-custom", wantVoiceKey: tts.VoiceKeyEdgeFemale},
		{name: "legacy alias resolves to edge female", jobVoiceKey: tts.LegacyVoiceKeyKRDefault, wantVoiceKey: tts.VoiceKeyEdgeFemale},
		{name: "edge female stays edge female", jobVoiceKey: tts.VoiceKeyEdgeFemale, wantVoiceKey: tts.VoiceKeyEdgeFemale},
		{name: "edge male stays edge male", jobVoiceKey: tts.VoiceKeyEdgeMale, wantVoiceKey: tts.VoiceKeyEdgeMale},
		{name: "gtts ko stays gtts ko", jobVoiceKey: tts.VoiceKeyGTTSKo, wantVoiceKey: tts.VoiceKeyGTTSKo},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assertPlaybackVoiceKey(t, tc.jobVoiceKey, tc.wantVoiceKey)
		})
	}
}

func TestPlaybackSynthFailure(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	synth.streamErr = stdErrors.New("stream synth exploded")
	synth.synthErr = stdErrors.New("synth exploded")

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-synth-failure", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeMale, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")

	waitReadyCalls, waitReadyVoices, synthCalls, requests := synth.snapshot()
	if waitReadyCalls != 1 || synthCalls != 1 {
		t.Fatalf("expected one ready check and one buffered synth call, got %d/%d", waitReadyCalls, synthCalls)
	}
	if len(waitReadyVoices) != 1 || waitReadyVoices[0] != tts.VoiceKeyEdgeMale {
		t.Fatalf("expected ready check for %q, got %#v", tts.VoiceKeyEdgeMale, waitReadyVoices)
	}
	if len(requests) != 1 || requests[0].VoiceKey != tts.VoiceKeyEdgeMale || requests[0].AcceptOgg {
		t.Fatalf("expected one buffered synth request for %q, got %#v", tts.VoiceKeyEdgeMale, requests)
	}
	streamCalls, streamRequests := synth.streamSnapshot()
	if streamCalls != 0 || len(streamRequests) != 0 {
		t.Fatalf("expected no streaming synth attempt for buffered edge, got %d %#v", streamCalls, streamRequests)
	}
	assertLastSynthVoiceKey(t, synth, tts.VoiceKeyEdgeMale)
	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected voice join before synth failure, got %d", adapter.joinCallCount())
	}
	frames, _, disconnectCalls := conn.snapshot()
	if disconnectCalls != 1 {
		t.Fatalf("expected disconnect on synth failure, got %d", disconnectCalls)
	}
	if len(frames) != 0 {
		t.Fatalf("expected no opus frames after synth failure, got %d", len(frames))
	}
}

func TestPlaybackDoesNotLoopAcrossVoicesAfterSynthFailure(t *testing.T) {
	tests := []struct {
		name         string
		requestedKey string
		wantVoiceKey string
	}{
		{name: "edge female", requestedKey: tts.VoiceKeyEdgeFemale, wantVoiceKey: tts.VoiceKeyEdgeFemale},
		{name: "edge male", requestedKey: tts.VoiceKeyEdgeMale, wantVoiceKey: tts.VoiceKeyEdgeMale},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
			if canStreamTTSVoice(tc.wantVoiceKey) {
				synth.streamErr = stdErrors.New("stream synth failed")
			}
			synth.synthErr = stdErrors.New("synth failed")
			b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
				t.Fatal("encodeTTSAudio should not run after synth failure")
				return nil, nil
			}

			manager := b.getTTSSessionManager()
			t.Cleanup(manager.Shutdown)

			if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-no-fallback-" + tc.wantVoiceKey, AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tc.requestedKey, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
				t.Fatalf("enqueue returned error: %v", err)
			}
			awaitPlaybackSessionClear(t, manager, "guild-1")

			waitReadyCalls, waitReadyVoices, synthCalls, requests := synth.snapshot()
			if waitReadyCalls != 1 {
				t.Fatalf("expected exactly one ready check, got %d", waitReadyCalls)
			}
			if len(waitReadyVoices) != 1 || waitReadyVoices[0] != tc.wantVoiceKey {
				t.Fatalf("expected ready check for %q, got %#v", tc.wantVoiceKey, waitReadyVoices)
			}
			streamCalls, streamRequests := synth.streamSnapshot()
			if canStreamTTSVoice(tc.wantVoiceKey) {
				if streamCalls != 1 || len(streamRequests) != 1 {
					t.Fatalf("expected exactly one streaming synth attempt, got %d %#v", streamCalls, streamRequests)
				}
				if streamRequests[0].VoiceKey != tc.wantVoiceKey || !streamRequests[0].AcceptOgg {
					t.Fatalf("expected streaming synth request for %q with AcceptOgg, got %#v", tc.wantVoiceKey, streamRequests)
				}
				if synthCalls != 1 || len(requests) != 1 {
					t.Fatalf("expected one buffered synth attempt after stream fallback, got %d %#v", synthCalls, requests)
				}
				assertLastSynthVoiceKey(t, synth, tc.wantVoiceKey)
			} else {
				if synthCalls != 1 {
					t.Fatalf("expected exactly one synth attempt, got %d", synthCalls)
				}
				if len(requests) != 1 {
					t.Fatalf("expected exactly one synth request, got %d", len(requests))
				}
				assertLastSynthVoiceKey(t, synth, tc.wantVoiceKey)
				if streamCalls != 0 {
					t.Fatalf("expected no streaming synth attempt, got %d", streamCalls)
				}
			}
			if adapter.joinCallCount() != 1 {
				t.Fatalf("expected voice join before synth failure, got %d", adapter.joinCallCount())
			}
			frames, speakingStates, disconnectCalls := conn.snapshot()
			if disconnectCalls != 1 {
				t.Fatalf("expected disconnect on terminal synth failure, got %d", disconnectCalls)
			}
			if len(frames) != 0 {
				t.Fatalf("expected no opus frames when synth fails, got %d", len(frames))
			}
			if len(speakingStates) != 0 {
				t.Fatalf("expected no speaking toggle when synth fails, got %v", speakingStates)
			}
		})
	}
}

func TestPlaybackDoesNotRetryAcrossVoicesAfterFFmpegFailure(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(strings.NewReader("broken-stream")), ContentType: "audio/ogg"}, nil
	}
	synth.responses = []tts.SynthesizeResponse{{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"}}
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return nil, stdErrors.New("ffmpeg exploded")
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-no-retry-ffmpeg", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitTTSSessionKeptAfterJobDrop(t, manager, "guild-1", ttsSessionStateConnected)

	waitReadyCalls, waitReadyVoices, synthCalls, requests := synth.snapshot()
	if waitReadyCalls != 1 || synthCalls != 1 {
		t.Fatalf("expected exactly one ready check and one synth attempt, got %d/%d", waitReadyCalls, synthCalls)
	}
	if len(waitReadyVoices) != 1 || waitReadyVoices[0] != tts.VoiceKeyGTTSKo {
		t.Fatalf("expected a single ready check for %q, got %#v", tts.VoiceKeyGTTSKo, waitReadyVoices)
	}
	if len(requests) != 1 || requests[0].VoiceKey != tts.VoiceKeyGTTSKo || requests[0].AcceptOgg {
		t.Fatalf("expected a single synth request for %q, got %#v", tts.VoiceKeyGTTSKo, requests)
	}
	streamCalls, streamRequests := synth.streamSnapshot()
	if streamCalls != 1 || len(streamRequests) != 1 {
		t.Fatalf("expected one streaming attempt before fallback, got %d %#v", streamCalls, streamRequests)
	}
	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected one voice join before ffmpeg failure, got %d", adapter.joinCallCount())
	}
	frames, _, disconnectCalls := conn.snapshot()
	if len(frames) != 0 {
		t.Fatalf("expected no opus frames after ffmpeg failure, got %d", len(frames))
	}
	if disconnectCalls != 0 {
		t.Fatalf("expected job-scoped ffmpeg failure to keep the voice connection, got %d disconnects", disconnectCalls)
	}
}

func TestFFmpegOpusRunnerCommandAndPipes(t *testing.T) {
	wantArgs := []string{
		"-hide_banner", "-loglevel", "error", "-i", "pipe:0",
		"-ac", "2", "-ar", "48000", "-c:a", "libopus", "-frame_duration", "20",
		"-f", "ogg", "pipe:1",
	}
	commandCalls := 0
	runner := &ffmpegOpusRunner{commandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
		commandCalls++
		if name != "ffmpeg" || !slices.Equal(args, wantArgs) {
			t.Fatalf("command = %q %q, want ffmpeg %q", name, args, wantArgs)
		}
		return ffmpegOpusHelperCommand(ctx, "echo")
	}}

	wav := buildTestToneWAV(t, 20*time.Millisecond)
	wantOutput := append([]byte("encoded:"), wav...)
	got, err := runner.EncodeWAVToOggOpus(context.Background(), wav)
	if err != nil {
		t.Fatalf("EncodeWAVToOggOpus returned error: %v", err)
	}
	if commandCalls != 1 {
		t.Fatalf("command launched %d times, want once", commandCalls)
	}
	if !bytes.Equal(got, wantOutput) {
		t.Fatalf("helper output did not echo the exact WAV from stdin: got %d bytes, want %d bytes", len(got), len(wantOutput))
	}
}

func TestFFmpegOpusRunnerDistinguishesLaunchAndProcessFailures(t *testing.T) {
	t.Run("launch", func(t *testing.T) {
		missing := filepath.Join(t.TempDir(), "missing-ffmpeg")
		var cmd *exec.Cmd
		runner := &ffmpegOpusRunner{commandContext: func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
			cmd = exec.CommandContext(ctx, missing)
			return cmd
		}}
		audio, err := runner.EncodeWAVToOggOpus(context.Background(), nil)
		if audio != nil || err == nil || !strings.Contains(err.Error(), missing) {
			t.Fatalf("missing executable result = (%x, %v), want no audio and launch error for %q", audio, err, missing)
		}
		if cmd.ProcessState != nil {
			t.Fatalf("missing executable unexpectedly had process state: %v", cmd.ProcessState)
		}
	})

	t.Run("process", func(t *testing.T) {
		var cmd *exec.Cmd
		runner := &ffmpegOpusRunner{commandContext: func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
			cmd = ffmpegOpusHelperCommand(ctx, "fail")
			return cmd
		}}
		audio, err := runner.EncodeWAVToOggOpus(context.Background(), nil)
		if audio != nil || err == nil || err.Error() != "ffmpeg fixture rejected input" {
			t.Fatalf("failed process result = (%x, %v), want no audio and trimmed stderr", audio, err)
		}
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 17 {
			t.Fatalf("failed process state = %v, want exit code 17", cmd.ProcessState)
		}
	})
}

func TestFFmpegOpusRunnerCancelsRunningProcess(t *testing.T) {
	ready, signalReady, err := os.Pipe()
	if err != nil {
		t.Fatalf("create process readiness pipe: %v", err)
	}
	defer ready.Close()
	defer signalReady.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	readyResult := make(chan error, 1)
	go func() {
		var signal [1]byte
		_, err := io.ReadFull(ready, signal[:])
		if err == nil {
			cancel()
		}
		readyResult <- err
	}()

	var cmd *exec.Cmd
	runner := &ffmpegOpusRunner{commandContext: func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
		cmd = ffmpegOpusHelperCommand(ctx, "wait")
		cmd.ExtraFiles = []*os.File{signalReady}
		return cmd
	}}
	audio, err := runner.EncodeWAVToOggOpus(ctx, nil)
	_ = signalReady.Close()
	if readyErr := <-readyResult; readyErr != nil {
		t.Fatalf("child did not signal it was running before cancellation: %v", readyErr)
	}
	if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != -1 {
		t.Fatalf("canceled process state = %v, want a process killed by cancellation", cmd.ProcessState)
	}
	wantError := (&exec.ExitError{ProcessState: cmd.ProcessState}).Error()
	if audio != nil || err == nil || err.Error() != wantError {
		t.Fatalf("canceled process result = (%x, %v), want no audio and %q", audio, err, wantError)
	}
}

func ffmpegOpusHelperCommand(ctx context.Context, mode string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFFmpegOpusRunnerHelperProcess$")
	cmd.Env = append(os.Environ(), "POOLBOT_FFMPEG_OPUS_HELPER="+mode)
	return cmd
}

func TestFFmpegOpusRunnerHelperProcess(t *testing.T) {
	switch os.Getenv("POOLBOT_FFMPEG_OPUS_HELPER") {
	case "echo":
		input, err := io.ReadAll(os.Stdin)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stdout.Write(append([]byte("encoded:"), input...)); err != nil {
			t.Fatal(err)
		}
	case "fail":
		_, _ = io.WriteString(os.Stdout, "partial encoded audio")
		_, _ = io.WriteString(os.Stderr, " \nffmpeg fixture rejected input\n ")
		os.Exit(17)
	case "wait":
		ready := os.NewFile(3, "ffmpeg-helper-ready")
		if _, err := ready.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
		// Escape hatch if cancellation is broken; the parent cancels on readiness, not on a timer.
		time.Sleep(5 * time.Second)
	case "":
		return
	default:
		t.Fatal("unknown ffmpeg helper mode")
	}
	os.Exit(0)
}

func TestTTSPlaybackManagerHandlesConnectFailure(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	adapter.err = fmt.Errorf("join unavailable")

	readyStartedCh := make(chan struct{}, 1)
	synth.waitReadyFn = func(ctx context.Context, voiceKey string) error {
		select {
		case readyStartedCh <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-connect-failure", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}

	select {
	case <-readyStartedCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for readiness wait to start")
	}

	awaitPlaybackSessionClear(t, manager, "guild-1")

	waitReadyCalls, _, synthCalls, _ := synth.snapshot()
	if waitReadyCalls != 1 || synthCalls != 0 {
		t.Fatalf("expected ready wait and no synth before join failure, got %d/%d", waitReadyCalls, synthCalls)
	}
	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected one join attempt before failure, got %d", adapter.joinCallCount())
	}
	if conn.disconnectCount() != 0 {
		t.Fatalf("expected no disconnect without successful join, got %d", conn.disconnectCount())
	}
}

func TestTTSPlaybackManagerHandlesSpeakPermissionFailure(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	b.checkTTSPlaybackPermissionsFn = func(guildID, channelID string) error {
		return errTTSPlaybackSpeakPermission
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-speak-failure", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")

	waitReadyCalls, _, synthCalls, _ := synth.snapshot()
	if waitReadyCalls != 0 || synthCalls != 0 {
		t.Fatalf("expected no ready wait and no synth when speak permission check fails, got %d/%d", waitReadyCalls, synthCalls)
	}
	if adapter.joinCallCount() != 0 {
		t.Fatalf("expected no voice join when speak permission check fails, got %d", adapter.joinCallCount())
	}
	if conn.disconnectCount() != 0 {
		t.Fatalf("expected no disconnect when speak permission check fails before join, got %d", conn.disconnectCount())
	}
}

func TestTTSPlaybackManagerShutdownCancelsInFlightPlayback(t *testing.T) {
	b, _, _, _, currentConfig := newPlaybackTestBot(t)
	block := make(chan struct{})
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		<-block
		return nil, context.Canceled
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-shutdown", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
	manager.Shutdown()
	close(block)
	awaitPlaybackSessionClear(t, manager, "guild-1")
}

func TestTTSPlaybackManagerTimesOutWaitingForSidecarReady(t *testing.T) {
	b, synth, adapter, _, currentConfig := newPlaybackTestBot(t)
	synth.waitReadyErr = tts.ErrSynthServiceNotReady

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-sidecar-timeout", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")

	waitReadyCalls, _, _, _ := synth.snapshot()
	if waitReadyCalls != 1 {
		t.Fatalf("expected one ready wait, got %d", waitReadyCalls)
	}
	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected one overlapped join attempt on sidecar timeout, got %d", adapter.joinCallCount())
	}
}

func TestTTSPlaybackManagerDropsJobWhenConfigGenerationChangesBeforeFirstSend(t *testing.T) {
	TestRunTTSPlaybackJobRevalidatesAgainBeforeFirstSend(t)
}

func TestRunTTSPlaybackJobRevalidatesAgainBeforeFirstSend(t *testing.T) {
	b, _, adapter, conn, currentConfig := newPlaybackTestBot(t)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		currentConfig.ConfigGeneration++
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitTTSSessionKeptAfterJobDrop(t, manager, "guild-1", ttsSessionStateConnected)

	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected one join before revalidation failure, got %d", adapter.joinCallCount())
	}
	frames, speakingStates, disconnectCalls := conn.snapshot()
	if len(frames) != 0 {
		t.Fatalf("expected no opus frames after failed second revalidation, got %d", len(frames))
	}
	if len(speakingStates) != 0 {
		t.Fatalf("expected speaking to stay disabled, got %v", speakingStates)
	}
	if disconnectCalls != 0 {
		t.Fatalf("expected job-scoped second revalidation failure to keep the voice connection, got %d disconnects", disconnectCalls)
	}
}

func TestTTSPlaybackManagerPerformsFinalConfigRevalidationBeforeFirstOpusSend(t *testing.T) {
	TestRunTTSPlaybackJobRevalidatesAgainBeforeFirstSend(t)
}

func TestTTSPlaybackManagerDropsJobWhenAuthorMovedOutOfTargetVoiceChannel(t *testing.T) {
	TestRunTTSPlaybackJobDropsWhenAuthorMovedOutOfTargetVoiceChannel(t)
}

func TestTTSPlaybackManagerDropsJobWhenTargetVoiceChannelIsStageChannel(t *testing.T) {
	TestRunTTSPlaybackJobDropsWhenTargetVoiceChannelIsStageChannel(t)
}

func TestRunTTSPlaybackJobClearsSessionWhenSidecarNotReady(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	synth.waitReadyErr = tts.ErrSynthServiceNotReady

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")

	waitReadyCalls, _, synthCalls, _ := synth.snapshot()
	if waitReadyCalls != 1 || synthCalls != 0 {
		t.Fatalf("expected one ready wait and no synth, got %d/%d", waitReadyCalls, synthCalls)
	}
	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected one overlapped join attempt when sidecar is not ready, got %d", adapter.joinCallCount())
	}
	if conn.disconnectCount() != 1 {
		t.Fatalf("expected disconnect after overlapped join on sidecar-not-ready failure, got %d", conn.disconnectCount())
	}
}

func TestTTSPlaybackManagerClearsSessionWhenSidecarReadinessFails(t *testing.T) {
	TestRunTTSPlaybackJobClearsSessionWhenSidecarNotReady(t)
}

func TestRunTTSPlaybackJobDropsWhenAuthorLeftTargetVoiceChannel(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	setSessionGuildVoiceStates(t, testRuntimeSession(b.runtime), "guild-1")

	var playbackErr error
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		playbackErr = b.runTTSPlaybackJob(ctx, control, job)
		return playbackErr
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-author-left", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitTTSSessionKeptAfterJobDrop(t, manager, "guild-1", ttsSessionStateIdle)

	if !stdErrors.Is(playbackErr, errTTSPlaybackAuthorLeft) {
		t.Fatalf("expected author-left drop, got %v", playbackErr)
	}
	waitReadyCalls, _, synthCalls, _ := synth.snapshot()
	if waitReadyCalls != 0 || synthCalls != 0 {
		t.Fatalf("expected no sidecar calls on author-left drop, got %d ready / %d synth", waitReadyCalls, synthCalls)
	}
	if adapter.joinCallCount() != 0 {
		t.Fatalf("expected no voice join on author-left drop, got %d", adapter.joinCallCount())
	}
	if conn.disconnectCount() != 0 {
		t.Fatalf("expected no disconnect on author-left drop, got %d", conn.disconnectCount())
	}
}

func TestRunTTSPlaybackJobDropsWhenAuthorMovedOutOfTargetVoiceChannel(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	setSessionGuildVoiceStates(t, testRuntimeSession(b.runtime), "guild-1", &discordVoiceState{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-2"})

	var playbackErr error
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		playbackErr = b.runTTSPlaybackJob(ctx, control, job)
		return playbackErr
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-author-moved", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitTTSSessionKeptAfterJobDrop(t, manager, "guild-1", ttsSessionStateIdle)

	if !stdErrors.Is(playbackErr, errTTSPlaybackAuthorMoved) {
		t.Fatalf("expected author-moved drop, got %v", playbackErr)
	}
	waitReadyCalls, _, synthCalls, _ := synth.snapshot()
	if waitReadyCalls != 0 || synthCalls != 0 {
		t.Fatalf("expected no sidecar calls on author-moved drop, got %d ready / %d synth", waitReadyCalls, synthCalls)
	}
	if adapter.joinCallCount() != 0 {
		t.Fatalf("expected no voice join on author-moved drop, got %d", adapter.joinCallCount())
	}
	if conn.disconnectCount() != 0 {
		t.Fatalf("expected no disconnect on author-moved drop, got %d", conn.disconnectCount())
	}
}

func TestRunTTSPlaybackJobDropsWhenTargetVoiceChannelIsStageChannel(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	setSessionGuildVoiceStates(t, testRuntimeSession(b.runtime), "guild-1", &discordVoiceState{GuildID: "guild-1", UserID: "author-1", ChannelID: "stage-1"})
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		switch channelID {
		case "stage-1":
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildStageVoice}, nil
		default:
			return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
		}
	}

	var playbackErr error
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		playbackErr = b.runTTSPlaybackJob(ctx, control, job)
		return playbackErr
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stage-channel", AuthorID: "author-1", TargetVoiceChannelID: "stage-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitTTSSessionKeptAfterJobDrop(t, manager, "guild-1", ttsSessionStateIdle)

	if !stdErrors.Is(playbackErr, errTTSPlaybackAuthorUnavailable) {
		t.Fatalf("expected stage-channel drop, got %v", playbackErr)
	}
	waitReadyCalls, _, synthCalls, _ := synth.snapshot()
	if waitReadyCalls != 0 || synthCalls != 0 {
		t.Fatalf("expected no sidecar calls on stage-channel drop, got %d ready / %d synth", waitReadyCalls, synthCalls)
	}
	if adapter.joinCallCount() != 0 {
		t.Fatalf("expected no voice join on stage-channel drop, got %d", adapter.joinCallCount())
	}
	if conn.disconnectCount() != 0 {
		t.Fatalf("expected no disconnect on stage-channel drop, got %d", conn.disconnectCount())
	}
}

func TestRunTTSPlaybackJobSendsPunctuationOnlyNormalizedTextToSynth(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...), nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-punctuation-only", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "=."}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}

	awaitPlaybackFramesCount(t, conn, 1)

	waitReadyCalls, waitReadyVoices, synthCalls, requests := synth.snapshot()
	if waitReadyCalls != 1 || len(waitReadyVoices) != 1 || waitReadyVoices[0] != tts.VoiceKeyEdgeFemale {
		t.Fatalf("expected one readiness check for punctuation-only text, got calls=%d voices=%#v", waitReadyCalls, waitReadyVoices)
	}
	if synthCalls != 1 || len(requests) != 1 {
		t.Fatalf("expected one synth call for punctuation-only text, got calls=%d requests=%#v", synthCalls, requests)
	}
	if requests[0].Text != "=." {
		t.Fatalf("expected punctuation-only text to reach synth unchanged, got %#v", requests[0])
	}
	streamCalls, streamRequests := synth.streamSnapshot()
	if streamCalls != 0 || len(streamRequests) != 0 {
		t.Fatalf("expected no streaming synth calls for edge punctuation-only text, got %d %#v", streamCalls, streamRequests)
	}
	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected voice join for punctuation-only text, got %d", adapter.joinCallCount())
	}
	if conn.disconnectCount() != 0 {
		t.Fatalf("expected no disconnect for punctuation-only text, got %d", conn.disconnectCount())
	}
}

func TestTTSPlaybackManagerSkipsStreamingTypedRejectionWithoutBufferedFallback(t *testing.T) {
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...), nil
	}
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		if req.MessageID != "job-stream-rejected" {
			t.Fatalf("unexpected streaming request after typed rejection: %#v", req)
		}
		return nil, &tts.HTTPStatusError{Operation: "synthesize-stream", StatusCode: 400, Body: `{"code":"model_rejected"}`}
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-stream-rejected", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "stream rejected"}); err != nil {
		t.Fatalf("enqueue rejected job returned error: %v", err)
	}
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-next", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "다음"}); err != nil {
		t.Fatalf("enqueue next job returned error: %v", err)
	}

	awaitPlaybackFramesCount(t, conn, 1)

	streamCalls, streamRequests := synth.streamSnapshot()
	if streamCalls != 1 || len(streamRequests) != 1 || streamRequests[0].MessageID != "job-stream-rejected" {
		t.Fatalf("expected only the rejected job to attempt streaming, got calls=%d requests=%#v", streamCalls, streamRequests)
	}
	_, _, synthCalls, requests := synth.snapshot()
	if synthCalls != 1 || len(requests) != 1 || requests[0].MessageID != "job-next" {
		t.Fatalf("expected typed streaming rejection to skip buffered fallback and synthesize only next job, got calls=%d requests=%#v", synthCalls, requests)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
}

func TestRunTTSPlaybackJobDropsWhitespaceOnlyNormalizedTextWithoutSynth(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-whitespace-only", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyGTTSKo, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: " \t \n "}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		state, _, queueDepth, _, ok := manager.sessionSnapshot("guild-1")
		if ok && state == ttsSessionStateIdle && queueDepth == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	state, _, queueDepth, _, ok := manager.sessionSnapshot("guild-1")
	if !ok || state != ttsSessionStateIdle || queueDepth != 0 {
		t.Fatalf("expected whitespace-only job to drain without disconnect, got state=%s queue=%d exists=%t", state, queueDepth, ok)
	}

	waitReadyCalls, _, synthCalls, requests := synth.snapshot()
	if waitReadyCalls != 0 || synthCalls != 0 || len(requests) != 0 {
		t.Fatalf("expected no readiness or synth calls for whitespace-only text, got ready=%d synth=%d requests=%#v", waitReadyCalls, synthCalls, requests)
	}
	streamCalls, streamRequests := synth.streamSnapshot()
	if streamCalls != 0 || len(streamRequests) != 0 {
		t.Fatalf("expected no streaming synth calls for whitespace-only text, got %d %#v", streamCalls, streamRequests)
	}
	if adapter.joinCallCount() != 0 {
		t.Fatalf("expected no voice join for whitespace-only text, got %d", adapter.joinCallCount())
	}
	if conn.disconnectCount() != 0 {
		t.Fatalf("expected no disconnect for whitespace-only text, got %d", conn.disconnectCount())
	}
}

func newPlaybackTestBot(t *testing.T) (*Bot, *stubTTSSynthClient, *stubVoiceAdapter, *playbackVoiceConnection, *models.TTSChannel) {
	t.Helper()
	conn := &playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	b, synth, adapter, currentConfig := newPlaybackTestBotWithConnection(t, conn)
	return b, synth, adapter, conn, currentConfig
}

func newPlaybackTestBotWithConnection(t *testing.T, conn voiceConnection) (*Bot, *stubTTSSynthClient, *stubVoiceAdapter, *models.TTSChannel) {
	t.Helper()
	setTTSPlaybackSpeakingBoundaryWaitForTest(t, func(ctx context.Context, delay time.Duration) error { return nil })

	b := newTestBot()
	b.config = &config.Config{
		TTSSynthBaseURL:        "http://tts-server.local",
		TTSReadyTimeout:        50 * time.Millisecond,
		TTSSynthTimeout:        time.Second,
		OpusEncoderTimeout:     time.Second,
		TTSPlaybackIdleTimeout: time.Hour,
	}
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "poolbot", Username: "PoolBot"}
	bindTestDiscordSession(b, session)
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-1"}}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
	}
	b.checkTTSPlaybackPermissionsFn = func(guildID, channelID string) error {
		return nil
	}

	self := "poolbot"
	config := &models.TTSChannel{GuildID: "guild-1", ExternalBotUserID: &self, ConfigGeneration: 7, Enabled: true}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return config, nil
	}

	synth := &stubTTSSynthClient{audio: []byte("RIFF....WAVE")}
	b.newTTSSynthClientFn = func() ttsSynthClient {
		return newCachedTTSSynthClient(synth, b.config.TTSSynthBaseURL, b.ttsReadinessCache)
	}
	adapter := &stubVoiceAdapter{conn: conn}
	b.newTTSVoiceAdapterFn = func() voiceAdapter { return adapter }

	return b, synth, adapter, config
}

func setTTSPlaybackFrameWaitForTest(t *testing.T, waitFn func(context.Context, time.Duration) error) {
	t.Helper()
	ttsPlaybackFrameWaitMu.Lock()
	previous := ttsPlaybackFrameWait
	ttsPlaybackFrameWait = waitFn
	ttsPlaybackFrameWaitMu.Unlock()
	t.Cleanup(func() {
		ttsPlaybackFrameWaitMu.Lock()
		ttsPlaybackFrameWait = previous
		ttsPlaybackFrameWaitMu.Unlock()
	})
}

func setTTSPlaybackFirstSendTimeoutForTest(t *testing.T, timeout time.Duration) {
	t.Helper()
	ttsPlaybackFirstSendTimeoutMu.Lock()
	previous := ttsPlaybackFirstSendTimeout
	ttsPlaybackFirstSendTimeout = timeout
	ttsPlaybackFirstSendTimeoutMu.Unlock()
	t.Cleanup(func() {
		ttsPlaybackFirstSendTimeoutMu.Lock()
		ttsPlaybackFirstSendTimeout = previous
		ttsPlaybackFirstSendTimeoutMu.Unlock()
	})
}

func setTTSPlaybackSpeakingBoundaryWaitForTest(t *testing.T, waitFn func(context.Context, time.Duration) error) {
	t.Helper()
	ttsPlaybackSpeakingBoundaryWaitMu.Lock()
	previous := ttsPlaybackSpeakingBoundaryWait
	ttsPlaybackSpeakingBoundaryWait = waitFn
	ttsPlaybackSpeakingBoundaryWaitMu.Unlock()
	t.Cleanup(func() {
		ttsPlaybackSpeakingBoundaryWaitMu.Lock()
		ttsPlaybackSpeakingBoundaryWait = previous
		ttsPlaybackSpeakingBoundaryWaitMu.Unlock()
	})
}

func awaitPlaybackState(t *testing.T, manager *ttsSessionManager, guildID string, expected ttsSessionState) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		state, _, _, _, ok := manager.sessionSnapshot(guildID)
		if ok && state == expected {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	state, _, _, _, ok := manager.sessionSnapshot(guildID)
	t.Fatalf("expected session state %s, got state=%s exists=%t", expected, state, ok)
}

func awaitPlaybackSessionClear(t *testing.T, manager *ttsSessionManager, guildID string) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		_, _, _, _, ok := manager.sessionSnapshot(guildID)
		if !ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected playback session to be cleared")
}

func awaitPlaybackFramesCount(t *testing.T, conn *playbackVoiceConnection, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		frames, _, _ := conn.snapshot()
		if len(frames) >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	frames, _, _ := conn.snapshot()
	t.Fatalf("expected at least %d playback frames, got %d", want, len(frames))
}

func awaitPlaybackSpeakingStates(t *testing.T, conn *playbackVoiceConnection, want []bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		_, speakingStates, _ := conn.snapshot()
		if reflect.DeepEqual(speakingStates, want) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	_, speakingStates, _ := conn.snapshot()
	t.Fatalf("expected playback speaking states %v, got %v", want, speakingStates)
}

func awaitPlaybackDisconnectCount(t *testing.T, conn *playbackVoiceConnection, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if got := conn.disconnectCount(); got >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected at least %d disconnects, got %d", want, conn.disconnectCount())
}

type stubTTSSynthClient struct {
	mu                 sync.Mutex
	waitReadyCalls     int
	waitReadyVoice     []string
	synthCalls         int
	streamCalls        int
	waitReadyFn        func(context.Context, string) error
	waitReadyErr       error
	synthErr           error
	streamErr          error
	audio              []byte
	contentType        string
	streamContentType  string
	sidecarTranscodeMS int64
	requests           []tts.SynthesizeRequest
	streamRequests     []tts.SynthesizeRequest
	responses          []tts.SynthesizeResponse
	streamResponseFn   func(context.Context, tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error)
}

func (c *stubTTSSynthClient) WaitReady(ctx context.Context, voiceKey string) error {
	c.mu.Lock()
	c.waitReadyCalls++
	c.waitReadyVoice = append(c.waitReadyVoice, voiceKey)
	waitReadyErr := c.waitReadyErr
	waitReadyFn := c.waitReadyFn
	c.mu.Unlock()
	if waitReadyFn != nil {
		return waitReadyFn(ctx, voiceKey)
	}
	return waitReadyErr
}

func (c *stubTTSSynthClient) Synthesize(_ context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeResponse, error) {
	c.mu.Lock()
	c.synthCalls++
	c.requests = append(c.requests, req)
	synthErr := c.synthErr
	audio := append([]byte(nil), c.audio...)
	contentType := c.contentType
	sidecarTranscodeMS := c.sidecarTranscodeMS
	var response *tts.SynthesizeResponse
	if len(c.responses) > 0 {
		next := c.responses[0]
		c.responses = append([]tts.SynthesizeResponse(nil), c.responses[1:]...)
		response = &tts.SynthesizeResponse{Audio: append([]byte(nil), next.Audio...), ContentType: next.ContentType, SidecarTranscodeMS: next.SidecarTranscodeMS}
	}
	c.mu.Unlock()
	if synthErr != nil {
		return nil, synthErr
	}
	if response != nil {
		return response, nil
	}
	return &tts.SynthesizeResponse{Audio: audio, ContentType: contentType, SidecarTranscodeMS: sidecarTranscodeMS}, nil
}

func (c *stubTTSSynthClient) SynthesizeStream(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
	c.mu.Lock()
	c.streamCalls++
	c.streamRequests = append(c.streamRequests, req)
	streamErr := c.streamErr
	streamContentType := c.streamContentType
	sidecarTranscodeMS := c.sidecarTranscodeMS
	streamResponseFn := c.streamResponseFn
	c.mu.Unlock()
	if streamResponseFn != nil {
		return streamResponseFn(ctx, req)
	}
	if streamErr != nil {
		return nil, streamErr
	}
	if streamContentType == "" {
		streamContentType = "audio/ogg"
	}
	return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(nil)), ContentType: streamContentType, SidecarTranscodeMS: sidecarTranscodeMS}, nil
}

func (c *stubTTSSynthClient) snapshot() (int, []string, int, []tts.SynthesizeRequest) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.waitReadyCalls, append([]string(nil), c.waitReadyVoice...), c.synthCalls, append([]tts.SynthesizeRequest(nil), c.requests...)
}

func (c *stubTTSSynthClient) streamSnapshot() (int, []tts.SynthesizeRequest) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.streamCalls, append([]tts.SynthesizeRequest(nil), c.streamRequests...)
}

func assertPlaybackVoiceKey(t *testing.T, jobVoiceKey, wantVoiceKey string) {
	t.Helper()
	// Go playback is pass-through here: it should make one synth request to the sidecar
	// and must not add its own provider fallback loop.
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return append(buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), buildTestOggPage(1, 1, 0, []byte{2}, []byte{0x04, 0x05})...), nil
	}
	if wantVoiceKey == tts.VoiceKeyGTTSKo {
		conn.forcePreSignalFn = func() bool { return true }
	}
	if canStreamTTSVoice(wantVoiceKey) {
		synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
			return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), append(buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), buildTestOggPage(1, 2, 0, []byte{2}, []byte{0x04, 0x05})...)...))), ContentType: "audio/ogg"}, nil
		}
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-voice-key-" + wantVoiceKey, AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: jobVoiceKey, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackFramesCount(t, conn, 2)

	deadline := time.Now().Add(time.Second)
	var waitReadyCalls int
	var waitReadyVoices []string
	var synthCalls int
	var requests []tts.SynthesizeRequest
	var streamCalls int
	var streamRequests []tts.SynthesizeRequest
	var frames [][]byte
	var speakingStates []bool
	var disconnectCalls int
	for time.Now().Before(deadline) {
		waitReadyCalls, waitReadyVoices, synthCalls, requests = synth.snapshot()
		streamCalls, streamRequests = synth.streamSnapshot()
		frames, speakingStates, disconnectCalls = conn.snapshot()
		if canStreamTTSVoice(wantVoiceKey) {
			if waitReadyCalls == 1 && len(waitReadyVoices) == 1 && streamCalls == 1 && len(streamRequests) == 1 && synthCalls == 0 && len(requests) == 0 && adapter.joinCallCount() == 1 && len(frames) == 2+ttsPlaybackTerminalSilenceFrameCount && len(speakingStates) == 2 && disconnectCalls == 0 {
				break
			}
		} else if waitReadyCalls == 1 && len(waitReadyVoices) == 1 && synthCalls == 1 && len(requests) == 1 && streamCalls == 0 && adapter.joinCallCount() == 1 && len(frames) == 2+ttsPlaybackTerminalSilenceFrameCount && len(speakingStates) == 2 && disconnectCalls == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if waitReadyCalls != 1 {
		t.Fatalf("expected one ready check, got %d", waitReadyCalls)
	}
	if len(waitReadyVoices) != 1 || waitReadyVoices[0] != wantVoiceKey {
		t.Fatalf("expected ready check for %q, got %#v", wantVoiceKey, waitReadyVoices)
	}
	if canStreamTTSVoice(wantVoiceKey) {
		if streamCalls != 1 || len(streamRequests) != 1 {
			t.Fatalf("expected one streaming synth request, got %d %#v", streamCalls, streamRequests)
		}
		if streamRequests[0].VoiceKey != wantVoiceKey {
			t.Fatalf("expected streaming synth voice key %q, got %#v", wantVoiceKey, streamRequests)
		}
		if synthCalls != 0 || len(requests) != 0 {
			t.Fatalf("expected buffered synth to stay unused, got %d %#v", synthCalls, requests)
		}
	} else {
		if synthCalls != 1 {
			t.Fatalf("expected one synth call, got %d", synthCalls)
		}
		if len(requests) != 1 {
			t.Fatalf("expected exactly one synth request, got %d", len(requests))
		}
		assertLastSynthVoiceKey(t, synth, wantVoiceKey)
		if streamCalls != 0 {
			t.Fatalf("expected no streaming synth request, got %d", streamCalls)
		}
	}
	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected one voice join, got %d", adapter.joinCallCount())
	}
	if len(frames) != 2+ttsPlaybackTerminalSilenceFrameCount {
		t.Fatalf("expected two opus frames plus terminal silence frames after successful playback, got %d", len(frames))
	}
	if len(speakingStates) != 2 || !speakingStates[0] || speakingStates[1] {
		t.Fatalf("expected speaking true/false toggle, got %v", speakingStates)
	}
	if disconnectCalls != 0 {
		t.Fatalf("expected connection to stay alive after successful playback, got %d disconnects", disconnectCalls)
	}
}

func assertLastSynthVoiceKey(t *testing.T, synth *stubTTSSynthClient, wantVoiceKey string) {
	t.Helper()
	_, _, _, requests := synth.snapshot()
	if len(requests) == 0 {
		t.Fatal("expected synth request to be recorded")
	}
	gotVoiceKey := requests[len(requests)-1].VoiceKey
	if gotVoiceKey != wantVoiceKey {
		t.Fatalf("expected synth voice key %q, got %q", wantVoiceKey, gotVoiceKey)
	}
}

type stubVoiceAdapter struct {
	mu        sync.Mutex
	joinCalls int
	joinFn    func(context.Context, string, string, bool, bool) (voiceConnection, error)
	conn      voiceConnection
	err       error
}

func (a *stubVoiceAdapter) Join(ctx context.Context, guildID, channelID string, mute, deaf bool) (voiceConnection, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.joinCalls++
	joinFn := a.joinFn
	if a.err != nil {
		return nil, a.err
	}
	if joinFn != nil {
		return joinFn(ctx, guildID, channelID, mute, deaf)
	}
	return a.conn, nil
}

func (a *stubVoiceAdapter) joinCallCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.joinCalls
}

type playbackVoiceConnection struct {
	mu               sync.Mutex
	guildID          string
	channelID        string
	speakingStates   []bool
	frames           [][]byte
	disconnectCalls  int
	speakingFn       func(bool) error
	sendFrameFn      func(context.Context, []byte) error
	pendingFramesFn  func() int
	delaySpeakingFn  func() bool
	forcePreSignalFn func() bool
	resetTimingFn    func()
	timingSnapshotFn func() ttsTransportTimingSnapshot
	disconnectFn     func() error
}

func (c *playbackVoiceConnection) GuildID() string   { return c.guildID }
func (c *playbackVoiceConnection) ChannelID() string { return c.channelID }
func (c *playbackVoiceConnection) Speaking(state bool) error {
	c.mu.Lock()
	speakingFn := c.speakingFn
	c.mu.Unlock()
	if speakingFn != nil {
		if err := speakingFn(state); err != nil {
			return err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.speakingStates = append(c.speakingStates, state)
	return nil
}
func (c *playbackVoiceConnection) SendOpusFrame(ctx context.Context, frame []byte) error {
	c.mu.Lock()
	sendFrameFn := c.sendFrameFn
	c.mu.Unlock()
	if sendFrameFn != nil {
		return sendFrameFn(ctx, frame)
	}
	c.mu.Lock()
	c.frames = append(c.frames, append([]byte(nil), frame...))
	c.mu.Unlock()
	return nil
}
func (c *playbackVoiceConnection) Disconnect() error {
	c.mu.Lock()
	disconnectFn := c.disconnectFn
	c.disconnectCalls++
	c.mu.Unlock()
	if disconnectFn != nil {
		return disconnectFn()
	}
	return nil
}

func (c *playbackVoiceConnection) PendingOpusFrames() int {
	c.mu.Lock()
	pendingFramesFn := c.pendingFramesFn
	c.mu.Unlock()
	if pendingFramesFn != nil {
		return pendingFramesFn()
	}
	return 0
}

func (c *playbackVoiceConnection) DelaySpeakingUntilFirstOpusSend() bool {
	c.mu.Lock()
	delaySpeakingFn := c.delaySpeakingFn
	c.mu.Unlock()
	if delaySpeakingFn != nil {
		return delaySpeakingFn()
	}
	return false
}

func (c *playbackVoiceConnection) ForcePreSignalTTSPlaybackSpeaking() bool {
	c.mu.Lock()
	forcePreSignalFn := c.forcePreSignalFn
	c.mu.Unlock()
	if forcePreSignalFn != nil {
		return forcePreSignalFn()
	}
	return false
}

func (c *playbackVoiceConnection) ResetTTSPlaybackObservability() {
	c.mu.Lock()
	resetTimingFn := c.resetTimingFn
	c.mu.Unlock()
	if resetTimingFn != nil {
		resetTimingFn()
	}
}

func (c *playbackVoiceConnection) TTSTransportTimingSnapshot() ttsTransportTimingSnapshot {
	c.mu.Lock()
	timingSnapshotFn := c.timingSnapshotFn
	c.mu.Unlock()
	if timingSnapshotFn != nil {
		return timingSnapshotFn()
	}
	return ttsTransportTimingSnapshot{}
}

func (c *playbackVoiceConnection) snapshot() ([][]byte, []bool, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	frames := make([][]byte, len(c.frames))
	for i := range c.frames {
		frames[i] = append([]byte(nil), c.frames[i]...)
	}
	return frames, append([]bool(nil), c.speakingStates...), c.disconnectCalls
}

func (c *playbackVoiceConnection) disconnectCount() int {
	_, _, disconnectCalls := c.snapshot()
	return disconnectCalls
}

type playbackInternalSpeakingConnection struct {
	playbackVoiceConnection
}

func (c *playbackInternalSpeakingConnection) HandlesOwnSpeaking() bool {
	return true
}

func playbackProofCommandContext(t *testing.T) func(context.Context, string, ...string) *exec.Cmd {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err == nil {
		return exec.CommandContext
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skipf("ffmpeg not available and docker missing: %v", err)
	}
	if err := exec.Command("docker", "image", "inspect", "poolbot-poolbot").Run(); err != nil {
		t.Skipf("ffmpeg not available and poolbot-poolbot image missing: %v", err)
	}
	return func(ctx context.Context, name string, args ...string) *exec.Cmd {
		if name != "ffmpeg" {
			return exec.CommandContext(ctx, name, args...)
		}
		dockerArgs := append([]string{"run", "--rm", "-i", "--entrypoint", "ffmpeg", "poolbot-poolbot"}, args...)
		return exec.CommandContext(ctx, "docker", dockerArgs...)
	}
}

type playbackProofJoinSession struct {
	mu            sync.Mutex
	joinCalls     []playbackProofJoinCall
	joinVoiceFunc func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordVoiceConnection, error)
}

type playbackProofJoinCall struct {
	guildID   string
	channelID string
	mute      bool
	deaf      bool
}

type transportJoinSession struct {
	joinVoiceFunc func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordVoiceConnection, error)
}

func (s *transportJoinSession) ChannelVoiceJoin(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordVoiceConnection, error) {
	if s != nil && s.joinVoiceFunc != nil {
		return s.joinVoiceFunc(ctx, guildID, channelID, mute, deaf)
	}
	return nil, nil
}

type testVoiceJoinSession interface {
	ChannelVoiceJoin(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordVoiceConnection, error)
}

type transportBackedVoiceAdapter struct {
	session               testVoiceJoinSession
	wrapPreSpeakSensitive bool
	speakingEvents        chan<- bool
}

func (a *transportBackedVoiceAdapter) Join(ctx context.Context, guildID, channelID string, mute, deaf bool) (voiceConnection, error) {
	if a == nil || a.session == nil {
		return nil, fmt.Errorf("voice join session is nil")
	}
	voice, err := a.session.ChannelVoiceJoin(ctx, guildID, channelID, mute, deaf)
	if err != nil {
		return nil, err
	}
	if voice == nil {
		return nil, fmt.Errorf("voice connection is nil")
	}
	conn := &transportBackedVoiceConnection{
		voice:          voice,
		guildID:        guildID,
		channelID:      channelID,
		forcePreSignal: a.wrapPreSpeakSensitive,
	}
	if a.wrapPreSpeakSensitive {
		return &preSpeakSensitiveVoiceConnection{inner: conn, speakingEvents: a.speakingEvents}, nil
	}
	return conn, nil
}

type transportBackedVoiceConnection struct {
	voice          *discordVoiceConnection
	guildID        string
	channelID      string
	forcePreSignal bool
}

func (c *transportBackedVoiceConnection) GuildID() string {
	if c == nil {
		return ""
	}
	return c.guildID
}

func (c *transportBackedVoiceConnection) ChannelID() string {
	if c == nil {
		return ""
	}
	return c.channelID
}

func (c *transportBackedVoiceConnection) Speaking(bool) error {
	return nil
}

func (c *transportBackedVoiceConnection) SendOpusFrame(ctx context.Context, frame []byte) error {
	if c == nil || c.voice == nil {
		return fmt.Errorf("voice connection is nil")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case c.voice.OpusSend <- append([]byte(nil), frame...):
		return nil
	}
}

func (c *transportBackedVoiceConnection) Disconnect() error {
	return nil
}

func (c *transportBackedVoiceConnection) DelaySpeakingUntilFirstOpusSend() bool {
	return false
}

func (c *transportBackedVoiceConnection) ForcePreSignalTTSPlaybackSpeaking() bool {
	if c == nil {
		return false
	}
	return c.forcePreSignal
}

func (c *transportBackedVoiceConnection) PendingOpusFrames() int {
	return 0
}

type preSpeakSensitiveVoiceConnection struct {
	inner          voiceConnection
	speakingEvents chan<- bool
}

func (c *preSpeakSensitiveVoiceConnection) GuildID() string {
	if c == nil || c.inner == nil {
		return ""
	}
	return c.inner.GuildID()
}

func (c *preSpeakSensitiveVoiceConnection) ChannelID() string {
	if c == nil || c.inner == nil {
		return ""
	}
	return c.inner.ChannelID()
}

func (c *preSpeakSensitiveVoiceConnection) Speaking(state bool) error {
	if c == nil || c.inner == nil {
		return nil
	}
	if c.speakingEvents != nil {
		select {
		case c.speakingEvents <- state:
		default:
		}
	}
	return nil
}

func (c *preSpeakSensitiveVoiceConnection) SendOpusFrame(ctx context.Context, frame []byte) error {
	if c == nil || c.inner == nil {
		return fmt.Errorf("inner voice connection is nil")
	}
	return c.inner.SendOpusFrame(ctx, frame)
}

func (c *preSpeakSensitiveVoiceConnection) Disconnect() error {
	if c == nil || c.inner == nil {
		return nil
	}
	return c.inner.Disconnect()
}

func (c *preSpeakSensitiveVoiceConnection) DelaySpeakingUntilFirstOpusSend() bool {
	if delayedConn, ok := c.inner.(interface{ DelaySpeakingUntilFirstOpusSend() bool }); ok {
		return delayedConn.DelaySpeakingUntilFirstOpusSend()
	}
	return false
}

func (c *preSpeakSensitiveVoiceConnection) ForcePreSignalTTSPlaybackSpeaking() bool {
	if preSignalConn, ok := c.inner.(interface{ ForcePreSignalTTSPlaybackSpeaking() bool }); ok {
		return preSignalConn.ForcePreSignalTTSPlaybackSpeaking()
	}
	return false
}

func (c *preSpeakSensitiveVoiceConnection) PendingOpusFrames() int {
	if pendingConn, ok := c.inner.(interface{ PendingOpusFrames() int }); ok {
		return pendingConn.PendingOpusFrames()
	}
	return 0
}

func (s *playbackProofJoinSession) ChannelVoiceJoin(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordVoiceConnection, error) {
	s.mu.Lock()
	s.joinCalls = append(s.joinCalls, playbackProofJoinCall{guildID: guildID, channelID: channelID, mute: mute, deaf: deaf})
	joinVoiceFunc := s.joinVoiceFunc
	s.mu.Unlock()
	if joinVoiceFunc != nil {
		return joinVoiceFunc(ctx, guildID, channelID, mute, deaf)
	}
	return nil, nil
}

func (s *playbackProofJoinSession) snapshotJoinCalls() []playbackProofJoinCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]playbackProofJoinCall(nil), s.joinCalls...)
}

func setPlaybackProofVoiceDeadChannel(t *testing.T, voice *discordVoiceConnection, dead <-chan struct{}) {
	t.Helper()
	field := reflect.ValueOf(voice).Elem().FieldByName("Dead")
	if !field.IsValid() {
		return
	}
	if !field.CanSet() || field.Kind() != reflect.Chan {
		t.Fatalf("voice connection Dead field has unexpected shape in playback proof: settable=%t kind=%s", field.CanSet(), field.Kind())
	}
	field.Set(reflect.ValueOf(dead))
}

func expectSpeakingEvent(t *testing.T, events <-chan bool, want bool) {
	t.Helper()
	select {
	case got := <-events:
		if got != want {
			t.Fatalf("expected speaking event %t, got %t", want, got)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for speaking event %t", want)
	}
}

type streamChunk struct {
	delay time.Duration
	data  []byte
}

type scriptedStreamBody struct {
	mu     sync.Mutex
	index  int
	parts  []streamChunk
	onEOF  func()
	closed bool
}

func newScriptedStreamBody(parts ...streamChunk) *scriptedStreamBody {
	cloned := make([]streamChunk, 0, len(parts))
	for _, part := range parts {
		cloned = append(cloned, streamChunk{delay: part.delay, data: append([]byte(nil), part.data...)})
	}
	return &scriptedStreamBody{parts: cloned}
}

func (b *scriptedStreamBody) Read(p []byte) (int, error) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return 0, io.EOF
	}
	if b.index >= len(b.parts) {
		onEOF := b.onEOF
		b.mu.Unlock()
		if onEOF != nil {
			onEOF()
		}
		return 0, io.EOF
	}
	part := b.parts[b.index]
	b.index++
	b.mu.Unlock()
	if part.delay > 0 {
		time.Sleep(part.delay)
	}
	return copy(p, part.data), nil
}

func (b *scriptedStreamBody) Close() error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	return nil
}

type blockingStreamBody struct {
	closed      chan struct{}
	readEntered chan struct{}
	readOnce    sync.Once
	once        sync.Once
}

func (b *blockingStreamBody) Read(_ []byte) (int, error) {
	if b == nil || b.closed == nil {
		select {}
	}
	if b.readEntered != nil {
		b.readOnce.Do(func() { close(b.readEntered) })
	}
	<-b.closed
	return 0, io.EOF
}

func (b *blockingStreamBody) Close() error {
	if b == nil || b.closed == nil {
		return nil
	}
	b.once.Do(func() {
		close(b.closed)
	})
	return nil
}

type blockingAfterFirstPacketStreamBody struct {
	closed chan struct{}
	once   sync.Once
	reads  int
}

type lateBytesAfterCloseStreamBody struct {
	closed chan struct{}
	once   sync.Once
	reads  int
}

func (b *blockingAfterFirstPacketStreamBody) Read(p []byte) (int, error) {
	b.reads++
	if b.reads == 1 {
		firstPage := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x01, 0x02, 0x03})...)
		return copy(p, firstPage), nil
	}
	if b == nil || b.closed == nil {
		select {}
	}
	<-b.closed
	return 0, io.EOF
}

func (b *blockingAfterFirstPacketStreamBody) Close() error {
	if b == nil || b.closed == nil {
		return nil
	}
	b.once.Do(func() {
		close(b.closed)
	})
	return nil
}

func (b *lateBytesAfterCloseStreamBody) Read(p []byte) (int, error) {
	b.reads++
	if b.reads == 1 {
		if b == nil || b.closed == nil {
			select {}
		}
		<-b.closed
		latePage := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{3}, []byte{0x09, 0x08, 0x07})...)
		return copy(p, latePage), nil
	}
	return 0, io.EOF
}

func (b *lateBytesAfterCloseStreamBody) Close() error {
	if b == nil || b.closed == nil {
		return nil
	}
	b.once.Do(func() {
		close(b.closed)
	})
	return nil
}

func buildTestToneWAV(t *testing.T, duration time.Duration) []byte {
	t.Helper()

	const (
		sampleRate    = 48000
		channels      = 1
		bitsPerSample = 16
		frequencyHz   = 440.0
	)

	sampleCount := int(duration * sampleRate / time.Second)
	if sampleCount < 1 {
		t.Fatalf("duration %s produced no PCM samples", duration)
	}
	pcm := make([]int16, sampleCount*channels)
	for i := 0; i < sampleCount; i++ {
		pcm[i] = int16(math.Sin(2*math.Pi*frequencyHz*float64(i)/sampleRate) * 0x5fff)
	}

	dataSize := len(pcm) * (bitsPerSample / 8)
	byteRate := sampleRate * channels * (bitsPerSample / 8)
	blockAlign := channels * (bitsPerSample / 8)

	buf := bytes.NewBuffer(make([]byte, 0, 44+dataSize))
	write := func(value any) {
		if err := binary.Write(buf, binary.LittleEndian, value); err != nil {
			t.Fatalf("failed to build test WAV: %v", err)
		}
	}

	buf.WriteString("RIFF")
	write(uint32(36 + dataSize))
	buf.WriteString("WAVE")
	buf.WriteString("fmt ")
	write(uint32(16))
	write(uint16(1))
	write(uint16(channels))
	write(uint32(sampleRate))
	write(uint32(byteRate))
	write(uint16(blockAlign))
	write(uint16(bitsPerSample))
	buf.WriteString("data")
	write(uint32(dataSize))
	for _, sample := range pcm {
		write(sample)
	}

	return buf.Bytes()
}

func buildTestOggPage(serial uint32, sequence uint32, headerType byte, lacing []byte, body []byte) []byte {
	page := make([]byte, 27+len(lacing))
	copy(page[:4], []byte("OggS"))
	page[4] = 0
	page[5] = headerType
	page[14] = byte(serial)
	page[15] = byte(serial >> 8)
	page[16] = byte(serial >> 16)
	page[17] = byte(serial >> 24)
	page[18] = byte(sequence)
	page[19] = byte(sequence >> 8)
	page[20] = byte(sequence >> 16)
	page[21] = byte(sequence >> 24)
	page[26] = byte(len(lacing))
	copy(page[27:], lacing)
	return append(page, body...)
}
