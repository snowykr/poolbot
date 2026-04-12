package bot

import (
	"bytes"
	"context"
	"encoding/binary"
	stdErrors "errors"
	"math"
	"os/exec"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/config"
	"poolbot/internal/models"
	"poolbot/internal/tts"
)

func TestReadOggOpusPacketsReassemblesPacketsAcrossPages(t *testing.T) {
	packet1 := []byte{0x11, 0x22, 0x33}
	packet2 := slices.Repeat([]byte{0x44}, 260)
	packet3 := []byte{0x55, 0x66}

	page1 := buildTestOggPage(7, 0, 0, []byte{3, 255}, append(append([]byte{}, packet1...), packet2[:255]...))
	page2 := buildTestOggPage(7, 1, 1, []byte{5, 2}, append(append([]byte{}, packet2[255:]...), packet3...))

	packets, err := readOggOpusPackets(append(page1, page2...))
	if err != nil {
		t.Fatalf("readOggOpusPackets returned error: %v", err)
	}
	if len(packets) != 3 {
		t.Fatalf("expected 3 packets, got %d", len(packets))
	}
	if string(packets[0]) != string(packet1) || string(packets[1]) != string(packet2) || string(packets[2]) != string(packet3) {
		t.Fatalf("unexpected packet payloads: %#v", packets)
	}
}

func runDiscordVoiceTransportProof(t *testing.T) {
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
	if len(packets) < 2 {
		t.Fatalf("expected multiple opus packets from canned WAV, got %d", len(packets))
	}
	opusSend := make(chan []byte, len(packets))
	voice := &discordgo.VoiceConnection{GuildID: "guild-1", OpusSend: opusSend}
	setPlaybackProofVoiceDeadChannel(t, voice, make(chan struct{}))

	session := &playbackProofJoinSession{}
	session.joinVoiceFunc = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordgo.VoiceConnection, error) {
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

	adapter := &discordVoiceAdapter{session: session}
	conn, err := adapter.Join(context.Background(), "guild-1", "voice-1", false, false)
	if err != nil {
		t.Fatalf("adapter.Join returned error: %v", err)
	}
	joinCalls := session.snapshotJoinCalls()
	if len(joinCalls) == 0 {
		t.Fatal("expected at least one fork-backed voice join call")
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
			t.Fatal("timed out waiting for opus packet on fork voice connection")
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

func TestDiscordVoiceTransportProof(t *testing.T) {
	runDiscordVoiceTransportProof(t)
}

func TestOpusEncoderTranscodeWAVToPackets(t *testing.T) {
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
	if len(packets) < 2 {
		t.Fatalf("expected multiple opus packets from canned 3-second WAV, got %d", len(packets))
	}
}

func TestVoiceAdapterSendOpusPackets(t *testing.T) {
	runDiscordVoiceTransportProof(t)
}

func TestTTSPlaybackManagerOpusPacketization(t *testing.T) {
	runDiscordVoiceTransportProof(t)
}

func TestRunTTSPlaybackJobStreamsOpusPacketsThroughVoiceConnection(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	oldFrameWait := ttsPlaybackFrameWait
	waitCalls := 0
	ttsPlaybackFrameWait = func(ctx context.Context, delay time.Duration) error {
		waitCalls++
		return nil
	}
	t.Cleanup(func() {
		ttsPlaybackFrameWait = oldFrameWait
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

	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)

	if synth.waitReadyCalls != 1 || synth.synthCalls != 1 {
		t.Fatalf("expected one ready check and one synth call, got %d/%d", synth.waitReadyCalls, synth.synthCalls)
	}
	if adapter.joinCalls != 1 {
		t.Fatalf("expected one voice join, got %d", adapter.joinCalls)
	}
	if len(conn.frames) != 2 {
		t.Fatalf("expected two opus packets, got %d", len(conn.frames))
	}
	if waitCalls != 2 {
		t.Fatalf("expected frame wait before second packet and once after final packet, got %d", waitCalls)
	}
	if len(conn.speakingStates) != 2 || !conn.speakingStates[0] || conn.speakingStates[1] {
		t.Fatalf("expected speaking true/false toggle, got %v", conn.speakingStates)
	}
	if conn.disconnectCalls != 0 {
		t.Fatalf("expected connection to stay alive until idle timeout, got %d disconnects", conn.disconnectCalls)
	}
}

func TestTTSPlaybackManagerHappyPath(t *testing.T) {
	TestRunTTSPlaybackJobStreamsOpusPacketsThroughVoiceConnection(t)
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
	if conn.disconnectCalls == 0 {
		t.Fatal("expected idle timeout to disconnect the voice connection")
	}
}

func TestTTSPlaybackManagerDropsWhenSelectedBotIsNotSelf(t *testing.T) {
	TestRunTTSPlaybackJobDropsWhenSelectedBotIsExternalBeforeConnect(t)
}

func TestRunTTSPlaybackJobSkipsOggOpusHeaderPacketsBeforeSending(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return []byte("ignored"), nil
	}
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

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)

	if synth.waitReadyCalls != 1 || synth.synthCalls != 1 {
		t.Fatalf("expected one ready check and one synth call, got %d/%d", synth.waitReadyCalls, synth.synthCalls)
	}
	if adapter.joinCalls != 1 {
		t.Fatalf("expected one voice join, got %d", adapter.joinCalls)
	}
	if len(conn.frames) != 2 {
		t.Fatalf("expected only two real opus frames, got %d", len(conn.frames))
	}
	if string(conn.frames[0]) != string([]byte{0x01, 0x02, 0x03}) || string(conn.frames[1]) != string([]byte{0x04, 0x05}) {
		t.Fatalf("unexpected forwarded frames: %#v", conn.frames)
	}
	if len(conn.speakingStates) != 2 || !conn.speakingStates[0] || conn.speakingStates[1] {
		t.Fatalf("expected speaking true/false toggle, got %v", conn.speakingStates)
	}
	if conn.disconnectCalls != 0 {
		t.Fatalf("expected connection to stay alive until idle timeout, got %d disconnects", conn.disconnectCalls)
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

	if synth.waitReadyCalls != 0 || synth.synthCalls != 0 {
		t.Fatalf("expected no sidecar calls, got %d ready / %d synth", synth.waitReadyCalls, synth.synthCalls)
	}
	if adapter.joinCalls != 0 {
		t.Fatalf("expected no voice join, got %d", adapter.joinCalls)
	}
}

func TestRunTTSPlaybackJobClearsSessionAndDisconnectsOnFFmpegFailure(t *testing.T) {
	b, _, adapter, conn, currentConfig := newPlaybackTestBot(t)
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		return nil, stdErrors.New("ffmpeg exploded")
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")

	if adapter.joinCalls != 1 {
		t.Fatalf("expected join before ffmpeg failure, got %d", adapter.joinCalls)
	}
	if conn.disconnectCalls != 1 {
		t.Fatalf("expected disconnect on terminal ffmpeg failure, got %d", conn.disconnectCalls)
	}
}

func TestRunTTSPlaybackJobClearsSessionWhenFirstPacketSendTimesOut(t *testing.T) {
	conn := &playbackInternalSpeakingConnection{playbackVoiceConnection: playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}}
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		<-ctx.Done()
		return ctx.Err()
	}
	b, _, _, currentConfig := newPlaybackTestBotWithConnection(t, conn)
	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-send-timeout", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")

	if conn.disconnectCalls != 1 {
		t.Fatalf("expected disconnect on terminal send timeout, got %d", conn.disconnectCalls)
	}
	if len(conn.frames) != 0 {
		t.Fatalf("expected timed out first send to avoid enqueuing frames, got %d", len(conn.frames))
	}
	if len(conn.speakingStates) != 0 {
		t.Fatalf("expected no explicit speaking toggles for internal-speaking connection, got %v", conn.speakingStates)
	}
}

func TestTTSPlaybackManagerHandlesFFmpegFailure(t *testing.T) {
	TestRunTTSPlaybackJobClearsSessionAndDisconnectsOnFFmpegFailure(t)
}

func TestOpusEncoderFFmpegNotFound(t *testing.T) {
	runner := &ffmpegOpusRunner{commandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
		return exec.CommandContext(ctx, "/definitely/missing/ffmpeg-binary")
	}}
	_, err := runner.EncodeWAVToOggOpus(context.Background(), buildTestToneWAV(t, 200*time.Millisecond))
	if err == nil {
		t.Fatal("expected ffmpeg not found error")
	}
}

func TestOpusEncoderFFmpegTimeout(t *testing.T) {
	runner := &ffmpegOpusRunner{commandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
		return exec.CommandContext(ctx, "bash", "-lc", "sleep 5")
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_, err := runner.EncodeWAVToOggOpus(ctx, buildTestToneWAV(t, 200*time.Millisecond))
	if err == nil {
		t.Fatal("expected ffmpeg timeout error")
	}
}

func TestTTSPlaybackManagerReleasesLockOnFFmpegFailure(t *testing.T) {
	TestRunTTSPlaybackJobClearsSessionAndDisconnectsOnFFmpegFailure(t)
}

func TestTTSPlaybackManagerHandlesConnectFailure(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	adapter.err = errTTSPlaybackConnectPermission

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-connect-failure", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")

	if synth.waitReadyCalls != 1 || synth.synthCalls != 0 {
		t.Fatalf("expected ready wait and no synth before join failure, got %d/%d", synth.waitReadyCalls, synth.synthCalls)
	}
	if conn.disconnectCalls != 0 {
		t.Fatalf("expected no disconnect without successful join, got %d", conn.disconnectCalls)
	}
}

func TestTTSPlaybackManagerHandlesSpeakPermissionFailure(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	b.checkTTSPlaybackPermissionsFn = func(session *discordgo.Session, guildID, channelID string) error {
		return errTTSPlaybackSpeakPermission
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-speak-failure", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")

	if synth.waitReadyCalls != 1 || synth.synthCalls != 0 {
		t.Fatalf("expected ready wait and no synth when speak permission check fails, got %d/%d", synth.waitReadyCalls, synth.synthCalls)
	}
	if adapter.joinCalls != 0 {
		t.Fatalf("expected no voice join when speak permission check fails, got %d", adapter.joinCalls)
	}
	if conn.disconnectCalls != 0 {
		t.Fatalf("expected no disconnect when speak permission check fails before join, got %d", conn.disconnectCalls)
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
	synth.waitReadyErr = tts.ErrSidecarNotReady

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-sidecar-timeout", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")

	if synth.waitReadyCalls != 1 {
		t.Fatalf("expected one ready wait, got %d", synth.waitReadyCalls)
	}
	if adapter.joinCalls != 0 {
		t.Fatalf("expected no join on sidecar timeout, got %d", adapter.joinCalls)
	}
}

func TestTTSPlaybackManagerDropsConfigGenerationMismatch(t *testing.T) {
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
	awaitPlaybackSessionClear(t, manager, "guild-1")

	if adapter.joinCalls != 1 {
		t.Fatalf("expected one join before revalidation failure, got %d", adapter.joinCalls)
	}
	if len(conn.frames) != 0 {
		t.Fatalf("expected no opus frames after failed second revalidation, got %d", len(conn.frames))
	}
	if len(conn.speakingStates) != 0 {
		t.Fatalf("expected speaking to stay disabled, got %v", conn.speakingStates)
	}
	if conn.disconnectCalls != 1 {
		t.Fatalf("expected disconnect on failed second revalidation, got %d", conn.disconnectCalls)
	}
}

func TestTTSPlaybackManagerRevalidatesBeforeFirstOpusSend(t *testing.T) {
	TestRunTTSPlaybackJobRevalidatesAgainBeforeFirstSend(t)
}

func TestTTSPlaybackManagerDropsMovedAuthor(t *testing.T) {
	TestRunTTSPlaybackJobDropsWhenAuthorMovedOutOfTargetVoiceChannel(t)
}

func TestTTSPlaybackManagerDropsStageChannel(t *testing.T) {
	TestRunTTSPlaybackJobDropsWhenTargetVoiceChannelIsStageChannel(t)
}

func TestRunTTSPlaybackJobClearsSessionWhenSidecarNotReady(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	synth.waitReadyErr = tts.ErrSidecarNotReady

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: "kr-default", ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue returned error: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")

	if synth.waitReadyCalls != 1 || synth.synthCalls != 0 {
		t.Fatalf("expected one ready wait and no synth, got %d/%d", synth.waitReadyCalls, synth.synthCalls)
	}
	if adapter.joinCalls != 0 {
		t.Fatalf("expected no join when sidecar is not ready, got %d", adapter.joinCalls)
	}
	if conn.disconnectCalls != 0 {
		t.Fatalf("expected no disconnect without a join, got %d", conn.disconnectCalls)
	}
}

func TestTTSPlaybackManagerHandlesSidecarFailure(t *testing.T) {
	TestRunTTSPlaybackJobClearsSessionWhenSidecarNotReady(t)
}

func TestRunTTSPlaybackJobDropsWhenAuthorLeftTargetVoiceChannel(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	setSessionGuildVoiceStates(t, b.session, "guild-1")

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
	awaitPlaybackSessionClear(t, manager, "guild-1")

	if !stdErrors.Is(playbackErr, errTTSPlaybackAuthorLeft) {
		t.Fatalf("expected author-left drop, got %v", playbackErr)
	}
	if synth.waitReadyCalls != 0 || synth.synthCalls != 0 {
		t.Fatalf("expected no sidecar calls on author-left drop, got %d ready / %d synth", synth.waitReadyCalls, synth.synthCalls)
	}
	if adapter.joinCalls != 0 {
		t.Fatalf("expected no voice join on author-left drop, got %d", adapter.joinCalls)
	}
	if conn.disconnectCalls != 0 {
		t.Fatalf("expected no disconnect on author-left drop, got %d", conn.disconnectCalls)
	}
}

func TestRunTTSPlaybackJobDropsWhenAuthorMovedOutOfTargetVoiceChannel(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	setSessionGuildVoiceStates(t, b.session, "guild-1", &discordgo.VoiceState{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-2"})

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
	awaitPlaybackSessionClear(t, manager, "guild-1")

	if !stdErrors.Is(playbackErr, errTTSPlaybackAuthorMoved) {
		t.Fatalf("expected author-moved drop, got %v", playbackErr)
	}
	if synth.waitReadyCalls != 0 || synth.synthCalls != 0 {
		t.Fatalf("expected no sidecar calls on author-moved drop, got %d ready / %d synth", synth.waitReadyCalls, synth.synthCalls)
	}
	if adapter.joinCalls != 0 {
		t.Fatalf("expected no voice join on author-moved drop, got %d", adapter.joinCalls)
	}
	if conn.disconnectCalls != 0 {
		t.Fatalf("expected no disconnect on author-moved drop, got %d", conn.disconnectCalls)
	}
}

func TestRunTTSPlaybackJobDropsWhenTargetVoiceChannelIsStageChannel(t *testing.T) {
	b, synth, adapter, conn, currentConfig := newPlaybackTestBot(t)
	setSessionGuildVoiceStates(t, b.session, "guild-1", &discordgo.VoiceState{GuildID: "guild-1", UserID: "author-1", ChannelID: "stage-1"})
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		switch channelID {
		case "stage-1":
			return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Type: discordgo.ChannelTypeGuildStageVoice}, nil
		default:
			return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Type: discordgo.ChannelTypeGuildVoice}, nil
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
	awaitPlaybackSessionClear(t, manager, "guild-1")

	if !stdErrors.Is(playbackErr, errTTSPlaybackAuthorUnavailable) {
		t.Fatalf("expected stage-channel drop, got %v", playbackErr)
	}
	if synth.waitReadyCalls != 0 || synth.synthCalls != 0 {
		t.Fatalf("expected no sidecar calls on stage-channel drop, got %d ready / %d synth", synth.waitReadyCalls, synth.synthCalls)
	}
	if adapter.joinCalls != 0 {
		t.Fatalf("expected no voice join on stage-channel drop, got %d", adapter.joinCalls)
	}
	if conn.disconnectCalls != 0 {
		t.Fatalf("expected no disconnect on stage-channel drop, got %d", conn.disconnectCalls)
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
	b := newTestBot()
	b.config = &config.Config{
		MeloTTSBaseURL:         "http://melotts.local",
		MeloTTSReadyTimeout:    50 * time.Millisecond,
		MeloTTSSynthTimeout:    time.Second,
		OpusEncoderTimeout:     time.Second,
		TTSPlaybackIdleTimeout: time.Hour,
	}
	b.session = &discordgo.Session{State: discordgo.NewState()}
	b.session.State.User = &discordgo.User{ID: "poolbot", Username: "PoolBot"}
	if err := b.session.State.GuildAdd(&discordgo.Guild{ID: "guild-1", VoiceStates: []*discordgo.VoiceState{{GuildID: "guild-1", UserID: "author-1", ChannelID: "voice-1"}}}); err != nil {
		t.Fatalf("failed to seed guild state: %v", err)
	}
	b.getCachedChannelFn = func(channelID string) (*discordgo.Channel, error) {
		return &discordgo.Channel{ID: channelID, GuildID: "guild-1", Type: discordgo.ChannelTypeGuildVoice}, nil
	}
	b.checkTTSPlaybackPermissionsFn = func(session *discordgo.Session, guildID, channelID string) error {
		return nil
	}

	self := "poolbot"
	config := &models.TTSChannel{GuildID: "guild-1", ExternalBotUserID: &self, ConfigGeneration: 7, Enabled: true}
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return config, nil
	}

	synth := &stubTTSSynthClient{audio: []byte("RIFF....WAVE")}
	b.newTTSSynthClientFn = func() ttsSynthClient { return synth }
	adapter := &stubVoiceAdapter{conn: conn}
	b.newTTSVoiceAdapterFn = func(session *discordgo.Session) voiceAdapter { return adapter }

	return b, synth, adapter, config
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

type stubTTSSynthClient struct {
	waitReadyCalls int
	synthCalls     int
	waitReadyErr   error
	synthErr       error
	audio          []byte
}

func (c *stubTTSSynthClient) WaitReady(context.Context) error {
	c.waitReadyCalls++
	return c.waitReadyErr
}

func (c *stubTTSSynthClient) Synthesize(context.Context, tts.SynthesizeRequest) ([]byte, error) {
	c.synthCalls++
	if c.synthErr != nil {
		return nil, c.synthErr
	}
	return append([]byte(nil), c.audio...), nil
}

type stubVoiceAdapter struct {
	joinCalls int
	conn      voiceConnection
	err       error
}

func (a *stubVoiceAdapter) Join(context.Context, string, string, bool, bool) (voiceConnection, error) {
	a.joinCalls++
	if a.err != nil {
		return nil, a.err
	}
	return a.conn, nil
}

type playbackVoiceConnection struct {
	guildID         string
	channelID       string
	speakingStates  []bool
	frames          [][]byte
	disconnectCalls int
	sendFrameFn     func(context.Context, []byte) error
}

func (c *playbackVoiceConnection) GuildID() string   { return c.guildID }
func (c *playbackVoiceConnection) ChannelID() string { return c.channelID }
func (c *playbackVoiceConnection) Speaking(state bool) error {
	c.speakingStates = append(c.speakingStates, state)
	return nil
}
func (c *playbackVoiceConnection) SendOpusFrame(ctx context.Context, frame []byte) error {
	if c.sendFrameFn != nil {
		return c.sendFrameFn(ctx, frame)
	}
	c.frames = append(c.frames, append([]byte(nil), frame...))
	return nil
}
func (c *playbackVoiceConnection) Disconnect() error {
	c.disconnectCalls++
	return nil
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
	joinVoiceFunc func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordgo.VoiceConnection, error)
}

type playbackProofJoinCall struct {
	guildID   string
	channelID string
	mute      bool
	deaf      bool
}

func (s *playbackProofJoinSession) ChannelVoiceJoin(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordgo.VoiceConnection, error) {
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

func setPlaybackProofVoiceDeadChannel(t *testing.T, voice *discordgo.VoiceConnection, dead <-chan struct{}) {
	t.Helper()
	field := reflect.ValueOf(voice).Elem().FieldByName("Dead")
	if !field.IsValid() || !field.CanSet() || field.Kind() != reflect.Chan {
		t.Fatal("voice connection Dead field is not settable in playback proof")
	}
	field.Set(reflect.ValueOf(dead))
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
