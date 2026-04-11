package bot

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	stdErrors "errors"
	"io"
	"math"
	"net"
	"os/exec"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
	"github.com/gorilla/websocket"
	"poolbot/internal/config"
	"poolbot/internal/discordvoice"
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

	ws := newPlaybackProofVoiceWebsocket()
	ws.enqueueVoiceEvent(t, playbackProofGatewayOpHello, playbackProofGatewayHelloData{HeartbeatInterval: 60000})
	ws.onWriteJSON = func(payload []byte) {
		event := decodePlaybackProofGatewayWrite(t, payload)
		switch event.Op {
		case playbackProofGatewayOpIdentify:
			ws.enqueueVoiceEvent(t, playbackProofGatewayOpReady, playbackProofGatewayReadyData{
				SSRC: 42,
				IP:   "127.0.0.1",
				Port: 5000,
				Modes: []string{
					"aead_xchacha20_poly1305_rtpsize",
					"aead_aes256_gcm_rtpsize",
				},
			})
		case playbackProofGatewayOpSelectProtocol:
			var op playbackProofGatewaySelectProtocolOp
			if err := json.Unmarshal(payload, &op); err != nil {
				t.Fatalf("unmarshal select protocol payload: %v", err)
			}
			ws.enqueueVoiceEvent(t, playbackProofGatewayOpSessionDescription, playbackProofGatewaySessionDescriptionData{
				Mode:      op.Data.Data.Mode,
				SecretKey: bytes.Repeat([]byte{1}, 32),
			})
		}
	}

	udp := &playbackProofUDPConn{discoveryResponse: buildPlaybackProofUDPDiscoveryResponse(t, "203.0.113.7", 65000)}
	oldDialVoiceGateway := discordvoice.TestingDialVoiceGateway()
	oldOpenVoiceUDP := discordvoice.TestingOpenVoiceUDPConnection()
	t.Cleanup(func() {
		discordvoice.SetTestingDialVoiceGateway(oldDialVoiceGateway)
		discordvoice.SetTestingOpenVoiceUDPConnection(oldOpenVoiceUDP)
	})
	discordvoice.SetTestingDialVoiceGateway(func(ctx context.Context, gatewayURL string, dialer *websocket.Dialer) (discordvoice.TestingVoiceWebsocketConn, error) {
		return ws, nil
	})
	discordvoice.SetTestingOpenVoiceUDPConnection(func(host string, port int) (discordvoice.TestingVoiceUDPConn, error) {
		if host != "127.0.0.1" || port != 5000 {
			t.Fatalf("unexpected UDP target %s:%d", host, port)
		}
		return udp, nil
	})

	session := &playbackProofJoinSession{}
	session.joinManualFunc = func(guildID, channelID string, mute, deaf bool) error {
		session.emitVoiceState(&discordgo.VoiceStateUpdate{VoiceState: &discordgo.VoiceState{
			GuildID:   guildID,
			UserID:    "poolbot",
			ChannelID: channelID,
			SessionID: "session-1",
		}})
		session.emitVoiceServer(&discordgo.VoiceServerUpdate{GuildID: guildID, Endpoint: "us-west456.discord.media:80", Token: "voice-token"})
		return nil
	}

	adapter := &discordVoiceAdapter{session: session}
	conn, err := adapter.Join(context.Background(), "guild-1", "voice-1", false, false)
	if err != nil {
		t.Fatalf("adapter.Join returned error: %v", err)
	}
	joinCalls := session.snapshotJoinCalls()
	if len(joinCalls) == 0 {
		t.Fatal("expected at least one manual voice join call")
	}

	sendCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for i, packet := range packets {
		if err := conn.SendOpusFrame(sendCtx, packet); err != nil {
			t.Fatalf("SendOpusFrame(%d) returned error: %v", i, err)
		}
	}

	udpWrites := udp.snapshotWrites()
	if len(udpWrites) < 2 {
		t.Fatalf("expected discovery + audio UDP writes, got %d", len(udpWrites))
	}
	var audioWrites [][]byte
	for _, packet := range udpWrites[1:] {
		if len(packet) > 12 && packet[1] == 0x78 {
			audioWrites = append(audioWrites, packet)
		}
	}
	if len(audioWrites) != len(packets) {
		t.Fatalf("expected %d RTP audio packets, got %d", len(packets), len(audioWrites))
	}
	for i, packet := range audioWrites {
		if len(packet) <= 12 {
			t.Fatalf("audio packet %d too short: %d", i, len(packet))
		}
		if got, want := packet[1], byte(0x78); got != want {
			t.Fatalf("audio packet %d payload type = %#x, want %#x", i, got, want)
		}
	}
	if err := conn.Disconnect(); err != nil {
		t.Fatalf("Disconnect returned error: %v", err)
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
		return [][]byte{
			[]byte("OpusHead"),
			[]byte("OpusTags"),
			[]byte{0x01, 0x02, 0x03},
			[]byte{0x04, 0x05},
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
	conn := &playbackVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	adapter := &stubVoiceAdapter{conn: conn}
	b.newTTSVoiceAdapterFn = func(session *discordgo.Session) voiceAdapter { return adapter }

	return b, synth, adapter, conn, config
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
	conn      *playbackVoiceConnection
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
}

func (c *playbackVoiceConnection) GuildID() string   { return c.guildID }
func (c *playbackVoiceConnection) ChannelID() string { return c.channelID }
func (c *playbackVoiceConnection) Speaking(state bool) error {
	c.speakingStates = append(c.speakingStates, state)
	return nil
}
func (c *playbackVoiceConnection) SendOpusFrame(_ context.Context, frame []byte) error {
	c.frames = append(c.frames, append([]byte(nil), frame...))
	return nil
}
func (c *playbackVoiceConnection) Disconnect() error {
	c.disconnectCalls++
	return nil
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

const (
	playbackProofGatewayOpIdentify           = 0
	playbackProofGatewayOpSelectProtocol     = 1
	playbackProofGatewayOpReady              = 2
	playbackProofGatewayOpHeartbeat          = 3
	playbackProofGatewayOpSessionDescription = 4
	playbackProofGatewayOpSpeaking           = 5
	playbackProofGatewayOpHello              = 8
)

type playbackProofGatewayEnvelope struct {
	Op   int             `json:"op"`
	Data json.RawMessage `json:"d"`
}

type playbackProofGatewayHelloData struct {
	HeartbeatInterval time.Duration `json:"heartbeat_interval"`
}

type playbackProofGatewayReadyData struct {
	SSRC  uint32   `json:"ssrc"`
	IP    string   `json:"ip"`
	Port  int      `json:"port"`
	Modes []string `json:"modes"`
}

type playbackProofGatewaySessionDescriptionData struct {
	Mode      string `json:"mode"`
	SecretKey []byte `json:"secret_key"`
}

type playbackProofGatewaySelectProtocolOp struct {
	Op   int `json:"op"`
	Data struct {
		Protocol string `json:"protocol"`
		Data     struct {
			Address string `json:"address"`
			Port    uint16 `json:"port"`
			Mode    string `json:"mode"`
		} `json:"data"`
	} `json:"d"`
}

type playbackProofJoinSession struct {
	mu               sync.Mutex
	joinCalls        []playbackProofJoinCall
	joinManualFunc   func(guildID, channelID string, mute, deaf bool) error
	voiceStateHooks  map[int]func(*discordgo.Session, *discordgo.VoiceStateUpdate)
	voiceServerHooks map[int]func(*discordgo.Session, *discordgo.VoiceServerUpdate)
	nextHookID       int
}

type playbackProofJoinCall struct {
	guildID   string
	channelID string
	mute      bool
	deaf      bool
}

func (s *playbackProofJoinSession) AddHandler(handler interface{}) func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := s.nextHookID
	s.nextHookID++
	if s.voiceStateHooks == nil {
		s.voiceStateHooks = make(map[int]func(*discordgo.Session, *discordgo.VoiceStateUpdate))
	}
	if s.voiceServerHooks == nil {
		s.voiceServerHooks = make(map[int]func(*discordgo.Session, *discordgo.VoiceServerUpdate))
	}
	switch h := handler.(type) {
	case func(*discordgo.Session, *discordgo.VoiceStateUpdate):
		s.voiceStateHooks[id] = h
	case func(*discordgo.Session, *discordgo.VoiceServerUpdate):
		s.voiceServerHooks[id] = h
	default:
		return func() {}
	}
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.voiceStateHooks, id)
		delete(s.voiceServerHooks, id)
	}
}

func (s *playbackProofJoinSession) ChannelVoiceJoinManual(guildID, channelID string, mute, deaf bool) error {
	s.mu.Lock()
	s.joinCalls = append(s.joinCalls, playbackProofJoinCall{guildID: guildID, channelID: channelID, mute: mute, deaf: deaf})
	joinManualFunc := s.joinManualFunc
	s.mu.Unlock()
	if joinManualFunc != nil {
		return joinManualFunc(guildID, channelID, mute, deaf)
	}
	return nil
}

func (s *playbackProofJoinSession) emitVoiceState(update *discordgo.VoiceStateUpdate) {
	for _, hook := range s.snapshotVoiceStateHooks() {
		hook(nil, update)
	}
}

func (s *playbackProofJoinSession) emitVoiceServer(update *discordgo.VoiceServerUpdate) {
	for _, hook := range s.snapshotVoiceServerHooks() {
		hook(nil, update)
	}
}

func (s *playbackProofJoinSession) snapshotJoinCalls() []playbackProofJoinCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]playbackProofJoinCall(nil), s.joinCalls...)
}

func (s *playbackProofJoinSession) snapshotVoiceStateHooks() []func(*discordgo.Session, *discordgo.VoiceStateUpdate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	values := make([]func(*discordgo.Session, *discordgo.VoiceStateUpdate), 0, len(s.voiceStateHooks))
	for _, hook := range s.voiceStateHooks {
		values = append(values, hook)
	}
	return values
}

func (s *playbackProofJoinSession) snapshotVoiceServerHooks() []func(*discordgo.Session, *discordgo.VoiceServerUpdate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	values := make([]func(*discordgo.Session, *discordgo.VoiceServerUpdate), 0, len(s.voiceServerHooks))
	for _, hook := range s.voiceServerHooks {
		values = append(values, hook)
	}
	return values
}

type playbackProofVoiceWebsocket struct {
	mu          sync.Mutex
	incoming    chan playbackProofVoiceMessage
	writeJSONs  [][]byte
	writeFrames [][]byte
	onWriteJSON func(payload []byte)
	closed      bool
	closeCalls  int
}

type playbackProofVoiceMessage struct {
	messageType int
	payload     []byte
}

func newPlaybackProofVoiceWebsocket() *playbackProofVoiceWebsocket {
	return &playbackProofVoiceWebsocket{incoming: make(chan playbackProofVoiceMessage, 16)}
}

func (w *playbackProofVoiceWebsocket) enqueueVoiceEvent(t *testing.T, op int, data any) {
	t.Helper()
	payload, err := json.Marshal(struct {
		Op   int `json:"op"`
		Data any `json:"d"`
	}{Op: op, Data: data})
	if err != nil {
		t.Fatalf("marshal voice event: %v", err)
	}
	w.incoming <- playbackProofVoiceMessage{messageType: websocket.TextMessage, payload: payload}
}

func (w *playbackProofVoiceWebsocket) ReadMessage() (int, []byte, error) {
	msg, ok := <-w.incoming
	if !ok {
		return 0, nil, io.EOF
	}
	return msg.messageType, append([]byte(nil), msg.payload...), nil
}

func (w *playbackProofVoiceWebsocket) WriteJSON(v any) error {
	payload, err := json.Marshal(v)
	if err != nil {
		return err
	}
	w.mu.Lock()
	w.writeJSONs = append(w.writeJSONs, payload)
	cb := w.onWriteJSON
	w.mu.Unlock()
	if cb != nil {
		cb(payload)
	}
	return nil
}

func (w *playbackProofVoiceWebsocket) WriteMessage(messageType int, data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.writeFrames = append(w.writeFrames, append([]byte(nil), data...))
	return nil
}

func (w *playbackProofVoiceWebsocket) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.closed {
		w.closed = true
		close(w.incoming)
	}
	w.closeCalls++
	return nil
}

type playbackProofUDPConn struct {
	mu                sync.Mutex
	discoveryResponse []byte
	writes            [][]byte
	closed            int
}

func (c *playbackProofUDPConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writes = append(c.writes, append([]byte(nil), p...))
	return len(p), nil
}

func (c *playbackProofUDPConn) ReadFromUDP(p []byte) (int, *net.UDPAddr, error) {
	copy(p, c.discoveryResponse)
	return len(c.discoveryResponse), &net.UDPAddr{}, nil
}

func (c *playbackProofUDPConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed++
	return nil
}

func (c *playbackProofUDPConn) snapshotWrites() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	result := make([][]byte, len(c.writes))
	for i := range c.writes {
		result[i] = append([]byte(nil), c.writes[i]...)
	}
	return result
}

func buildPlaybackProofUDPDiscoveryResponse(t *testing.T, ip string, port uint16) []byte {
	t.Helper()
	buf := make([]byte, 74)
	copy(buf[8:], []byte(ip))
	binary.BigEndian.PutUint16(buf[72:], port)
	return buf
}

func decodePlaybackProofGatewayWrite(t *testing.T, payload []byte) playbackProofGatewayEnvelope {
	t.Helper()
	var envelope playbackProofGatewayEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil {
		t.Fatalf("unmarshal gateway write: %v", err)
	}
	return envelope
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
