package bot

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"poolbot/internal/disgovoice"
	"poolbot/internal/logger"
	"poolbot/internal/music"
)

func TestManagedMusicPlaybackPlaysQueuedTracksFIFOOnOneConnection(t *testing.T) {
	first, second := setupManagedMusicTestAudio(t)
	logDir := t.TempDir()
	logPath := filepath.Join(logDir, "poolbot.log")
	logger.Init("info", logDir)
	t.Cleanup(func() {
		if err := logger.Close(); err != nil {
			t.Errorf("close playback test log: %v", err)
		}
	})
	t.Cleanup(setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil }))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	releaseFirstFrame := make(chan struct{})
	conn := &gatedMusicPlaybackConnection{
		recordingMusicVoiceConnection: &recordingMusicVoiceConnection{guildID: first.GuildID, channelID: first.VoiceChannelID},
		firstFrame:                    make(chan struct{}),
		releaseFirstFrame:             releaseFirstFrame,
	}
	adapter := &recordingMusicVoiceAdapter{conn: conn}
	ttsAdapter := &recordingMusicVoiceAdapter{conn: &recordingMusicVoiceConnection{guildID: first.GuildID, channelID: "voice-tts"}}
	b := &Bot{
		newMusicVoiceAdapterFn: func() voiceAdapter { return adapter },
		newTTSVoiceAdapterFn:   func() voiceAdapter { return ttsAdapter },
	}
	manager := b.getMusicSessionManager()
	t.Cleanup(manager.Shutdown)

	enqueueManagedMusicTestTrack(ctx, t, manager, first)
	waitForManagedMusicFirstFrame(ctx, t, conn.firstFrame)
	enqueueManagedMusicTestTrack(ctx, t, manager, second)
	snapshot := manager.Snapshot(first.GuildID)
	if snapshot.Current == nil || snapshot.Current.QueueItemID != first.QueueItemID || len(snapshot.Queue) != 1 || snapshot.Queue[0].QueueItemID != second.QueueItemID {
		t.Fatalf("snapshot while first frame is gated = %+v, want first track playing and second queued", snapshot)
	}
	close(releaseFirstFrame)
	waitForManagedMusicPlaybackIdle(ctx, t, manager, first.GuildID)

	if adapter.joinCalls != 1 || adapter.guildID != first.GuildID || adapter.channelID != first.VoiceChannelID {
		t.Fatalf("music joins = %d to %s/%s, want one join to %s/%s", adapter.joinCalls, adapter.guildID, adapter.channelID, first.GuildID, first.VoiceChannelID)
	}
	if ttsAdapter.joinCalls != 0 {
		t.Fatalf("TTS adapter joined %d times during music playback", ttsAdapter.joinCalls)
	}
	if conn.disconnectCalls != 1 {
		t.Fatalf("disconnects = %d, want one after both tracks finish", conn.disconnectCalls)
	}
	if got := conn.speakingStates; len(got) != 4 || !got[0] || got[1] || !got[2] || got[3] {
		t.Fatalf("speaking states = %v, want true/false for each track", got)
	}
	if len(conn.trackFrameEnds) != 2 || conn.trackFrameEnds[1] != len(conn.frames) {
		t.Fatalf("track frame ends = %v for %d frames, want two complete speaking cycles", conn.trackFrameEnds, len(conn.frames))
	}
	firstEnd := conn.trackFrameEnds[0]
	secondCount := len(conn.frames) - firstEnd
	// The 300 ms and 100 ms tones need at least 15 and 5 20 ms Opus packets.
	if firstEnd < 15 || secondCount < 5 || firstEnd <= secondCount {
		t.Fatalf("sent %d and %d packets, want the full longer tone before the full shorter tone", firstEnd, secondCount)
	}
	assertManagedMusicAudioFrames(t, conn.frames)
	if bytes.Equal(conn.frames[0], conn.frames[firstEnd]) {
		t.Fatal("the two tracks sent identical first audio packets")
	}
	waitForManagedMusicTrackSuccess(ctx, t, logPath, first)
	waitForManagedMusicTrackSuccess(ctx, t, logPath, second)
}

func TestManagedMusicPlaybackStopsSendingOnSessionContextCancel(t *testing.T) {
	track, _ := setupManagedMusicTestAudio(t)
	t.Cleanup(setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil }))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	playbackCtx, cancelPlayback := context.WithCancel(ctx)
	defer cancelPlayback()

	conn := &gatedMusicPlaybackConnection{
		recordingMusicVoiceConnection: &recordingMusicVoiceConnection{guildID: track.GuildID, channelID: track.VoiceChannelID},
		firstFrame:                    make(chan struct{}),
	}
	adapter := &recordingMusicVoiceAdapter{conn: conn}
	b := &Bot{newMusicVoiceAdapterFn: func() voiceAdapter { return adapter }}
	manager := b.getMusicSessionManager()
	t.Cleanup(manager.Shutdown)

	enqueueManagedMusicTestTrack(playbackCtx, t, manager, track)
	waitForManagedMusicFirstFrame(ctx, t, conn.firstFrame)
	// Pause before releasing the first send so cancellation is observed by the real
	// playback control on the next packet, not by a fake send or a pacing timer.
	if !manager.Pause(track.GuildID) {
		t.Fatal("could not pause the active track")
	}
	cancelPlayback()
	waitForManagedMusicPlaybackIdle(ctx, t, manager, track.GuildID)

	if len(conn.frames) != 1 {
		t.Fatalf("sent %d frames, want only the first frame before cancellation", len(conn.frames))
	}
	assertManagedMusicAudioFrames(t, conn.frames)
	if adapter.joinCalls != 1 || conn.disconnectCalls != 1 {
		t.Fatalf("joins/disconnects = %d/%d, want one join and one terminal disconnect", adapter.joinCalls, conn.disconnectCalls)
	}
	if got := conn.speakingStates; len(got) != 2 || !got[0] || got[1] {
		t.Fatalf("speaking states = %v, want speaking cleared on cancellation", got)
	}
}

func TestMusicPlaybackDoesNotFallbackToTTSVoiceAdapter(t *testing.T) {
	ttsAdapter := &recordingMusicVoiceAdapter{conn: &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-tts"}}
	b := &Bot{newTTSVoiceAdapterFn: func() voiceAdapter { return ttsAdapter }}

	lifecycle := musicSessionVoiceLifecycle{bot: b}
	conn, err := lifecycle.Join(context.Background(), "guild-1", "voice-1")
	if conn != nil {
		defer conn.Disconnect()
	}
	if !errors.Is(err, errMusicDisgoVoiceManagerUnavailable) {
		t.Fatalf("expected unavailable music voice manager, got %v", err)
	}
	if ttsAdapter.joinCalls != 0 {
		t.Fatalf("expected TTS adapter not to be used as music fallback, got %d joins", ttsAdapter.joinCalls)
	}
}

func TestMusicPlaybackStopsOnContextCancel(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	adapter := &recordingMusicVoiceAdapter{conn: &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1"}}
	b := &Bot{newMusicVoiceAdapterFn: func() voiceAdapter { return adapter }}
	manager := b.getMusicSessionManager()
	t.Cleanup(manager.Shutdown)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	playbackCtx, cancelPlayback := context.WithCancel(ctx)
	cancelPlayback()

	enqueueManagedMusicTestTrack(playbackCtx, t, manager, music.Track{
		GuildID:        "guild-1",
		VoiceChannelID: "voice-1",
		URL:            "https://youtu.be/dQw4w9WgXcQ",
	})
	waitForManagedMusicPlaybackIdle(ctx, t, manager, "guild-1")
	if adapter.joinCalls != 0 {
		t.Fatalf("expected no join after cancellation, got %d", adapter.joinCalls)
	}
}

func TestSendMusicOggOpusSendsAudioPacketsInOrder(t *testing.T) {
	conn := &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	t.Cleanup(setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil }))

	first := []byte{0x11, 0x22, 0x33}
	second := []byte{0x44, 0x55}
	ogg := buildMusicTestOggStream([][]byte{[]byte("OpusHead"), []byte("OpusTags"), first, second})
	if err := sendMusicOggOpus(context.Background(), conn, bytes.NewReader(ogg)); err != nil {
		t.Fatalf("sendMusicOggOpus returned error: %v", err)
	}
	if len(conn.frames) != 2 || !bytes.Equal(conn.frames[0], first) || !bytes.Equal(conn.frames[1], second) {
		t.Fatalf("sent packets = %x, want exactly [%x %x] in order without headers", conn.frames, first, second)
	}
	if got := conn.speakingStates; len(got) != 2 || !got[0] || got[1] {
		t.Fatalf("speaking states = %v, want true then false", got)
	}
}

func TestMusicResumeMSFromSentPacketsClampsRewind(t *testing.T) {
	tests := []struct {
		sentPackets int
		want        int
	}{
		{sentPackets: 0, want: 0},
		{sentPackets: 149, want: 0},
		{sentPackets: 150, want: 0},
		{sentPackets: 151, want: 20},
		{sentPackets: 3118, want: 59360},
	}
	for _, test := range tests {
		if got := musicResumeMSFromSentPackets(test.sentPackets); got != test.want {
			t.Fatalf("musicResumeMSFromSentPackets(%d) = %d, want %d", test.sentPackets, got, test.want)
		}
	}
}

func TestMusicPlaybackWrapsRecoverableTransportSendFailureWithProgress(t *testing.T) {
	sendErr := &disgovoice.RecoverableVoiceTransportError{Op: "udp_write", Err: errors.New("closed udp")}
	conn := &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1", sendErr: sendErr}
	reset := setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil })
	defer reset()

	ogg := buildMusicTestOggStream([][]byte{
		[]byte("OpusHead"),
		[]byte("OpusTags"),
		{0x11},
	})
	err := sendMusicOggOpus(context.Background(), conn, bytes.NewReader(ogg))
	var recoverable *music.RecoverableTransportPlaybackError
	if !errors.As(err, &recoverable) {
		t.Fatalf("expected music recoverable playback error, got %T %[1]v", err)
	}
	if recoverable.SentPackets != 0 || recoverable.ResumeMS != 0 || recoverable.Classification != "udp_write" {
		t.Fatalf("recoverable metadata = %#v, want zero-progress udp_write", recoverable)
	}
	if !errors.As(err, new(*disgovoice.RecoverableVoiceTransportError)) {
		t.Fatalf("expected underlying disgovoice recoverable wrapper to survive")
	}
}
func TestMusicPlaybackWrapsSpeakingStartFailureForRetry(t *testing.T) {
	speakingErr := errors.New("voice transport closed before speaking")
	conn := &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1", speakingErr: speakingErr}
	reset := setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil })
	defer reset()

	ogg := buildMusicTestOggStream([][]byte{
		[]byte("OpusHead"),
		[]byte("OpusTags"),
		{0x11},
	})
	err := sendMusicOggOpus(context.Background(), conn, bytes.NewReader(ogg))
	var recoverable *music.RecoverableTransportPlaybackError
	if !errors.As(err, &recoverable) {
		t.Fatalf("expected speaking failure to become recoverable, got %T %[1]v", err)
	}
	if recoverable.SentPackets != 0 || recoverable.ResumeMS != 0 || recoverable.Classification != "speaking_start" {
		t.Fatalf("recoverable metadata = %#v, want zero-progress speaking_start", recoverable)
	}
	if !errors.Is(err, speakingErr) {
		t.Fatalf("expected original speaking error identity to survive, got %v", err)
	}
}

func TestMusicPlaybackLeavesNonTransportSendFailureUnwrapped(t *testing.T) {
	sendErr := errors.New("media-ish failure")
	conn := &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1", sendErr: sendErr}
	reset := setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil })
	defer reset()

	ogg := buildMusicTestOggStream([][]byte{
		[]byte("OpusHead"),
		[]byte("OpusTags"),
		{0x11},
	})
	err := sendMusicOggOpus(context.Background(), conn, bytes.NewReader(ogg))
	if !errors.Is(err, sendErr) {
		t.Fatalf("expected original error identity, got %v", err)
	}
	var recoverable *music.RecoverableTransportPlaybackError
	if errors.As(err, &recoverable) {
		t.Fatalf("expected non-transport error not to become recoverable: %#v", recoverable)
	}
}

func TestMusicRecoverablePlaybackErrorHonorsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	sendErr := &disgovoice.RecoverableVoiceTransportError{Op: "udp_write", Err: errors.New("closed udp")}

	err := musicRecoverablePlaybackError(ctx, 10, sendErr)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	var recoverable *music.RecoverableTransportPlaybackError
	if errors.As(err, &recoverable) {
		t.Fatalf("expected canceled context not to be wrapped as recoverable: %#v", recoverable)
	}
}

func TestMusicPlaybackTransportFailureLogsRedactedError(t *testing.T) {
	sendErr := &disgovoice.RecoverableVoiceTransportError{
		Op:  "udp_write",
		Err: errors.New("udp failed https://stream.example/videoplayback?token=SECRET proxy=http://token@proxy.local:8080 path=/tmp/poolbot/SECRET.sock"),
	}
	conn := &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1", sendErr: sendErr}
	reset := setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil })
	defer reset()

	ogg := buildMusicTestOggStream([][]byte{
		[]byte("OpusHead"),
		[]byte("OpusTags"),
		{0x11},
	})

	logs := captureBotLogsAtLevel(t, "info", func() {
		_ = sendMusicOggOpus(context.Background(), conn, bytes.NewReader(ogg))
	})

	for _, leaked := range []string{"token=SECRET", "token@proxy.local", "/tmp/poolbot/SECRET.sock", "stream.example/videoplayback"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("expected playback transport logs to redact %q, got logs:\n%s", leaked, logs)
		}
	}
	for _, want := range []string{`error_class="music_stream_failure"`, `error_detail="`, `error_fingerprint="sha256:`} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected playback transport logs to contain %q, got logs:\n%s", want, logs)
		}
	}
}

func TestMusicPlaybackLogsSafeDiagnosticForPipelineFailures(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "")
	tests := []struct {
		name       string
		trackURL   string
		setup      func(t *testing.T)
		ctx        func(t *testing.T) (context.Context, context.CancelFunc)
		wantAction string
		wantClass  string
		wantDetail string
		forbidden  []string
	}{
		{
			name:       "build stream args",
			trackURL:   "https://example.com/SECRET_ID?token=SIDE%20TOKEN",
			wantAction: "build_stream_args",
			wantClass:  "music_error",
			wantDetail: "unsupported youtube URL",
			forbidden:  []string{"SECRET_ID", "SIDE TOKEN", "https://example.com"},
		},
		{
			name:     "start stream",
			trackURL: "https://youtu.be/SECRET_ID?token=SIDE%20TOKEN",
			setup: func(t *testing.T) {
				t.Helper()
				t.Setenv("PATH", t.TempDir())
			},
			wantAction: "start_stream",
			wantClass:  "music_stream_failure",
			wantDetail: "yt-dlp command failed",
			forbidden:  []string{"SECRET_ID", "SIDE TOKEN", "https://youtu.be"},
		},
		{
			name:     "download prebuffer",
			trackURL: "https://youtu.be/SECRET_ID?token=SIDE%20TOKEN",
			setup: func(t *testing.T) {
				t.Helper()
				writeMusicPlaybackFakeYTDLP(t, "#!/bin/sh\nexec /bin/sleep 30\n")
			},
			ctx: func(t *testing.T) (context.Context, context.CancelFunc) {
				t.Helper()
				return context.WithTimeout(context.Background(), 100*time.Millisecond)
			},
			wantAction: "download_prebuffer",
			wantClass:  "context_deadline_exceeded",
			wantDetail: "context deadline exceeded",
			forbidden:  []string{"SECRET_ID", "SIDE TOKEN", "https://youtu.be"},
		},
		{
			name:     "start transcode",
			trackURL: "https://youtu.be/SECRET_ID?token=SIDE%20TOKEN",
			setup: func(t *testing.T) {
				t.Helper()
				writeMusicPlaybackFakeYTDLP(t, "#!/bin/sh\n/bin/dd if=/dev/zero bs=1024 count=512 2>/dev/null\n")
			},
			wantAction: "start_transcode",
			wantClass:  "music_transcode_failure",
			wantDetail: "start music transcode",
			forbidden:  []string{"SECRET_ID", "SIDE TOKEN", "https://youtu.be"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.setup != nil {
				test.setup(t)
			}
			track := music.Track{
				GuildID:        "guild-1",
				VoiceChannelID: "voice-1",
				QueueItemID:    "queue-1",
				URL:            test.trackURL,
				Title:          "private song title",
			}

			b := &Bot{newMusicVoiceAdapterFn: func() voiceAdapter {
				return &recordingMusicVoiceAdapter{conn: &recordingMusicVoiceConnection{guildID: track.GuildID, channelID: track.VoiceChannelID}}
			}}
			lifecycle := musicSessionVoiceLifecycle{bot: b}
			conn, err := lifecycle.Join(context.Background(), track.GuildID, track.VoiceChannelID)
			if err != nil {
				t.Fatalf("join music voice: %v", err)
			}
			defer conn.Disconnect()

			logs := captureBotLogsAtLevel(t, "info", func() {
				playbackCtx := context.Background()
				if test.ctx != nil {
					ctx, cancel := test.ctx(t)
					defer cancel()
					playbackCtx = ctx
				}
				_ = b.playMusicTrackWithConnection(playbackCtx, conn, track)
			})

			for _, want := range []string{
				`event="music_playback"`,
				`action="` + test.wantAction + `"`,
				`outcome="failure"`,
				`error_class="` + test.wantClass + `"`,
				`error_detail="`,
				test.wantDetail,
				`error_fingerprint="sha256:`,
			} {
				if !strings.Contains(logs, want) {
					t.Fatalf("expected %q in logs:\n%s", want, logs)
				}
			}
			for _, forbidden := range append(test.forbidden, "private song title", "track_title=") {
				if strings.Contains(logs, forbidden) {
					t.Fatalf("music playback log leaked %q in logs:\n%s", forbidden, logs)
				}
			}
		})
	}
}

func TestMusicPlaybackFailureNotifierLogsSafeDiagnosticForSendFailure(t *testing.T) {
	b := newTestBot()
	trackURL := "https://youtu.be/SECRET_ID?token=SIDE%20TOKEN"
	track := music.Track{
		GuildID:       "guild-1",
		RequestedByID: "user-1",
		URL:           trackURL,
		Title:         "private song title",
		QueueItemID:   "queue-1",
	}
	handle := commandInteractionHandle{
		guildID: "guild-1",
		inner:   &discordInteraction{Member: &discordMember{User: &discordUser{ID: "user-1"}}},
	}
	b.createFollowupMessageHandleFn = func(commandInteractionHandle, bool, commandMessageSpec) (*discordMessage, error) {
		return nil, testMusicSafeDiagnosticError{
			message:     "discord followup failed",
			safeDetail:  "discord followup failed: proxy route failed status 503 title=private song title token=SECRET at /tmp/poolbot/panel",
			fingerprint: "sha256:notifierfailure",
		}
	}
	handle.followupDiscordSpecFn = func(discordMessageSpec) (*discordMessage, error) {
		return nil, testMusicSafeDiagnosticError{
			message:     "discord followup failed",
			safeDetail:  "discord followup failed: proxy route failed status 503 title=private song title token=SECRET at /tmp/poolbot/panel",
			fingerprint: "sha256:notifierfailure",
		}
	}
	b.registerMusicPlaybackFailureNotifier(track, handle, "panel-1")

	logs := captureBotLogsAtLevel(t, "info", func() {
		b.notifyMusicPlaybackFailure(music.SessionLogEvent{
			Event:         "music_session",
			Action:        "play_track",
			Outcome:       "failure",
			GuildID:       track.GuildID,
			RequestedByID: track.RequestedByID,
			TrackTitle:    track.Title,
			TrackURL:      track.URL,
			QueueItemID:   track.QueueItemID,
			Error:         errors.New("playback failed"),
		})
	})

	for _, want := range []string{
		`event="music_panel"`,
		`action="playback_failure_ephemeral"`,
		`error_class="music_error"`,
		`error_detail="`,
		`proxy route failed`,
		`error_status="503"`,
		`error_fingerprint="sha256:notifierfailure"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs:\n%s", want, logs)
		}
	}
	for _, forbidden := range []string{"SECRET_ID", "SIDE TOKEN", "private song title", "token=SECRET", "/tmp/poolbot", "https://youtu.be", "track_title="} {
		if strings.Contains(logs, forbidden) {
			t.Fatalf("music notifier log leaked %q in logs:\n%s", forbidden, logs)
		}
	}
}

type gatedMusicPlaybackConnection struct {
	*recordingMusicVoiceConnection
	firstFrame        chan struct{}
	releaseFirstFrame <-chan struct{}
	trackFrameEnds    []int
}

func (c *gatedMusicPlaybackConnection) Speaking(speaking bool) error {
	if !speaking {
		c.mu.Lock()
		c.trackFrameEnds = append(c.trackFrameEnds, len(c.frames))
		c.mu.Unlock()
	}
	return c.recordingMusicVoiceConnection.Speaking(speaking)
}

func (c *gatedMusicPlaybackConnection) SendOpusFrame(ctx context.Context, frame []byte) error {
	c.mu.Lock()
	firstFrame := len(c.frames) == 0
	disconnected := c.disconnectCalls != 0
	c.mu.Unlock()
	if disconnected {
		return errors.New("unexpected send after disconnect")
	}
	if err := c.recordingMusicVoiceConnection.SendOpusFrame(ctx, frame); err != nil {
		return err
	}
	if firstFrame {
		close(c.firstFrame)
		select {
		case <-c.releaseFirstFrame:
		case <-ctx.Done():
		}
	}
	return nil
}

func setupManagedMusicTestAudio(t *testing.T) (music.Track, music.Track) {
	t.Helper()
	first := music.Track{GuildID: "guild-1", VoiceChannelID: "voice-1", QueueItemID: "first", URL: "https://youtu.be/dQw4w9WgXcQ"}
	second := music.Track{GuildID: "guild-1", VoiceChannelID: "voice-1", QueueItemID: "second", URL: "https://youtu.be/9bZkp7q19f0"}
	tempDir := t.TempDir()
	firstWAV := filepath.Join(tempDir, "first.wav")
	secondWAV := filepath.Join(tempDir, "second.wav")
	writeMusicPlaybackTestWAV(t, firstWAV, "sine=frequency=440:duration=0.30")
	writeMusicPlaybackTestWAV(t, secondWAV, "sine=frequency=880:duration=0.10")
	const script = `#!/bin/sh
for url; do :; done
case "$url" in
  https://youtu.be/dQw4w9WgXcQ) exec /bin/cat "$POOLBOT_TEST_FIRST_WAV" ;;
  https://youtu.be/9bZkp7q19f0) exec /bin/cat "$POOLBOT_TEST_SECOND_WAV" ;;
  *) exit 1 ;;
esac
`
	if err := os.WriteFile(filepath.Join(tempDir, "yt-dlp"), []byte(script), 0o755); err != nil {
		t.Fatalf("write fake yt-dlp: %v", err)
	}
	t.Setenv("PATH", tempDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("YTDLP_PROXY", "")
	t.Setenv("POOLBOT_TEST_FIRST_WAV", firstWAV)
	t.Setenv("POOLBOT_TEST_SECOND_WAV", secondWAV)
	return first, second
}

func writeMusicPlaybackTestWAV(t *testing.T, path, input string) {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg is required for music playback integration")
	}
	cmd := exec.Command("ffmpeg", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", input, "-ar", "48000", "-ac", "2", path)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generate WAV: %v output=%s", err, output)
	}
}

func enqueueManagedMusicTestTrack(ctx context.Context, t *testing.T, manager *music.SessionManager, track music.Track) {
	t.Helper()
	if err := manager.Enqueue(ctx, track.GuildID, track); err != nil {
		t.Fatalf("enqueue music track %q: %v", track.QueueItemID, err)
	}
}

func waitForManagedMusicFirstFrame(ctx context.Context, t *testing.T, firstFrame <-chan struct{}) {
	t.Helper()
	select {
	case <-firstFrame:
	case <-ctx.Done():
		t.Fatalf("waiting for first music frame: %v", ctx.Err())
	}
}

func waitForManagedMusicPlaybackIdle(ctx context.Context, t *testing.T, manager *music.SessionManager, guildID string) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		snapshot := manager.Snapshot(guildID)
		if snapshot.Current == nil && len(snapshot.Queue) == 0 && !snapshot.Playing {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("waiting for music session to become idle: %v (snapshot=%+v)", ctx.Err(), snapshot)
		}
	}
}

// The Bot logs session transitions asynchronously, so idle alone is not proof
// that a track completed successfully or that its outcome has been logged yet.
func waitForManagedMusicTrackSuccess(ctx context.Context, t *testing.T, logPath string, track music.Track) {
	t.Helper()
	identity := fmt.Sprintf(` guild_id=%q voice_channel_id=%q queue_item_id=%q `, track.GuildID, track.VoiceChannelID, track.QueueItemID)
	const event = `event="music_session" action="play_track" outcome=`
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		logs, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatalf("read playback test log: %v", err)
		}
		for line := range strings.SplitSeq(string(logs), "\n") {
			if !strings.Contains(line, identity) {
				continue
			}
			switch {
			case strings.Contains(line, event+`"success"`):
				return
			case strings.Contains(line, event+`"failure"`):
				t.Fatalf("music track %q failed: %s", track.QueueItemID, line)
			}
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("waiting for music track %q to succeed: %v\n%s", track.QueueItemID, ctx.Err(), logs)
		}
	}
}

func assertManagedMusicAudioFrames(t *testing.T, frames [][]byte) {
	t.Helper()
	if len(frames) == 0 {
		t.Fatal("no audio frames sent")
	}
	for i, frame := range frames {
		if len(frame) == 0 || bytes.HasPrefix(frame, []byte("OpusHead")) || bytes.HasPrefix(frame, []byte("OpusTags")) {
			t.Fatalf("frame %d is empty or an Ogg Opus header: %x", i, frame)
		}
	}
}

// Observe the real player's return for single-track probes; Enqueue returns
// admission errors, and a canceled session need not log the playback error.
func newObservedManagedMusicPlayback(t *testing.T, b *Bot) (*music.SessionManager, <-chan error) {
	t.Helper()
	results := make(chan error, 2)
	player := music.TrackPlayerFunc(func(ctx context.Context, conn music.VoiceConnection, track music.Track) error {
		err := b.playMusicTrackWithConnection(ctx, conn, track)
		results <- err
		return err
	})
	manager := music.NewSessionManager(nil, music.WithVoiceLifecycle(musicSessionVoiceLifecycle{bot: b}, player))
	t.Cleanup(manager.Shutdown)
	return manager, results
}

func waitForManagedMusicPlaybackResult(ctx context.Context, t *testing.T, results <-chan error) error {
	t.Helper()
	select {
	case err := <-results:
		return err
	case <-ctx.Done():
		t.Fatalf("waiting for music player result: %v", ctx.Err())
		return nil
	}
}

func writeMusicPlaybackFakeYTDLP(t *testing.T, script string) {
	t.Helper()
	tempDir := t.TempDir()
	fakeYTDLP := filepath.Join(tempDir, "yt-dlp")
	if err := os.WriteFile(fakeYTDLP, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake yt-dlp: %v", err)
	}
	t.Setenv("PATH", tempDir)
}

func TestCollectInitialMusicOpusPacketsBuffersAudioFrames(t *testing.T) {
	packetStream := make(chan []byte, musicPlaybackInitialBufferFrames+3)
	packetReadResult := make(chan musicOpusPacketReadResult, 1)
	packetStream <- []byte("OpusHead")
	packetStream <- []byte("OpusTags")
	for i := 0; i < musicPlaybackInitialBufferFrames+1; i++ {
		packetStream <- []byte{byte(i + 1)}
	}

	packets, err := collectInitialMusicOpusPackets(context.Background(), packetStream, packetReadResult)
	if err != nil {
		t.Fatalf("collectInitialMusicOpusPackets returned error: %v", err)
	}
	if got, want := len(packets), musicPlaybackInitialBufferFrames+2; got != want {
		t.Fatalf("expected headers plus initial audio buffer length %d, got %d", want, got)
	}
	select {
	case packet := <-packetStream:
		if !bytes.Equal(packet, []byte{byte(musicPlaybackInitialBufferFrames + 1)}) {
			t.Fatalf("unexpected remaining packet: %#v", packet)
		}
	default:
		t.Fatal("expected one packet to remain after initial prebuffer")
	}
}

func TestMusicOpusFrameSchedulerSkipsWaitWhenBehind(t *testing.T) {
	waitCalls := 0
	scheduler := musicOpusFrameScheduler{
		next: time.Now().Add(-musicPlaybackFrameDuration),
		wait: func(context.Context, time.Duration) error {
			waitCalls++
			return nil
		},
	}

	if err := scheduler.Wait(context.Background()); err != nil {
		t.Fatalf("Wait returned error: %v", err)
	}
	if waitCalls != 0 {
		t.Fatalf("expected scheduler behind realtime not to wait, got %d calls", waitCalls)
	}
}

func TestMusicOpusFrameSchedulerResetsPacingWhenBehind(t *testing.T) {
	scheduler := musicOpusFrameScheduler{
		next: time.Now().Add(-time.Second),
		wait: func(context.Context, time.Duration) error {
			t.Fatal("behind scheduler must not sleep or catch up")
			return nil
		},
	}

	if err := scheduler.Wait(context.Background()); err != nil {
		t.Fatalf("Wait returned error: %v", err)
	}
	scheduler.MarkSent()

	delay := time.Until(scheduler.next)
	if delay <= 0 || delay > musicPlaybackFrameDuration {
		t.Fatalf("next delay after behind reset = %v, want one frame interval", delay)
	}
}
func TestMusicOpusFrameSchedulerShiftAccountsForPause(t *testing.T) {
	pausedFor := 2 * time.Second
	scheduler := musicOpusFrameScheduler{next: time.Now().Add(-time.Second)}
	scheduler.Shift(pausedFor)

	delay := time.Until(scheduler.next)
	if delay <= 900*time.Millisecond {
		t.Fatalf("expected scheduler to preserve normal pacing after pause, delay=%v", delay)
	}
}
func TestMusicPlaybackPauseBeforeSchedulerWaitShiftsPacing(t *testing.T) {
	ready := make(chan struct{})
	pauseNow := make(chan struct{})
	delayAfterResume := make(chan time.Duration, 1)

	manager := music.NewSessionManager(func(ctx context.Context, _ music.Track) error {
		control := music.PlaybackControlFromContext(ctx)
		if control == nil {
			t.Fatal("playback context missing control")
		}
		scheduler := &musicOpusFrameScheduler{next: time.Now().Add(musicPlaybackFrameDuration)}
		close(ready)
		<-pauseNow
		if err := waitForMusicPlaybackControlAndShiftScheduler(ctx, scheduler); err != nil {
			return err
		}
		delayAfterResume <- time.Until(scheduler.next)
		return nil
	})
	defer manager.Stop("guild-1")

	if err := manager.Enqueue(context.Background(), "guild-1", music.Track{URL: "https://example.com/song", VoiceChannelID: "voice-1"}); err != nil {
		t.Fatalf("Enqueue returned error: %v", err)
	}
	<-ready
	if !manager.Pause("guild-1") {
		t.Fatal("expected pause to change session state")
	}
	close(pauseNow)
	time.Sleep(60 * time.Millisecond)
	if !manager.Resume("guild-1") {
		t.Fatal("expected resume to change session state")
	}

	select {
	case delay := <-delayAfterResume:
		if delay <= 0 {
			t.Fatalf("expected pause duration to keep scheduler ahead of resume time, delay=%v", delay)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for playback pause gate")
	}
}
func buildMusicTestOggStream(packets [][]byte) []byte {
	var stream []byte
	for index, packet := range packets {
		stream = append(stream, buildTestOggPage(71, uint32(index), 0, []byte{byte(len(packet))}, packet)...)
	}
	return stream
}
