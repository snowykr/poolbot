package bot

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"poolbot/internal/disgovoice"

	"poolbot/internal/music"
)

func TestPlayMusicTrackUsesYtDlpFfmpegAndVoicePath(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg is required for music integration canary")
	}
	tempDir := t.TempDir()
	wavPath := filepath.Join(tempDir, "input.wav")
	cmd := exec.Command("ffmpeg",
		"-hide_banner",
		"-loglevel", "error",
		"-f", "lavfi",
		"-i", "sine=frequency=440:duration=0.12",
		"-ar", "48000",
		"-ac", "2",
		wavPath,
	)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("generate wav: %v output=%s", err, output)
	}
	fakeYtDlp := filepath.Join(tempDir, "yt-dlp")
	if err := os.WriteFile(fakeYtDlp, []byte("#!/bin/sh\ncat \"$POOLBOT_TEST_WAV\"\n"), 0o755); err != nil {
		t.Fatalf("write fake yt-dlp: %v", err)
	}
	t.Setenv("PATH", tempDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("POOLBOT_TEST_WAV", wavPath)
	t.Setenv("YTDLP_PROXY", "")

	conn := &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	b := &Bot{newMusicVoiceAdapterFn: func() voiceAdapter {
		return &recordingMusicVoiceAdapter{conn: conn}
	}}
	reset := setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil })
	defer reset()

	err := b.playMusicTrack(context.Background(), music.Track{
		GuildID:        "guild-1",
		VoiceChannelID: "voice-1",
		URL:            "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
	})
	if err != nil {
		t.Fatalf("playMusicTrack returned error: %v", err)
	}
	if len(conn.frames) == 0 {
		t.Fatal("expected non-header opus frames to be sent")
	}
	if conn.disconnectCalls != 1 {
		t.Fatalf("expected successful playback to disconnect once, got %d", conn.disconnectCalls)
	}
}

func TestMusicPlaybackDisconnectsAfterSuccess(t *testing.T) {
	conn := &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	adapter := &recordingMusicVoiceAdapter{conn: conn}
	b := &Bot{newMusicVoiceAdapterFn: func() voiceAdapter { return adapter }}

	reset := setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil })
	defer reset()

	ogg := buildMusicTestOggStream([][]byte{
		[]byte("OpusHead"),
		[]byte("OpusTags"),
		{0x11, 0x22, 0x33},
	})
	if err := b.runMusicPlayback(context.Background(), musicPlaybackRequest{
		GuildID:        "guild-1",
		VoiceChannelID: "voice-1",
		OggOpus:        bytes.NewReader(ogg),
	}); err != nil {
		t.Fatalf("runMusicPlayback returned error: %v", err)
	}
	if conn.disconnectCalls != 1 {
		t.Fatalf("expected disconnect after successful playback, got %d", conn.disconnectCalls)
	}
}

func TestMusicPlaybackUsesMusicVoiceAdapterInsteadOfTTSAdapter(t *testing.T) {
	musicConn := &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	musicAdapter := &recordingMusicVoiceAdapter{conn: musicConn}
	ttsAdapter := &recordingMusicVoiceAdapter{conn: &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-tts"}}
	b := &Bot{
		newMusicVoiceAdapterFn: func() voiceAdapter { return musicAdapter },
		newTTSVoiceAdapterFn:   func() voiceAdapter { return ttsAdapter },
	}

	reset := setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil })
	defer reset()

	ogg := buildMusicTestOggStream([][]byte{
		[]byte("OpusHead"),
		[]byte("OpusTags"),
		{0x11},
	})
	if err := b.runMusicPlayback(context.Background(), musicPlaybackRequest{
		GuildID:        "guild-1",
		VoiceChannelID: "voice-1",
		OggOpus:        bytes.NewReader(ogg),
	}); err != nil {
		t.Fatalf("runMusicPlayback returned error: %v", err)
	}
	if musicAdapter.joinCalls != 1 {
		t.Fatalf("expected music adapter join once, got %d", musicAdapter.joinCalls)
	}
	if ttsAdapter.joinCalls != 0 {
		t.Fatalf("expected TTS adapter not to be used for music playback, got %d joins", ttsAdapter.joinCalls)
	}
}

func TestMusicPlaybackDoesNotFallbackToTTSVoiceAdapter(t *testing.T) {
	ttsAdapter := &recordingMusicVoiceAdapter{conn: &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-tts"}}
	b := &Bot{newTTSVoiceAdapterFn: func() voiceAdapter { return ttsAdapter }}

	ogg := buildMusicTestOggStream([][]byte{
		[]byte("OpusHead"),
		[]byte("OpusTags"),
		{0x11},
	})
	err := b.runMusicPlayback(context.Background(), musicPlaybackRequest{
		GuildID:        "guild-1",
		VoiceChannelID: "voice-1",
		OggOpus:        bytes.NewReader(ogg),
	})
	if !errors.Is(err, errMusicDisgoVoiceManagerUnavailable) {
		t.Fatalf("expected unavailable music voice manager, got %v", err)
	}
	if ttsAdapter.joinCalls != 0 {
		t.Fatalf("expected TTS adapter not to be used as music fallback, got %d joins", ttsAdapter.joinCalls)
	}
}

func TestMusicPlaybackJoinsVoiceAndSendsFrames(t *testing.T) {
	conn := &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	adapter := &recordingMusicVoiceAdapter{conn: conn}
	b := &Bot{newMusicVoiceAdapterFn: func() voiceAdapter { return adapter }}

	reset := setMusicPlaybackFrameWaitForTest(func(context.Context, time.Duration) error { return nil })
	defer reset()

	ogg := buildMusicTestOggStream([][]byte{
		[]byte("OpusHead"),
		[]byte("OpusTags"),
		{0x11, 0x22, 0x33},
		{0x44, 0x55},
	})
	err := b.runMusicPlayback(context.Background(), musicPlaybackRequest{
		GuildID:        "guild-1",
		VoiceChannelID: "voice-1",
		OggOpus:        bytes.NewReader(ogg),
	})
	if err != nil {
		t.Fatalf("runMusicPlayback returned error: %v", err)
	}

	if adapter.joinCalls != 1 {
		t.Fatalf("expected one join call, got %d", adapter.joinCalls)
	}
	if adapter.guildID != "guild-1" || adapter.channelID != "voice-1" {
		t.Fatalf("unexpected join target: %s/%s", adapter.guildID, adapter.channelID)
	}
	if len(conn.frames) != 2 {
		t.Fatalf("expected two audio frames, got %d", len(conn.frames))
	}
	if !bytes.Equal(conn.frames[0], []byte{0x11, 0x22, 0x33}) || !bytes.Equal(conn.frames[1], []byte{0x44, 0x55}) {
		t.Fatalf("unexpected frames: %#v", conn.frames)
	}
	if got := conn.speakingStates; len(got) != 2 || !got[0] || got[1] {
		t.Fatalf("expected speaking true then false, got %#v", got)
	}
}

func TestMusicPlaybackStopsOnContextCancel(t *testing.T) {
	adapter := &recordingMusicVoiceAdapter{conn: &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1"}}
	b := &Bot{newMusicVoiceAdapterFn: func() voiceAdapter { return adapter }}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := b.runMusicPlayback(ctx, musicPlaybackRequest{
		GuildID:        "guild-1",
		VoiceChannelID: "voice-1",
		OggOpus:        bytes.NewReader(buildMusicTestOggStream([][]byte{{0x11}})),
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if adapter.joinCalls != 0 {
		t.Fatalf("expected no join after cancellation, got %d", adapter.joinCalls)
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
				writeMusicPlaybackFakeYTDLP(t, "#!/bin/sh\n/bin/sleep 30\n")
			},
			ctx: func(t *testing.T) (context.Context, context.CancelFunc) {
				t.Helper()
				return context.WithTimeout(context.Background(), 10*time.Millisecond)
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
			playbackCtx := context.Background()
			cancel := func() {}
			if test.ctx != nil {
				playbackCtx, cancel = test.ctx(t)
			}
			defer cancel()
			track := music.Track{
				GuildID:        "guild-1",
				VoiceChannelID: "voice-1",
				QueueItemID:    "queue-1",
				URL:            test.trackURL,
				Title:          "private song title",
			}

			logs := captureBotLogsAtLevel(t, "info", func() {
				_ = (&Bot{}).playMusicTrackWithConnection(playbackCtx, nil, track)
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
