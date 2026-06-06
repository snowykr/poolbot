package bot

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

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
	b := &Bot{newTTSVoiceAdapterFn: func() voiceAdapter {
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
	b := &Bot{newTTSVoiceAdapterFn: func() voiceAdapter { return adapter }}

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

func TestMusicPlaybackJoinsVoiceAndSendsFrames(t *testing.T) {
	conn := &recordingMusicVoiceConnection{guildID: "guild-1", channelID: "voice-1"}
	adapter := &recordingMusicVoiceAdapter{conn: conn}
	b := &Bot{newTTSVoiceAdapterFn: func() voiceAdapter { return adapter }}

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
	b := &Bot{newTTSVoiceAdapterFn: func() voiceAdapter { return adapter }}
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

func buildMusicTestOggStream(packets [][]byte) []byte {
	var stream []byte
	for index, packet := range packets {
		stream = append(stream, buildTestOggPage(71, uint32(index), 0, []byte{byte(len(packet))}, packet)...)
	}
	return stream
}

type recordingMusicVoiceAdapter struct {
	conn      voiceConnection
	joinErr   error
	joinCalls int
	guildID   string
	channelID string
}

func (a *recordingMusicVoiceAdapter) Join(ctx context.Context, guildID, channelID string, mute, deaf bool) (voiceConnection, error) {
	if ctx == nil {
		return nil, errors.New("join context is nil")
	}
	a.joinCalls++
	a.guildID = guildID
	a.channelID = channelID
	if a.joinErr != nil {
		return nil, a.joinErr
	}
	return a.conn, nil
}

type recordingMusicVoiceConnection struct {
	mu              sync.Mutex
	guildID         string
	channelID       string
	speakingStates  []bool
	frames          [][]byte
	disconnectCalls int
}

func (c *recordingMusicVoiceConnection) GuildID() string {
	return c.guildID
}

func (c *recordingMusicVoiceConnection) ChannelID() string {
	return c.channelID
}

func (c *recordingMusicVoiceConnection) Speaking(state bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.speakingStates = append(c.speakingStates, state)
	return nil
}

func (c *recordingMusicVoiceConnection) SendOpusFrame(_ context.Context, frame []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frames = append(c.frames, append([]byte(nil), frame...))
	return nil
}

func (c *recordingMusicVoiceConnection) Disconnect() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.disconnectCalls++
	return nil
}

func setMusicPlaybackFrameWaitForTest(wait func(context.Context, time.Duration) error) func() {
	musicPlaybackFrameWaitMu.Lock()
	previous := musicPlaybackFrameWait
	musicPlaybackFrameWait = wait
	musicPlaybackFrameWaitMu.Unlock()
	return func() {
		musicPlaybackFrameWaitMu.Lock()
		musicPlaybackFrameWait = previous
		musicPlaybackFrameWaitMu.Unlock()
	}
}
