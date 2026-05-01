package discordvoice

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
)

func TestJoinDelegatesToForkVoiceConnection(t *testing.T) {
	opusSend := make(chan []byte, 1)
	dead := make(chan struct{})
	voice := &discordgo.VoiceConnection{GuildID: "guild-1", OpusSend: opusSend}
	setVoiceDeadChannel(t, voice, dead)

	oldSpeaking := voiceConnectionSpeaking
	oldDisconnect := voiceConnectionDisconnect
	t.Cleanup(func() {
		voiceConnectionSpeaking = oldSpeaking
		setVoiceConnectionDisconnectHook(oldDisconnect)
	})

	speakingCalls := make([]bool, 0, 1)
	voiceConnectionSpeaking = func(conn *discordgo.VoiceConnection, state bool) error {
		if conn != voice {
			t.Fatalf("Speaking used unexpected voice connection %p", conn)
		}
		speakingCalls = append(speakingCalls, state)
		return nil
	}
	disconnectCalls := 0
	setVoiceConnectionDisconnectHook(func(ctx context.Context, conn *discordgo.VoiceConnection) error {
		if conn != voice {
			t.Fatalf("Disconnect used unexpected voice connection %p", conn)
		}
		disconnectCalls++
		return nil
	})

	session := &fakeJoinSession{}
	session.joinVoiceFunc = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordgo.VoiceConnection, error) {
		if ctx == nil {
			t.Fatal("expected non-nil join context")
		}
		if guildID != "guild-1" || channelID != "voice-1" {
			t.Fatalf("unexpected join args: %s/%s", guildID, channelID)
		}
		if mute || deaf {
			t.Fatalf("unexpected mute/deaf join flags: %t/%t", mute, deaf)
		}
		return voice, nil
	}

	conn, err := Join(context.Background(), session, "guild-1", "voice-1", JoinConfig{})
	if err != nil {
		t.Fatalf("Join returned error: %v", err)
	}
	if got, want := conn.GuildID(), "guild-1"; got != want {
		t.Fatalf("GuildID() = %q, want %q", got, want)
	}
	if got, want := conn.ChannelID(), "voice-1"; got != want {
		t.Fatalf("ChannelID() = %q, want %q", got, want)
	}
	if len(session.snapshotJoinCalls()) != 1 {
		t.Fatalf("expected one ChannelVoiceJoin call, got %d", len(session.snapshotJoinCalls()))
	}

	if err := conn.Speaking(true); err != nil {
		t.Fatalf("Speaking(true) returned error: %v", err)
	}
	if !reflect.DeepEqual(speakingCalls, []bool{true}) {
		t.Fatalf("expected Speaking to delegate once, got %v", speakingCalls)
	}

	frame := []byte{0x01, 0x02, 0x03, 0x04}
	if err := conn.SendOpusFrame(context.Background(), frame); err != nil {
		t.Fatalf("SendOpusFrame returned error: %v", err)
	}
	select {
	case got := <-opusSend:
		if !bytes.Equal(got, frame) {
			t.Fatalf("OpusSend frame = %x, want %x", got, frame)
		}
	case <-time.After(time.Second):
		t.Fatal("expected opus frame to be forwarded to fork voice connection")
	}

	if err := conn.Disconnect(); err != nil {
		t.Fatalf("Disconnect returned error: %v", err)
	}
	if disconnectCalls != 1 {
		t.Fatalf("expected Disconnect to delegate once, got %d", disconnectCalls)
	}
}

func TestJoinCachesDeadChannelOnTransportConnection(t *testing.T) {
	opusSend := make(chan []byte, 1)
	dead := make(chan struct{})
	voice := &discordgo.VoiceConnection{GuildID: "guild-1", OpusSend: opusSend}
	setVoiceDeadChannel(t, voice, dead)

	session := &fakeJoinSession{}
	session.joinVoiceFunc = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordgo.VoiceConnection, error) {
		return voice, nil
	}

	conn, err := Join(context.Background(), session, "guild-1", "voice-1", JoinConfig{})
	if err != nil {
		t.Fatalf("Join returned error: %v", err)
	}
	transportConn, ok := conn.(*transportConnection)
	if !ok {
		t.Fatalf("expected transportConnection, got %T", conn)
	}
	if transportConn.dead != dead {
		t.Fatal("expected Join to cache the voice dead channel on transportConnection")
	}
}

func TestJoinSendsLeaveAfterContextCancellation(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	session := &fakeJoinSession{}
	session.joinVoiceFunc = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordgo.VoiceConnection, error) {
		close(started)
		select {
		case <-release:
			return &discordgo.VoiceConnection{GuildID: guildID, OpusSend: make(chan []byte, 1)}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	done := make(chan struct{})
	var gotConn Connection
	var gotErr error
	go func() {
		gotConn, gotErr = Join(ctx, session, "guild-1", "voice-1", JoinConfig{})
		close(done)
	}()

	<-started
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("join did not return after cancellation")
	}
	if gotConn != nil {
		t.Fatalf("expected no connection on cancellation, got %#v", gotConn)
	}
	if gotErr != context.Canceled {
		t.Fatalf("expected context.Canceled, got %v", gotErr)
	}

	close(release)
	waitForJoinWorkersToExit(t)
}

func TestJoinCancellationWithHungJoinLeavesOnlyJoinWorkerActive(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
	})

	session := &fakeJoinSession{}
	session.joinVoiceFunc = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordgo.VoiceConnection, error) {
		close(started)
		select {
		case <-release:
			return &discordgo.VoiceConnection{GuildID: guildID, OpusSend: make(chan []byte, 1)}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	done := make(chan error, 1)
	go func() {
		_, err := Join(ctx, session, "guild-1", "voice-1", JoinConfig{})
		done <- err
	}()

	<-started
	cancel()
	releaseOnce.Do(func() { close(release) })

	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("join did not return after cancellation")
	}

	waitForJoinWorkersToExit(t)
}

func TestJoinReturnsPromptlyWhenVoiceConnectionExists(t *testing.T) {
	opusSend := make(chan []byte, 1)
	dead := make(chan struct{})
	voice := &discordgo.VoiceConnection{GuildID: "guild-1", OpusSend: opusSend}
	setVoiceDeadChannel(t, voice, dead)
	session := &fakeJoinSession{}
	session.joinVoiceFunc = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordgo.VoiceConnection, error) {
		return voice, nil
	}

	done := make(chan struct{})
	var conn Connection
	var err error
	go func() {
		conn, err = Join(context.Background(), session, "guild-1", "voice-1", JoinConfig{})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("join did not return promptly before send readiness")
	}
	if err != nil {
		t.Fatalf("Join returned error: %v", err)
	}
	if conn == nil {
		t.Fatal("expected connection after join")
	}
}

func TestSpeakingDelegatesPromptly(t *testing.T) {
	opusSend := make(chan []byte, 1)
	dead := make(chan struct{})
	voice := &discordgo.VoiceConnection{GuildID: "guild-1", OpusSend: opusSend}
	setVoiceDeadChannel(t, voice, dead)

	oldSpeaking := voiceConnectionSpeaking
	t.Cleanup(func() {
		voiceConnectionSpeaking = oldSpeaking
	})
	speakingCalls := 0
	voiceConnectionSpeaking = func(conn *discordgo.VoiceConnection, state bool) error {
		if conn != voice || !state {
			t.Fatalf("unexpected speaking call: conn=%p state=%t", conn, state)
		}
		speakingCalls++
		return nil
	}

	session := &fakeJoinSession{}
	session.joinVoiceFunc = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordgo.VoiceConnection, error) {
		return voice, nil
	}

	conn, err := Join(context.Background(), session, "guild-1", "voice-1", JoinConfig{})
	if err != nil {
		t.Fatalf("Join returned error: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- conn.Speaking(true)
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Speaking returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Speaking did not return promptly")
	}
	if speakingCalls != 1 {
		t.Fatalf("expected one speaking call, got %d", speakingCalls)
	}
}

func TestSendOpusFrameCancellationReturnsCanceledWhenOpusSendIsBlocked(t *testing.T) {
	opusSend := make(chan []byte)
	dead := make(chan struct{})
	voice := &discordgo.VoiceConnection{GuildID: "guild-1", OpusSend: opusSend}
	setVoiceDeadChannel(t, voice, dead)

	session := &fakeJoinSession{}
	session.joinVoiceFunc = func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordgo.VoiceConnection, error) {
		return voice, nil
	}

	conn, err := Join(context.Background(), session, "guild-1", "voice-1", JoinConfig{})
	if err != nil {
		t.Fatalf("Join returned error: %v", err)
	}

	done := make(chan error, 1)
	ctx, cancelCtx := context.WithCancel(context.Background())
	cancelCtx()
	go func() {
		done <- conn.SendOpusFrame(ctx, []byte{0x01, 0x02})
	}()

	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("SendOpusFrame did not return after cancellation")
	}
}

func TestPendingOpusFramesReportsBufferedPackets(t *testing.T) {
	opusSend := make(chan []byte, 2)
	dead := make(chan struct{})
	voice := &discordgo.VoiceConnection{GuildID: "guild-1", OpusSend: opusSend}
	setVoiceDeadChannel(t, voice, dead)
	conn := &transportConnection{voice: voice, guildID: "guild-1", channelID: "voice-1", dead: dead}

	opusSend <- []byte{0x01}
	if got := conn.PendingOpusFrames(); got != 1 {
		t.Fatalf("PendingOpusFrames() = %d, want 1", got)
	}
	opusSend <- []byte{0x02}
	if got := conn.PendingOpusFrames(); got != 2 {
		t.Fatalf("PendingOpusFrames() = %d, want 2", got)
	}
	<-opusSend
	if got := conn.PendingOpusFrames(); got != 1 {
		t.Fatalf("PendingOpusFrames() after drain = %d, want 1", got)
	}
}

func TestTransportConnectionRequiresPlaybackSpeakingBeforeFirstSend(t *testing.T) {
	conn := &transportConnection{}

	if !conn.ForcePreSignalTTSPlaybackSpeaking() {
		t.Fatal("expected discordgo transport to force playback-layer speaking before first Opus send")
	}
	if conn.DelaySpeakingUntilFirstOpusSend() {
		t.Fatal("expected discordgo transport to require playback-layer speaking before first Opus send")
	}
}

func TestSpeakingReturnsTransportNotReadyWhenDeadChannelClosed(t *testing.T) {
	dead := make(chan struct{})
	close(dead)
	voice := &discordgo.VoiceConnection{GuildID: "guild-1", OpusSend: make(chan []byte, 1), Dead: dead}
	conn := &transportConnection{voice: voice, guildID: "guild-1", channelID: "voice-1"}

	err := conn.Speaking(true)
	if !errors.Is(err, ErrVoiceTransportNotReady) {
		t.Fatalf("expected ErrVoiceTransportNotReady, got %v", err)
	}
}

func TestSendOpusFrameReturnsTransportNotReadyWhenDeadChannelClosed(t *testing.T) {
	dead := make(chan struct{})
	close(dead)
	voice := &discordgo.VoiceConnection{GuildID: "guild-1", OpusSend: make(chan []byte), Dead: dead}
	conn := &transportConnection{voice: voice, guildID: "guild-1", channelID: "voice-1"}

	err := conn.SendOpusFrame(context.Background(), []byte{0x01, 0x02})
	if !errors.Is(err, ErrVoiceTransportNotReady) {
		t.Fatalf("expected ErrVoiceTransportNotReady, got %v", err)
	}
}

func goroutineDump() string {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	return string(buf[:n])
}

func waitForJoinWorkersToExit(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		dump := goroutineDump()
		count := strings.Count(dump, "poolbot/internal/discordvoice.runJoinCall")
		if count == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected no active join workers after cancellation, got %d\n%s", count, dump)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type manualJoinCall struct {
	guildID   string
	channelID string
	mute      bool
	deaf      bool
}

type fakeJoinSession struct {
	mu            sync.Mutex
	joinCalls     []manualJoinCall
	joinVoiceFunc func(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordgo.VoiceConnection, error)
}

func (s *fakeJoinSession) ChannelVoiceJoin(ctx context.Context, guildID, channelID string, mute, deaf bool) (*discordgo.VoiceConnection, error) {
	s.mu.Lock()
	s.joinCalls = append(s.joinCalls, manualJoinCall{guildID: guildID, channelID: channelID, mute: mute, deaf: deaf})
	joinVoiceFunc := s.joinVoiceFunc
	s.mu.Unlock()
	if joinVoiceFunc != nil {
		return joinVoiceFunc(ctx, guildID, channelID, mute, deaf)
	}
	return nil, nil
}

func (s *fakeJoinSession) snapshotJoinCalls() []manualJoinCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]manualJoinCall(nil), s.joinCalls...)
}

func setVoiceDeadChannel(t *testing.T, voice *discordgo.VoiceConnection, dead <-chan struct{}) {
	t.Helper()
	field := reflect.ValueOf(voice).Elem().FieldByName("Dead")
	if !field.IsValid() || !field.CanSet() || field.Kind() != reflect.Chan {
		t.Fatal("voice connection Dead field is not settable in test")
	}
	field.Set(reflect.ValueOf(dead))
}

func setVoiceConnectionDisconnectHook(fn func(context.Context, *discordgo.VoiceConnection) error) {
	voiceTransportHookMu.Lock()
	defer voiceTransportHookMu.Unlock()
	voiceConnectionDisconnect = fn
}
