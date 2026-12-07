package music

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

const (
	testGuild   = "guild-1"
	testChannel = "voice-1"
	watchdog    = time.Minute
)

func track(title string) Track {
	return Track{URL: "https://example.test/" + title, Title: title, VoiceChannelID: testChannel}
}

type fakeConn struct {
	voice     *fakeVoice
	guildID   string
	channelID string
}

func (c *fakeConn) GuildID() string   { return c.guildID }
func (c *fakeConn) ChannelID() string { return c.channelID }
func (c *fakeConn) Disconnect() error { return c.voice.disconnect() }

type fakeVoice struct {
	mu                 sync.Mutex
	joinAttempts       int
	joins              int
	disconnectAttempts int
	disconnects        int
	onJoin             func(ctx context.Context, attempt int) error
	onDisconnect       func(attempt int)
}

func (v *fakeVoice) Join(ctx context.Context, guildID, channelID string) (VoiceConnection, error) {
	v.mu.Lock()
	v.joinAttempts++
	attempt, hook := v.joinAttempts, v.onJoin
	v.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, attempt); err != nil {
			return nil, err
		}
	}
	v.mu.Lock()
	v.joins++
	v.mu.Unlock()
	return &fakeConn{voice: v, guildID: guildID, channelID: channelID}, nil
}

func (v *fakeVoice) disconnect() error {
	v.mu.Lock()
	v.disconnectAttempts++
	attempt, hook := v.disconnectAttempts, v.onDisconnect
	v.mu.Unlock()
	if hook != nil {
		hook(attempt)
	}
	v.mu.Lock()
	v.disconnects++
	v.mu.Unlock()
	return nil
}

func (v *fakeVoice) counts() (joins, disconnects int) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.joins, v.disconnects
}

type play struct {
	Track   Track
	Attempt PlaybackAttempt
	Ctx     context.Context
	result  chan error
}

func (p *play) finish(err error) { p.result <- err }

type recorder[T any] struct {
	mu    sync.Mutex
	items []T
}

func (r *recorder[T]) add(item T) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items = append(r.items, item)
}

func (r *recorder[T]) all() []T {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]T(nil), r.items...)
}

func (r *recorder[T]) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items = nil
}

type harness struct {
	t        *testing.T
	manager  *SessionManager
	voice    *fakeVoice
	plays    chan *play
	started  *recorder[string]
	logs     *recorder[SessionLogEvent]
	events   *recorder[SessionEvent]
	onCancel func(Track) error
}

func newHarness(t *testing.T, options ...SessionOption) *harness {
	t.Helper()
	h := &harness{
		t:       t,
		voice:   &fakeVoice{},
		plays:   make(chan *play),
		started: &recorder[string]{},
		logs:    &recorder[SessionLogEvent]{},
		events:  &recorder[SessionEvent]{},
	}
	defaults := []SessionOption{
		WithVoiceLifecycle(h.voice, TrackPlayerFunc(h.play)),
		WithLogCallback(h.logs.add),
		WithEventCallback(h.events.add),
	}
	h.manager = NewSessionManager(nil, append(defaults, options...)...)
	t.Cleanup(h.manager.Shutdown)
	return h
}

func (h *harness) play(ctx context.Context, _ VoiceConnection, track Track) error {
	h.started.add(track.Title)
	attempt, _ := PlaybackAttemptFromContext(ctx)
	p := &play{Track: track, Attempt: attempt, Ctx: ctx, result: make(chan error, 1)}
	select {
	case h.plays <- p:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-p.result:
		return err
	case <-ctx.Done():
		if h.onCancel != nil {
			if err := h.onCancel(track); err != nil {
				return err
			}
		}
		return ctx.Err()
	}
}

func (h *harness) holdDisconnect(attempt int) (release func()) {
	hold := make(chan struct{})
	release = sync.OnceFunc(func() { close(hold) })
	h.t.Cleanup(release)
	h.voice.onDisconnect = func(n int) {
		if attempt == 0 || n == attempt {
			<-hold
		}
	}
	return release
}

func (h *harness) enqueue(titles ...string) {
	h.t.Helper()
	for _, title := range titles {
		if err := h.manager.Enqueue(context.Background(), testGuild, track(title)); err != nil {
			h.t.Fatalf("Enqueue(%q) returned error: %v", title, err)
		}
	}
}

func (h *harness) expectPlay(title string) *play {
	h.t.Helper()
	select {
	case p := <-h.plays:
		if p.Track.Title != title {
			h.t.Fatalf("started %q, want %q", p.Track.Title, title)
		}
		return p
	case <-time.After(watchdog):
		h.t.Fatalf("%q never started", title)
		return nil
	}
}

func (h *harness) expectNoPlay() {
	h.t.Helper()
	synctest.Wait()
	select {
	case p := <-h.plays:
		h.t.Fatalf("unexpected playback of %q", p.Track.Title)
	default:
	}
}

func (h *harness) expectIdle() {
	h.t.Helper()
	synctest.Wait()
	snapshot := h.manager.Snapshot(testGuild)
	if snapshot.Playing || snapshot.Current != nil || len(snapshot.Queue) != 0 || !snapshot.CurrentStartedAt.IsZero() || !snapshot.CurrentEstimatedEndAt.IsZero() {
		h.t.Fatalf("snapshot = %+v, want an idle session", snapshot)
	}
	if got := h.manager.CurrentTargetVoiceChannelID(testGuild); got != "" {
		h.t.Fatalf("target voice channel = %q, want it released", got)
	}
}

func (h *harness) expectCounts(wantJoins, wantDisconnects int) {
	h.t.Helper()
	synctest.Wait()
	if joins, disconnects := h.voice.counts(); joins != wantJoins || disconnects != wantDisconnects {
		h.t.Fatalf("joins/disconnects = %d/%d, want %d/%d", joins, disconnects, wantJoins, wantDisconnects)
	}
}

func (h *harness) logsWhere(match func(SessionLogEvent) bool) []SessionLogEvent {
	synctest.Wait()
	var matched []SessionLogEvent
	for _, event := range h.logs.all() {
		if event.Event == "music_session" && match(event) {
			matched = append(matched, event)
		}
	}
	return matched
}

func (h *harness) failureLogs() []SessionLogEvent {
	return h.logsWhere(func(event SessionLogEvent) bool {
		return event.Outcome == "failure" && (event.Action == "play_track" || event.Action == "join")
	})
}

func await[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(watchdog):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

func expectPending[T any](t *testing.T, ch <-chan T, what string) {
	t.Helper()
	synctest.Wait()
	select {
	case <-ch:
		t.Fatalf("%s happened too early", what)
	default:
	}
}
