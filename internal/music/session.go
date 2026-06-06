package music

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

var ErrInvalidTrack = errors.New("music track is invalid")
var ErrQueueFull = errors.New("music queue is full")

type Track struct {
	GuildID        string
	URL            string
	Title          string
	Duration       string
	Thumbnail      string
	Uploader       string
	RequestedByID  string
	RequestedBy    string
	VoiceChannelID string
	IsLive         bool
}

type PlaybackFunc func(context.Context, Track) error

type SessionSnapshot struct {
	Current *Track
	Queue   []Track
	Playing bool
}

type SessionManager struct {
	mu              sync.Mutex
	sessions        map[string]*guildSession
	playback        PlaybackFunc
	maxQueueSize    int
	playbackTimeout time.Duration
}

type guildSession struct {
	queue         *Queue
	playing       bool
	current       *Track
	currentCancel context.CancelFunc
	generation    uint64
	skipRequested bool
	stopRequested bool
}

func NewSessionManager(playback PlaybackFunc, options ...SessionOption) *SessionManager {
	if playback == nil {
		playback = func(context.Context, Track) error { return nil }
	}
	manager := &SessionManager{
		sessions:        make(map[string]*guildSession),
		playback:        playback,
		maxQueueSize:    defaultMaxQueueSize,
		playbackTimeout: defaultPlaybackTimeout,
	}
	for _, option := range options {
		if option != nil {
			option(manager)
		}
	}
	return manager
}

func (m *SessionManager) Enqueue(ctx context.Context, guildID string, track Track) error {
	if ctx == nil {
		return fmt.Errorf("music enqueue context is nil")
	}
	if err := validateTrack(track); err != nil {
		return err
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return fmt.Errorf("%w: guild id is empty", ErrInvalidTrack)
	}

	m.mu.Lock()
	session := m.sessions[normalizedGuildID]
	if session == nil {
		session = &guildSession{queue: NewQueueWithCapacity(m.maxQueueSize)}
		m.sessions[normalizedGuildID] = session
	}
	if err := session.queue.Enqueue(track); err != nil {
		m.mu.Unlock()
		return err
	}
	if session.playing {
		m.mu.Unlock()
		return nil
	}
	session.generation++
	session.skipRequested = false
	session.stopRequested = false
	generation := session.generation
	session.playing = true
	m.mu.Unlock()

	go m.playLoop(ctx, normalizedGuildID, session, generation)
	return nil
}

func (m *SessionManager) Snapshot(guildID string) SessionSnapshot {
	if m == nil {
		return SessionSnapshot{}
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return SessionSnapshot{}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	session := m.sessions[normalizedGuildID]
	if session == nil {
		return SessionSnapshot{}
	}
	return SessionSnapshot{
		Current: copyTrackPtr(session.current),
		Queue:   session.queue.Snapshot(),
		Playing: session.playing,
	}
}

func (m *SessionManager) Skip(guildID string) bool {
	if m == nil {
		return false
	}
	cancel := m.markCurrentControl(guildID, true)
	if cancel == nil {
		return false
	}
	cancel()
	return true
}

func (m *SessionManager) Stop(guildID string) bool {
	if m == nil {
		return false
	}
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return false
	}

	m.mu.Lock()
	session := m.sessions[normalizedGuildID]
	if session == nil || (!session.playing && session.current == nil && len(session.queue.Snapshot()) == 0) {
		m.mu.Unlock()
		return false
	}
	session.stopRequested = true
	session.skipRequested = false
	session.generation++
	session.queue.Clear()
	cancel := session.currentCancel
	session.playing = false
	session.current = nil
	session.currentCancel = nil
	m.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	return true
}

func (m *SessionManager) playLoop(ctx context.Context, guildID string, session *guildSession, generation uint64) {
	for {
		m.mu.Lock()
		if m.sessions[guildID] != session || session.generation != generation {
			m.mu.Unlock()
			return
		}
		track, ok := session.queue.popFront()
		if !ok {
			session.playing = false
			m.mu.Unlock()
			return
		}
		playCtx, cancel := m.playbackContext(ctx)
		current := track
		session.current = &current
		session.currentCancel = cancel
		m.mu.Unlock()

		err := m.playback(playCtx, track)
		cancel()

		m.mu.Lock()
		currentSession := m.sessions[guildID]
		if currentSession != session || session.generation != generation {
			m.mu.Unlock()
			return
		}
		skipped := session.skipRequested
		stopped := session.stopRequested
		session.current = nil
		session.currentCancel = nil
		session.skipRequested = false
		if stopped {
			session.stopRequested = false
			session.playing = false
			m.mu.Unlock()
			return
		}
		if err != nil && !skipped {
			session.playing = false
			m.mu.Unlock()
			return
		}
		m.mu.Unlock()
	}
}

func (m *SessionManager) playbackContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if m.playbackTimeout == unlimitedPlaybackTime {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, m.playbackTimeout)
}

func (m *SessionManager) markCurrentControl(guildID string, skip bool) context.CancelFunc {
	normalizedGuildID := strings.TrimSpace(guildID)
	if normalizedGuildID == "" {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	session := m.sessions[normalizedGuildID]
	if session == nil || session.currentCancel == nil {
		return nil
	}
	if skip {
		session.skipRequested = true
	}
	return session.currentCancel
}

func copyTrackPtr(track *Track) *Track {
	if track == nil {
		return nil
	}
	copied := *track
	return &copied
}

func validateTrack(track Track) error {
	if strings.TrimSpace(track.URL) == "" {
		return fmt.Errorf("%w: url is empty", ErrInvalidTrack)
	}
	return nil
}
