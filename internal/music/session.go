package music

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// ErrInvalidTrack reports a track that cannot enter a music session.
var ErrInvalidTrack = errors.New("music track is invalid")

// ErrQueueFull reports that a guild music queue has reached its configured capacity.
var ErrQueueFull = errors.New("music queue is full")

// ErrVoiceChannelConflict reports that a guild session is owned by another voice channel.
var ErrVoiceChannelConflict = errors.New("music session is locked to another voice channel")

// Track describes a resolved music item queued for playback.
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

// PlaybackFunc plays a resolved track until completion or context cancellation.
type PlaybackFunc func(context.Context, Track) error

// SessionSnapshot captures a guild session's current playback and queued tracks.
type SessionSnapshot struct {
	Current *Track
	Queue   []Track
	Playing bool
}

// SessionManager owns music playback queues for Discord guilds.
type SessionManager struct {
	mu              sync.Mutex
	sessions        map[string]*guildSession
	playback        PlaybackFunc
	maxQueueSize    int
	playbackTimeout time.Duration
}

type guildSession struct {
	queue                *Queue
	playing              bool
	current              *Track
	currentCancel        context.CancelFunc
	loopCancel           context.CancelFunc
	done                 chan struct{}
	targetVoiceChannelID string
	generation           uint64
	skipRequested        bool
	stopRequested        bool
}

// NewSessionManager creates a music session manager with optional queue and timeout settings.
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

// Enqueue adds a track to a guild session and starts playback when idle.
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
	previousTargetVoiceChannelID := session.targetVoiceChannelID
	trackVoiceChannelID := strings.TrimSpace(track.VoiceChannelID)
	if session.targetVoiceChannelID == "" {
		session.targetVoiceChannelID = trackVoiceChannelID
	} else if trackVoiceChannelID != "" && session.targetVoiceChannelID != trackVoiceChannelID {
		m.mu.Unlock()
		return ErrVoiceChannelConflict
	}
	if err := session.queue.Enqueue(track); err != nil {
		session.targetVoiceChannelID = previousTargetVoiceChannelID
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
	loopCtx, loopCancel := context.WithCancel(ctx)
	session.loopCancel = loopCancel
	done := make(chan struct{})
	session.done = done
	m.mu.Unlock()

	go m.playLoop(loopCtx, normalizedGuildID, session, generation, done)
	return nil
}

// Snapshot returns a copy of a guild session's current playback state.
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

func (m *SessionManager) playLoop(ctx context.Context, guildID string, session *guildSession, generation uint64, done chan struct{}) {
	defer close(done)
	for {
		m.mu.Lock()
		if m.sessions[guildID] != session || session.generation != generation {
			m.mu.Unlock()
			return
		}
		track, ok := session.queue.popFront()
		if !ok {
			session.playing = false
			session.targetVoiceChannelID = ""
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
			session.targetVoiceChannelID = ""
			m.mu.Unlock()
			return
		}
		if err != nil && !skipped {
			if session.queue.empty() {
				session.playing = false
				session.targetVoiceChannelID = ""
				m.mu.Unlock()
				return
			}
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
