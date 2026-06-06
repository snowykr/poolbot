package music

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
)

var ErrInvalidTrack = errors.New("music track is invalid")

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

type Queue struct {
	mu     sync.RWMutex
	tracks []Track
}

type SessionManager struct {
	mu       sync.Mutex
	sessions map[string]*guildSession
	playback PlaybackFunc
}

type guildSession struct {
	queue   *Queue
	playing bool
}

func NewQueue() *Queue {
	return &Queue{}
}

func (q *Queue) Enqueue(track Track) error {
	if err := validateTrack(track); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.tracks = append(q.tracks, track)
	return nil
}

func (q *Queue) Snapshot() []Track {
	if q == nil {
		return nil
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	return append([]Track(nil), q.tracks...)
}

func (q *Queue) popFront() (Track, bool) {
	if q == nil {
		return Track{}, false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.tracks) == 0 {
		return Track{}, false
	}
	track := q.tracks[0]
	q.tracks = q.tracks[1:]
	return track, true
}

func NewSessionManager(playback PlaybackFunc) *SessionManager {
	if playback == nil {
		playback = func(context.Context, Track) error { return nil }
	}
	return &SessionManager{
		sessions: make(map[string]*guildSession),
		playback: playback,
	}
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
		session = &guildSession{queue: NewQueue()}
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
	session.playing = true
	m.mu.Unlock()

	go m.playLoop(ctx, normalizedGuildID, session)
	return nil
}

func (m *SessionManager) playLoop(ctx context.Context, guildID string, session *guildSession) {
	for {
		track, ok := session.queue.popFront()
		if !ok {
			m.mu.Lock()
			current := m.sessions[guildID]
			if current == session {
				session.playing = false
			}
			m.mu.Unlock()
			return
		}
		if err := m.playback(ctx, track); err != nil {
			m.mu.Lock()
			current := m.sessions[guildID]
			if current == session {
				session.playing = false
			}
			m.mu.Unlock()
			return
		}
	}
}

func validateTrack(track Track) error {
	if strings.TrimSpace(track.URL) == "" {
		return fmt.Errorf("%w: url is empty", ErrInvalidTrack)
	}
	return nil
}
