package music

import "sync"

type Queue struct {
	mu       sync.RWMutex
	capacity int
	tracks   []Track
}

func NewQueue() *Queue {
	return NewQueueWithCapacity(defaultMaxQueueSize)
}

func NewQueueWithCapacity(capacity int) *Queue {
	return &Queue{capacity: capacity}
}

func (q *Queue) Enqueue(track Track) error {
	if err := validateTrack(track); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.capacity != unlimitedMusicQueueSize && len(q.tracks) >= q.capacity {
		return ErrQueueFull
	}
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

func (q *Queue) Clear() {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.tracks = nil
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
