package music

import "sync"

// Queue stores pending music tracks with an optional capacity limit.
type Queue struct {
	mu       sync.RWMutex
	capacity int
	tracks   []Track
}

// NewQueue creates a queue with the default capacity.
func NewQueue() *Queue {
	return NewQueueWithCapacity(defaultMaxQueueSize)
}

// NewQueueWithCapacity creates a queue with the supplied capacity.
func NewQueueWithCapacity(capacity int) *Queue {
	return &Queue{capacity: capacity}
}

// Enqueue appends a track unless the queue is full or the track is invalid.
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

// Snapshot returns a copy of queued tracks in playback order.
func (q *Queue) Snapshot() []Track {
	if q == nil {
		return nil
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	return append([]Track(nil), q.tracks...)
}

// Clear removes all queued tracks.
func (q *Queue) Clear() {
	if q == nil {
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	q.tracks = nil
}
func (q *Queue) removeByID(queueItemID string) (Track, bool) {
	if q == nil {
		return Track{}, false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, track := range q.tracks {
		if track.QueueItemID == queueItemID {
			removed := track
			q.tracks = append(q.tracks[:i], q.tracks[i+1:]...)
			return removed, true
		}
	}
	return Track{}, false
}

func (q *Queue) moveByID(queueItemID string, delta int) bool {
	if q == nil || delta == 0 {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for i := range q.tracks {
		if q.tracks[i].QueueItemID != queueItemID {
			continue
		}
		target := i + delta
		if target < 0 || target >= len(q.tracks) {
			return false
		}
		q.tracks[i], q.tracks[target] = q.tracks[target], q.tracks[i]
		return true
	}
	return false
}

func (q *Queue) full() bool {
	if q == nil || q.capacity == unlimitedMusicQueueSize {
		return false
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	return len(q.tracks) >= q.capacity
}

func (q *Queue) empty() bool {
	if q == nil {
		return true
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	return len(q.tracks) == 0
}

func (q *Queue) len() int {
	if q == nil {
		return 0
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	return len(q.tracks)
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
