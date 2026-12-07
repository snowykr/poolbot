package bot

import (
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"poolbot/internal/logger"
)

const backgroundWorkStopTimeout = 3 * time.Second

type backgroundWork struct {
	mu       sync.Mutex
	stopping bool
	running  int
	idle     chan struct{}
}

func (w *backgroundWork) begin() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.stopping {
		return false
	}
	if w.running == 0 {
		w.idle = make(chan struct{})
	}
	w.running++
	return true
}

func (w *backgroundWork) end() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.running--
	if w.running == 0 {
		close(w.idle)
		w.idle = nil
	}
}

func (w *backgroundWork) refuseNew() {
	w.mu.Lock()
	w.stopping = true
	w.mu.Unlock()
}

func (w *backgroundWork) wait(timeout time.Duration) bool {
	w.mu.Lock()
	idle := w.idle
	w.mu.Unlock()
	if idle == nil {
		return true
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-idle:
		return true
	case <-timer.C:
		return false
	}
}

func (b *Bot) goBackground(name string, work func()) bool {
	if b.backgroundContext().Err() != nil || !b.backgroundWork.begin() {
		logger.Warn("event=%q name=%q outcome=%q", "background_work", name, "refused_during_shutdown")
		return false
	}

	go func() {
		defer b.backgroundWork.end()
		runRecovered(name, work)
	}()
	return true
}

func runRecovered(name string, work func()) (panicked bool) {
	defer func() {
		if recovered := recover(); recovered != nil {
			panicked = true
			logger.Error("event=%q name=%q outcome=%q panic=%q stack=%q", "background_work", name, "panic", fmt.Sprint(recovered), string(debug.Stack()))
		}
	}()
	work()
	return false
}

func (b *Bot) stopBackgroundWork(timeout time.Duration) bool {
	b.backgroundWork.refuseNew()
	return b.backgroundWork.wait(timeout)
}
