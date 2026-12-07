package bot

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
)

const (
	maxMusicGuildWorkDepth    = 10
	maxMusicGuildWorkAccepted = 32
	maxMusicGuildWorkActive   = 4
	maxMusicGuildWorkOwners   = 32

	musicShutdownMessage = "봇이 종료 중이라 요청을 처리하지 못했습니다. 잠시 후 다시 시도해 주세요."

	musicRequestFailedMessage  = "요청을 처리하는 중 오류가 발생했습니다. 잠시 후 다시 시도해 주세요."
	musicRequestStoppedMessage = "재생 정지로 요청이 취소되었습니다. 다시 시도해 주세요."
)

var (
	errMusicRequestShutdown = errors.New("music request refused during shutdown")
	errMusicRequestFailed   = errors.New("music request failed unexpectedly")
	errMusicRequestStopped  = errors.New("music request cancelled by stop")
)

type musicGuildWork struct {
	run       func(ctx context.Context)
	abandoned func(reason error)
}

func musicGuildWorkAbandonedMessage(reason error) string {
	switch {
	case errors.Is(reason, errMusicRequestShutdown):
		return musicShutdownMessage
	case errors.Is(reason, errMusicRequestStopped):
		return musicRequestStoppedMessage
	default:
		return musicRequestFailedMessage
	}
}

type musicGuildWorkSlot struct {
	bot      *Bot
	guildID  string
	work     *musicGuildWork
	ctx      context.Context
	cancel   context.CancelCauseFunc
	ready    chan struct{}
	released bool
	running  bool
}

func (s *musicGuildWorkSlot) abandonReason() error {
	cause := context.Cause(s.ctx)
	switch {
	case cause == nil && s.bot.musicCommandContext().Err() == nil:
		return nil
	case errors.Is(cause, errMusicRequestStopped):
		return errMusicRequestStopped
	default:
		return errMusicRequestShutdown
	}
}

func musicRequestStopped(ctx context.Context) bool {
	return errors.Is(context.Cause(ctx), errMusicRequestStopped)
}

type musicGuildWorkLane struct {
	slots    []*musicGuildWorkSlot
	notices  []*musicGuildWorkSlot
	draining bool
}

type musicGuildWorkLanes struct {
	mu       sync.Mutex
	lanes    map[string]*musicGuildWorkLane
	accepted int
	active   chan struct{}
}

func (b *Bot) reserveMusicGuildWork(guildID string) (*musicGuildWorkSlot, bool) {
	guildID = strings.TrimSpace(guildID)
	lanes := &b.musicGuildWork
	lanes.mu.Lock()
	defer lanes.mu.Unlock()

	if lanes.accepted >= maxMusicGuildWorkAccepted {
		return nil, false
	}
	if lanes.lanes == nil {
		lanes.lanes = make(map[string]*musicGuildWorkLane)
		lanes.active = make(chan struct{}, maxMusicGuildWorkActive)
	}
	lane := lanes.lanes[guildID]
	if lane == nil {
		if len(lanes.lanes) >= maxMusicGuildWorkOwners {
			return nil, false
		}
		lane = &musicGuildWorkLane{}
		lanes.lanes[guildID] = lane
	}
	if len(lane.slots)+len(lane.notices) >= maxMusicGuildWorkDepth {
		return nil, false
	}
	ctx, cancel := context.WithCancelCause(b.musicCommandContext())
	slot := &musicGuildWorkSlot{bot: b, guildID: guildID, ctx: ctx, cancel: cancel, ready: make(chan struct{})}
	lane.slots = append(lane.slots, slot)
	lanes.accepted++
	context.AfterFunc(ctx, slot.cancelUnlessStarted)
	return slot, true
}

func (b *Bot) cancelMusicGuildWorkForStop(guildID string) bool {
	lanes := &b.musicGuildWork
	lanes.mu.Lock()
	defer lanes.mu.Unlock()

	lane := lanes.lanes[strings.TrimSpace(guildID)]
	if lane == nil {
		return false
	}
	found := len(lane.slots) > 0
	for _, slot := range slices.Clone(lane.slots) {
		slot.cancel(errMusicRequestStopped)
		lanes.cancelLocked(slot)
	}
	return found
}

func (s *musicGuildWorkSlot) start(work musicGuildWork) {
	lanes := &s.bot.musicGuildWork
	lanes.mu.Lock()
	s.work = &work
	close(s.ready)
	released := s.released
	if !released && s.abandonReason() != nil {
		lanes.cancelLocked(s)
	}
	lanes.mu.Unlock()
	if released {
		s.abandon(s.abandonReason())
		return
	}
	s.bot.drainMusicGuildWorkIfReady(s.guildID)
}

func (s *musicGuildWorkSlot) cancelUnlessStarted() {
	lanes := &s.bot.musicGuildWork
	lanes.mu.Lock()
	started := s.work != nil
	if !started || s.abandonReason() != nil {
		lanes.cancelLocked(s)
	}
	lanes.mu.Unlock()
	if !started {
		s.cancel(nil)
	}
}

func (l *musicGuildWorkLanes) cancelLocked(slot *musicGuildWorkSlot) {
	if slot.released || slot.running {
		return
	}
	if slot.work != nil {
		lane := l.lanes[slot.guildID]
		lane.notices = append(lane.notices, slot)
	}
	l.removeLocked(slot)
}

func (l *musicGuildWorkLanes) removeLocked(slot *musicGuildWorkSlot) {
	if slot.released {
		return
	}
	slot.released = true
	l.accepted--
	lane := l.lanes[slot.guildID]
	if lane == nil {
		return
	}
	lane.slots = slices.DeleteFunc(lane.slots, func(queued *musicGuildWorkSlot) bool { return queued == slot })
	if len(lane.slots) == 0 && len(lane.notices) == 0 && !lane.draining {
		delete(l.lanes, slot.guildID)
	}
}

func (l *musicGuildWorkLanes) beginDrain(guildID string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	lane := l.lanes[guildID]
	if lane == nil || lane.draining || len(lane.slots)+len(lane.notices) == 0 {
		return false
	}
	lane.draining = true
	return true
}

func (l *musicGuildWorkLanes) next(guildID string, finished *musicGuildWorkSlot) *musicGuildWorkSlot {
	l.mu.Lock()
	defer l.mu.Unlock()
	if finished != nil {
		finished.running = false
		l.removeLocked(finished)
		if lane := l.lanes[guildID]; lane != nil {
			lane.notices = slices.DeleteFunc(lane.notices, func(slot *musicGuildWorkSlot) bool { return slot == finished })
		}
	}
	for {
		lane := l.lanes[guildID]
		if lane == nil {
			return nil
		}
		if len(lane.notices) > 0 {
			return lane.notices[0]
		}
		if len(lane.slots) == 0 {
			lane.draining = false
			delete(l.lanes, guildID)
			return nil
		}
		slot := lane.slots[0]
		if slot.abandonReason() != nil {
			l.cancelLocked(slot)
			continue
		}
		if slot.work != nil {
			return slot
		}
		l.mu.Unlock()
		select {
		case <-slot.ready:
		case <-slot.ctx.Done():
		case <-slot.bot.musicCommandContext().Done():
		}
		l.mu.Lock()
	}
}

func (l *musicGuildWorkLanes) abandon(guildID string) []*musicGuildWorkSlot {
	l.mu.Lock()
	defer l.mu.Unlock()
	lane := l.lanes[guildID]
	if lane == nil {
		return nil
	}
	abandoned := lane.notices
	lane.notices = nil
	for _, slot := range slices.Clone(lane.slots) {
		if slot.work != nil {
			l.removeLocked(slot)
			abandoned = append(abandoned, slot)
		}
	}
	lane.draining = false
	if len(lane.slots) == 0 {
		delete(l.lanes, guildID)
	}
	return abandoned
}

func (b *Bot) drainMusicGuildWorkIfReady(guildID string) {
	if !b.musicGuildWork.beginDrain(guildID) {
		return
	}
	if b.goBackground("music_guild_work", func() { b.drainMusicGuildWork(guildID) }) {
		return
	}
	for _, slot := range b.musicGuildWork.abandon(guildID) {
		slot.abandon(errMusicRequestShutdown)
		slot.cancel(nil)
	}
}

func (b *Bot) drainMusicGuildWork(guildID string) {
	var finished *musicGuildWorkSlot
	for {
		slot := b.musicGuildWork.next(guildID, finished)
		if slot == nil {
			return
		}
		b.musicGuildWork.mu.Lock()
		notice := slot.released
		b.musicGuildWork.mu.Unlock()
		if notice {
			slot.abandon(slot.abandonReason())
		} else if b.musicGuildWork.acquire(slot) {
			if reason := slot.abandonReason(); reason != nil {
				slot.abandon(reason)
			} else if runRecovered("music_guild_work", func() { slot.work.run(slot.ctx) }) {
				slot.abandon(errMusicRequestFailed)
			}
			<-b.musicGuildWork.active
		} else {
			b.musicGuildWork.mu.Lock()
			b.musicGuildWork.cancelLocked(slot)
			b.musicGuildWork.mu.Unlock()
			finished = nil
			continue
		}
		slot.cancel(nil)
		finished = slot
	}
}

func (l *musicGuildWorkLanes) acquire(slot *musicGuildWorkSlot) bool {
	select {
	case l.active <- struct{}{}:
		l.mu.Lock()
		admitted := !slot.released && slot.abandonReason() == nil
		if admitted {
			slot.running = true
		}
		l.mu.Unlock()
		if admitted {
			return true
		}
		<-l.active
	case <-slot.ctx.Done():
	case <-slot.bot.musicCommandContext().Done():
	}
	return false
}

func (s *musicGuildWorkSlot) abandon(reason error) {
	if s.work.abandoned == nil {
		return
	}
	runRecovered("music_guild_work_abandoned", func() { s.work.abandoned(reason) })
}

func (b *Bot) stopMusicAfterStoppedRequestWasQueued(guildID string) {
	b.discardMusicPlaybackFailureNotifiersForGuild(guildID)
	if manager := b.getMusicSessionManager(); manager != nil {
		manager.RequestStop(guildID)
	}
}
