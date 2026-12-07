package bot

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
)

const (
	maxMusicGuildWorkDepth = 10
	musicShutdownMessage   = "봇이 종료 중이라 요청을 처리하지 못했습니다. 잠시 후 다시 시도해 주세요."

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
	bot     *Bot
	guildID string
	work    *musicGuildWork
	ctx     context.Context
	cancel  context.CancelCauseFunc
}

func (s *musicGuildWorkSlot) abandonReason() error {
	cause := context.Cause(s.ctx)
	switch {
	case cause == nil:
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
	draining bool
}

type musicGuildWorkLanes struct {
	mu    sync.Mutex
	lanes map[string]*musicGuildWorkLane
}

func (b *Bot) reserveMusicGuildWork(guildID string) (*musicGuildWorkSlot, bool) {
	guildID = strings.TrimSpace(guildID)
	lanes := &b.musicGuildWork
	lanes.mu.Lock()
	defer lanes.mu.Unlock()

	if lanes.lanes == nil {
		lanes.lanes = make(map[string]*musicGuildWorkLane)
	}
	lane := lanes.lanes[guildID]
	if lane == nil {
		lane = &musicGuildWorkLane{}
		lanes.lanes[guildID] = lane
	}
	if len(lane.slots) >= maxMusicGuildWorkDepth {
		return nil, false
	}
	ctx, cancel := context.WithCancelCause(b.musicCommandContext())
	slot := &musicGuildWorkSlot{bot: b, guildID: guildID, ctx: ctx, cancel: cancel}
	lane.slots = append(lane.slots, slot)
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
	for _, slot := range lane.slots {
		slot.cancel(errMusicRequestStopped)
	}
	return len(lane.slots) > 0
}

func (s *musicGuildWorkSlot) start(work musicGuildWork) {
	lanes := &s.bot.musicGuildWork
	lanes.mu.Lock()
	s.work = &work
	lanes.mu.Unlock()
	s.bot.drainMusicGuildWorkIfReady(s.guildID)
}

func (s *musicGuildWorkSlot) cancelUnlessStarted() {
	lanes := &s.bot.musicGuildWork
	lanes.mu.Lock()
	started := s.work != nil
	if !started {
		lanes.removeLocked(s)
	}
	lanes.mu.Unlock()
	if !started {
		s.cancel(nil)
		s.bot.drainMusicGuildWorkIfReady(s.guildID)
	}
}

func (l *musicGuildWorkLanes) removeLocked(slot *musicGuildWorkSlot) {
	lane := l.lanes[slot.guildID]
	if lane == nil {
		return
	}
	lane.slots = slices.DeleteFunc(lane.slots, func(queued *musicGuildWorkSlot) bool { return queued == slot })
	if len(lane.slots) == 0 && !lane.draining {
		delete(l.lanes, slot.guildID)
	}
}

func (l *musicGuildWorkLanes) beginDrain(guildID string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	lane := l.lanes[guildID]
	if lane == nil || lane.draining || len(lane.slots) == 0 || lane.slots[0].work == nil {
		return false
	}
	lane.draining = true
	return true
}

func (l *musicGuildWorkLanes) next(guildID string, finished *musicGuildWorkSlot) *musicGuildWorkSlot {
	l.mu.Lock()
	defer l.mu.Unlock()
	lane := l.lanes[guildID]
	if lane == nil {
		return nil
	}
	if finished != nil {
		lane.slots = slices.DeleteFunc(lane.slots, func(queued *musicGuildWorkSlot) bool { return queued == finished })
	}
	if len(lane.slots) > 0 && lane.slots[0].work != nil {
		return lane.slots[0]
	}
	lane.draining = false
	if len(lane.slots) == 0 {
		delete(l.lanes, guildID)
	}
	return nil
}

func (l *musicGuildWorkLanes) abandon(guildID string) []*musicGuildWorkSlot {
	l.mu.Lock()
	defer l.mu.Unlock()
	lane := l.lanes[guildID]
	if lane == nil {
		return nil
	}
	var abandoned []*musicGuildWorkSlot
	var undecided []*musicGuildWorkSlot
	for _, slot := range lane.slots {
		if slot.work == nil {
			undecided = append(undecided, slot)
			continue
		}
		abandoned = append(abandoned, slot)
	}
	lane.slots = undecided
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
		if reason := slot.abandonReason(); reason != nil {
			slot.abandon(reason)
		} else if runRecovered("music_guild_work", func() { slot.work.run(slot.ctx) }) {
			slot.abandon(errMusicRequestFailed)
		}
		slot.cancel(nil)
		finished = slot
	}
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
