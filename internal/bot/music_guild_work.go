package bot

import (
	"errors"
	"slices"
	"strings"
	"sync"
)

const (
	maxMusicGuildWorkDepth = 10
	musicShutdownMessage   = "봇이 종료 중이라 요청을 처리하지 못했습니다. 잠시 후 다시 시도해 주세요."

	musicRequestFailedMessage = "요청을 처리하는 중 오류가 발생했습니다. 잠시 후 다시 시도해 주세요."
)

var (
	errMusicRequestShutdown = errors.New("music request refused during shutdown")
	errMusicRequestFailed   = errors.New("music request failed unexpectedly")
)

type musicGuildWork struct {
	run       func()
	abandoned func(reason error)
}

func musicGuildWorkAbandonedMessage(reason error) string {
	if errors.Is(reason, errMusicRequestShutdown) {
		return musicShutdownMessage
	}
	return musicRequestFailedMessage
}

type musicGuildWorkSlot struct {
	bot     *Bot
	guildID string
	work    *musicGuildWork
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
	slot := &musicGuildWorkSlot{bot: b, guildID: guildID}
	lane.slots = append(lane.slots, slot)
	return slot, true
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

func (l *musicGuildWorkLanes) abandon(guildID string) []*musicGuildWork {
	l.mu.Lock()
	defer l.mu.Unlock()
	lane := l.lanes[guildID]
	if lane == nil {
		return nil
	}
	var abandoned []*musicGuildWork
	var undecided []*musicGuildWorkSlot
	for _, slot := range lane.slots {
		if slot.work == nil {
			undecided = append(undecided, slot)
			continue
		}
		abandoned = append(abandoned, slot.work)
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
	for _, work := range b.musicGuildWork.abandon(guildID) {
		abandonMusicGuildWork(work, errMusicRequestShutdown)
	}
}

func (b *Bot) drainMusicGuildWork(guildID string) {
	var finished *musicGuildWorkSlot
	for {
		slot := b.musicGuildWork.next(guildID, finished)
		if slot == nil {
			return
		}
		if b.backgroundContext().Err() != nil {
			abandonMusicGuildWork(slot.work, errMusicRequestShutdown)
		} else if runRecovered("music_guild_work", slot.work.run) {
			abandonMusicGuildWork(slot.work, errMusicRequestFailed)
		}
		finished = slot
	}
}

func abandonMusicGuildWork(work *musicGuildWork, reason error) {
	if work.abandoned == nil {
		return
	}
	runRecovered("music_guild_work_abandoned", func() { work.abandoned(reason) })
}
