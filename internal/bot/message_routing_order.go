package bot

import (
	stdErrors "errors"
	"slices"
	"sync"

	"poolbot/internal/logger"
)

const messageRoutingMaxGuilds = 32

var errMessageRoutingFull = stdErrors.New("message routing capacity is full")
var errMessageRoutingClosed = stdErrors.New("message routing is shutting down")

type messageRoutingState struct {
	mu     sync.Mutex
	owners map[string]*guildMessageRouting
}

type guildMessageRouting struct {
	entries  []*messageRoutingReservation
	wake     chan struct{}
	draining bool
}

type messageRoutingReservation struct {
	bot      *Bot
	guildID  string
	owner    *guildMessageRouting
	run      func()
	ready    bool
	running  bool
	finished bool
}

func (b *Bot) admitMessageRouting(guildID string, run func()) (*messageRoutingReservation, error) {
	state := &b.messageRouting
	state.mu.Lock()
	if b.backgroundContext().Err() != nil {
		state.mu.Unlock()
		return nil, errMessageRoutingClosed
	}
	owner := state.owners[guildID]
	if owner == nil {
		if len(state.owners) >= messageRoutingMaxGuilds {
			state.mu.Unlock()
			return nil, errMessageRoutingFull
		}
		owner = &guildMessageRouting{wake: make(chan struct{}, 1)}
		if state.owners == nil {
			state.owners = make(map[string]*guildMessageRouting)
		}
		state.owners[guildID] = owner
	}
	if len(owner.entries) >= b.ttsQueueCapacityPerGuild() {
		state.mu.Unlock()
		return nil, errMessageRoutingFull
	}

	inline := len(owner.entries) == 0 && run != nil
	if !inline && !owner.draining {
		if !b.goBackground("message_routing", func() { b.drainMessageRouting(guildID, owner) }) {
			if len(owner.entries) == 0 {
				delete(state.owners, guildID)
			}
			state.mu.Unlock()
			return nil, errMessageRoutingClosed
		}
		owner.draining = true
	}
	entry := &messageRoutingReservation{
		bot: b, guildID: guildID, owner: owner,
		run: run, ready: run != nil, running: inline,
	}
	owner.entries = append(owner.entries, entry)
	if !inline {
		owner.signal()
	}
	state.mu.Unlock()

	if inline {
		runRecovered("message_routing_callback", run)
		state.mu.Lock()
		b.finishMessageRoutingLocked(guildID, owner, entry)
		state.mu.Unlock()
	}
	return entry, nil
}

func (r *messageRoutingReservation) resolve(run func()) {
	if r == nil {
		return
	}
	state := &r.bot.messageRouting
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.owners[r.guildID] != r.owner || r.ready || r.finished {
		return
	}
	r.ready = true
	r.run = run
	if run == nil {
		r.finished = true
		r.owner.entries = slices.DeleteFunc(r.owner.entries, func(entry *messageRoutingReservation) bool { return entry == r })
	}
	r.owner.signal()
}

func (owner *guildMessageRouting) signal() {
	select {
	case owner.wake <- struct{}{}:
	default:
	}
}

func (b *Bot) drainMessageRouting(guildID string, owner *guildMessageRouting) {
	state := &b.messageRouting
	ctx := b.backgroundContext()
	for {
		state.mu.Lock()
		if state.owners[guildID] != owner {
			state.mu.Unlock()
			return
		}
		if ctx.Err() != nil {
			kept := 0
			if len(owner.entries) > 0 && owner.entries[0].running {
				kept = 1
			}
			dropped := len(owner.entries) - kept
			for _, entry := range owner.entries[kept:] {
				entry.finished = true
				entry.run = nil
			}
			clear(owner.entries[kept:])
			owner.entries = owner.entries[:kept]
			owner.draining = false
			if kept == 0 {
				delete(state.owners, guildID)
			}
			state.mu.Unlock()
			if dropped > 0 {
				logger.Warn("event=%q guild_id=%q outcome=%q reason=%q dropped=%d", "message_routing", guildID, "canceled", "process_shutdown", dropped)
			}
			return
		}
		if len(owner.entries) == 0 {
			owner.draining = false
			delete(state.owners, guildID)
			state.mu.Unlock()
			return
		}
		entry := owner.entries[0]
		if entry.running || !entry.ready {
			state.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-owner.wake:
			}
			continue
		}
		entry.running = true
		run := entry.run
		state.mu.Unlock()

		runRecovered("message_routing_callback", run)
		state.mu.Lock()
		b.finishMessageRoutingLocked(guildID, owner, entry)
		state.mu.Unlock()
	}
}

func (b *Bot) finishMessageRoutingLocked(guildID string, owner *guildMessageRouting, entry *messageRoutingReservation) {
	state := &b.messageRouting
	if state.owners[guildID] != owner || len(owner.entries) == 0 || owner.entries[0] != entry || entry.finished {
		return
	}
	entry.finished = true
	entry.running = false
	entry.run = nil
	owner.entries[0] = nil
	owner.entries = owner.entries[1:]
	if len(owner.entries) == 0 && !owner.draining {
		delete(state.owners, guildID)
	} else {
		owner.signal()
	}
}
