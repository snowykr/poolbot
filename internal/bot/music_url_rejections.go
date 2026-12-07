package bot

import (
	"sync"

	"poolbot/internal/logger"
)

const (
	maxMusicURLRejectionNoticesPerGuild = 4
	maxMusicURLRejectionsPerGuild       = 32
)

type musicURLRejection struct {
	guildID   string
	channelID string
	messageID string
	userID    string
	outcome   string
	reason    error
	notify    bool
}

type musicURLRejectionQueues struct {
	mu      sync.Mutex
	pending map[string][]musicURLRejection
}

func (q *musicURLRejectionQueues) admit(rejection musicURLRejection) (admitted, startDrain bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.pending == nil {
		q.pending = make(map[string][]musicURLRejection)
	}
	queued, draining := q.pending[rejection.guildID]
	if len(queued) >= maxMusicURLRejectionsPerGuild {
		return false, false
	}
	rejection.notify = len(queued) < maxMusicURLRejectionNoticesPerGuild
	q.pending[rejection.guildID] = append(queued, rejection)
	return true, !draining
}

func (q *musicURLRejectionQueues) next(guildID string) (musicURLRejection, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	queued := q.pending[guildID]
	if len(queued) == 0 {
		delete(q.pending, guildID)
		return musicURLRejection{}, false
	}
	q.pending[guildID] = queued[1:]
	return queued[0], true
}

func (b *Bot) rejectMusicURLMessageInBackground(guildID, channelID, messageID, userID, outcome string, reason error) {
	admitted, startDrain := b.musicURLRejections.admit(musicURLRejection{guildID: guildID, channelID: channelID, messageID: messageID, userID: userID, outcome: outcome, reason: reason})
	if !admitted {
		logger.Warn("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q", "music_url_ingress", "reject", "dropped_overloaded", guildID, channelID, messageID, userID)
		return
	}
	if !startDrain || b.goBackground("music_url_ingress_reject", func() { b.drainMusicURLRejections(guildID) }) {
		return
	}
	for {
		rejection, ok := b.musicURLRejections.next(guildID)
		if !ok {
			return
		}
		b.rejectMusicURLMessage(rejection.guildID, rejection.channelID, rejection.messageID, rejection.userID, "shutdown", errMusicRequestShutdown)
	}
}

func (b *Bot) drainMusicURLRejections(guildID string) {
	for {
		rejection, ok := b.musicURLRejections.next(guildID)
		if !ok {
			return
		}
		runRecovered("music_url_ingress_reject", func() { b.runMusicURLRejection(rejection) })
	}
}

func (b *Bot) runMusicURLRejection(rejection musicURLRejection) {
	if rejection.notify {
		b.rejectMusicURLMessage(rejection.guildID, rejection.channelID, rejection.messageID, rejection.userID, rejection.outcome, rejection.reason)
		return
	}
	logger.Warn("event=%q action=%q outcome=%q guild_id=%q channel_id=%q message_id=%q user_id=%q", "music_url_ingress", "reject", "notice_dropped_overloaded", rejection.guildID, rejection.channelID, rejection.messageID, rejection.userID)
	b.deleteConsumedMusicURLMessage(rejection.guildID, rejection.channelID, rejection.messageID, rejection.userID)
}
