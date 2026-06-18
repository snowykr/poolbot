package bot

import (
	"fmt"
	"strings"
	"sync"

	"poolbot/internal/logger"
	"poolbot/internal/music"
)

type musicPlaybackFailureNotifierKey struct {
	guildID     string
	userID      string
	trackURL    string
	queueItemID string
}

type musicPlaybackFailureNotifier struct {
	handle         commandInteractionHandle
	panelMessageID string
	onFailureSent  func()
	sendFailure    func(commandMessageSpec) error
}

type musicPanelPlaybackResultGate struct {
	mux         sync.Mutex
	failureSent bool
}

func newMusicPlaybackFailureNotifierKey(guildID, userID, trackURL, queueItemID string) (musicPlaybackFailureNotifierKey, bool) {
	key := musicPlaybackFailureNotifierKey{
		guildID:     strings.TrimSpace(guildID),
		userID:      strings.TrimSpace(userID),
		trackURL:    strings.TrimSpace(trackURL),
		queueItemID: strings.TrimSpace(queueItemID),
	}
	if key.guildID == "" || key.userID == "" || key.trackURL == "" || key.queueItemID == "" {
		return musicPlaybackFailureNotifierKey{}, false
	}
	return key, true
}

func (b *Bot) registerMusicPlaybackFailureNotifier(track music.Track, handle commandInteractionHandle, panelMessageID string) {
	b.registerMusicPlaybackFailureNotifierWithCallback(track, handle, panelMessageID, nil)
}

func (b *Bot) registerMusicPlaybackFailureNotifierWithCallback(track music.Track, handle commandInteractionHandle, panelMessageID string, onFailureSent func()) {
	b.registerMusicPlaybackFailureNotifierWithFailureSender(track, handle, panelMessageID, onFailureSent, nil)
}

func (b *Bot) registerMusicPlaybackFailureNotifierWithFailureSender(track music.Track, handle commandInteractionHandle, panelMessageID string, onFailureSent func(), sendFailure func(commandMessageSpec) error) {
	if b == nil {
		return
	}
	key, ok := newMusicPlaybackFailureNotifierKey(track.GuildID, track.RequestedByID, track.URL, track.QueueItemID)
	if !ok || strings.TrimSpace(panelMessageID) == "" {
		return
	}
	b.musicPlaybackFailureNotifiersMux.Lock()
	defer b.musicPlaybackFailureNotifiersMux.Unlock()
	if b.musicPlaybackFailureNotifiers == nil {
		b.musicPlaybackFailureNotifiers = make(map[musicPlaybackFailureNotifierKey][]musicPlaybackFailureNotifier)
	}
	b.musicPlaybackFailureNotifiers[key] = append(b.musicPlaybackFailureNotifiers[key], musicPlaybackFailureNotifier{
		handle:         handle,
		panelMessageID: strings.TrimSpace(panelMessageID),
		onFailureSent:  onFailureSent,
		sendFailure:    sendFailure,
	})
}

func (b *Bot) notifyMusicPlaybackFailure(event music.SessionLogEvent) {
	notifier, ok := b.consumeMusicPlaybackFailureNotifierForEvent(event)
	if !ok {
		return
	}
	spec := renderMusicPlaybackFailureEphemeral(event)
	if err := b.sendMusicPlaybackFailureEphemeral(notifier, spec); err != nil {
		message := "event=%q action=%q guild_id=%q user_id=%q panel_message_id=%q queue_item_id=%q"
		args := []interface{}{"music_panel", "playback_failure_ephemeral", strings.TrimSpace(event.GuildID), strings.TrimSpace(event.RequestedByID), notifier.panelMessageID, strings.TrimSpace(event.QueueItemID)}
		message, args = appendMusicOperatorErrorFields(message, args, err, "discord_panel", "playback_failure_ephemeral", event.TrackURL, event.TrackTitle)
		logger.Error(message, args...)
		return
	}
	if notifier.onFailureSent != nil {
		notifier.onFailureSent()
	}
}

func (b *Bot) sendMusicPlaybackFailureEphemeral(notifier musicPlaybackFailureNotifier, spec commandMessageSpec) error {
	if notifier.sendFailure != nil {
		return notifier.sendFailure(spec)
	}
	_, err := b.sendOrUpdateMusicPanelUserEphemeral(notifier.handle, notifier.panelMessageID, spec)
	return err
}

func renderMusicPlaybackFailureEphemeral(event music.SessionLogEvent) commandMessageSpec {
	reason := musicPlaybackFailureReasonMessage(event.Error, event.TrackURL)
	return discordMessageSpec{Embeds: []discordEmbedSpec{{
		Title:       "❌ 오류",
		Description: fmt.Sprintf("재생 실패: 선택한 곡\n실패 이유: %s", reason),
		Color:       musicCommandErrorColor,
	}}, Ephemeral: true}.toCommandMessageSpec()
}

func (b *Bot) discardLastMusicPlaybackFailureNotifierForTrack(track music.Track) {
	if b == nil {
		return
	}
	key, ok := newMusicPlaybackFailureNotifierKey(track.GuildID, track.RequestedByID, track.URL, track.QueueItemID)
	if !ok {
		return
	}
	b.discardLastMusicPlaybackFailureNotifier(key)
}

func (b *Bot) discardMusicPlaybackFailureNotifierForQueueItem(guildID, queueItemID string) {
	if b == nil {
		return
	}
	guildID = strings.TrimSpace(guildID)
	queueItemID = strings.TrimSpace(queueItemID)
	if guildID == "" || queueItemID == "" {
		return
	}
	b.musicPlaybackFailureNotifiersMux.Lock()
	defer b.musicPlaybackFailureNotifiersMux.Unlock()
	for key := range b.musicPlaybackFailureNotifiers {
		if key.guildID == guildID && key.queueItemID == queueItemID {
			delete(b.musicPlaybackFailureNotifiers, key)
		}
	}
}

func (b *Bot) discardMusicPlaybackFailureNotifiersForGuild(guildID string) {
	if b == nil {
		return
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}
	b.musicPlaybackFailureNotifiersMux.Lock()
	defer b.musicPlaybackFailureNotifiersMux.Unlock()
	for key := range b.musicPlaybackFailureNotifiers {
		if key.guildID == guildID {
			delete(b.musicPlaybackFailureNotifiers, key)
		}
	}
}

func (b *Bot) discardAllMusicPlaybackFailureNotifiers() {
	if b == nil {
		return
	}
	b.musicPlaybackFailureNotifiersMux.Lock()
	defer b.musicPlaybackFailureNotifiersMux.Unlock()
	clear(b.musicPlaybackFailureNotifiers)
}

func (b *Bot) discardMusicPlaybackFailureNotifierForEvent(event music.SessionLogEvent) {
	if b == nil {
		return
	}
	key, ok := newMusicPlaybackFailureNotifierKey(event.GuildID, event.RequestedByID, event.TrackURL, event.QueueItemID)
	if !ok {
		return
	}
	b.discardMusicPlaybackFailureNotifier(key)
}

func (b *Bot) consumeMusicPlaybackFailureNotifierForEvent(event music.SessionLogEvent) (musicPlaybackFailureNotifier, bool) {
	if b == nil {
		return musicPlaybackFailureNotifier{}, false
	}
	key, ok := newMusicPlaybackFailureNotifierKey(event.GuildID, event.RequestedByID, event.TrackURL, event.QueueItemID)
	if !ok {
		return musicPlaybackFailureNotifier{}, false
	}
	b.musicPlaybackFailureNotifiersMux.Lock()
	defer b.musicPlaybackFailureNotifiersMux.Unlock()
	notifiers := b.musicPlaybackFailureNotifiers[key]
	if len(notifiers) == 0 {
		return musicPlaybackFailureNotifier{}, false
	}
	notifier := notifiers[0]
	if len(notifiers) == 1 {
		delete(b.musicPlaybackFailureNotifiers, key)
	} else {
		b.musicPlaybackFailureNotifiers[key] = append([]musicPlaybackFailureNotifier(nil), notifiers[1:]...)
	}
	return notifier, true
}

func (b *Bot) discardMusicPlaybackFailureNotifier(key musicPlaybackFailureNotifierKey) {
	b.musicPlaybackFailureNotifiersMux.Lock()
	defer b.musicPlaybackFailureNotifiersMux.Unlock()
	notifiers := b.musicPlaybackFailureNotifiers[key]
	if len(notifiers) == 0 {
		return
	}
	if len(notifiers) == 1 {
		delete(b.musicPlaybackFailureNotifiers, key)
		return
	}
	b.musicPlaybackFailureNotifiers[key] = append([]musicPlaybackFailureNotifier(nil), notifiers[1:]...)
}

func (b *Bot) discardLastMusicPlaybackFailureNotifier(key musicPlaybackFailureNotifierKey) {
	b.musicPlaybackFailureNotifiersMux.Lock()
	defer b.musicPlaybackFailureNotifiersMux.Unlock()
	notifiers := b.musicPlaybackFailureNotifiers[key]
	if len(notifiers) == 0 {
		return
	}
	if len(notifiers) == 1 {
		delete(b.musicPlaybackFailureNotifiers, key)
		return
	}
	b.musicPlaybackFailureNotifiers[key] = append([]musicPlaybackFailureNotifier(nil), notifiers[:len(notifiers)-1]...)
}

func (g *musicPanelPlaybackResultGate) sendFailure(send func() error) error {
	if g == nil {
		return send()
	}
	g.mux.Lock()
	defer g.mux.Unlock()
	if err := send(); err != nil {
		return err
	}
	g.failureSent = true
	return nil
}

func (g *musicPanelPlaybackResultGate) trySendSuccess(send func() error) (bool, error) {
	if g == nil {
		return true, send()
	}
	g.mux.Lock()
	defer g.mux.Unlock()
	if g.failureSent {
		return false, nil
	}
	return true, send()
}
