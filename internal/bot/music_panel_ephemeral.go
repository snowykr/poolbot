package bot

import (
	"fmt"
	"strings"
	"time"

	"poolbot/internal/logger"
)

var musicPanelEphemeralTTL = time.Minute

type musicPanelEphemeralKey struct {
	guildID        string
	panelMessageID string
	userID         string
}

type musicPanelEphemeralRecord struct {
	messageID  string
	generation int64
	cancel     func()
	deadline   time.Time
	deleteFn   func() error
}

func newMusicPanelEphemeralKey(guildID, panelMessageID, userID string) (musicPanelEphemeralKey, bool) {
	key := musicPanelEphemeralKey{
		guildID:        strings.TrimSpace(guildID),
		panelMessageID: strings.TrimSpace(panelMessageID),
		userID:         strings.TrimSpace(userID),
	}
	if key.guildID == "" || key.panelMessageID == "" || key.userID == "" {
		return musicPanelEphemeralKey{}, false
	}
	return key, true
}

func (b *Bot) sendOrUpdateMusicPanelUserEphemeral(handle commandInteractionHandle, panelMessageID string, spec commandMessageSpec) (*discordMessage, error) {
	userID := handle.guildMemberUserID()
	key, ok := newMusicPanelEphemeralKey(handle.guildID, panelMessageID, userID)
	if !ok {
		return b.createFollowupMessageHandle(handle, true, spec)
	}
	if b.tryUpdateMusicPanelUserEphemeral(handle, key, spec) {
		return nil, nil
	}
	message, err := b.createFollowupMessageHandle(handle, true, spec)
	if err != nil {
		return nil, err
	}
	b.registerMusicPanelUserEphemeral(key, handle, message)
	return message, nil
}

func (b *Bot) deleteCurrentMusicPanelUserEphemeral(_ commandInteractionHandle, key musicPanelEphemeralKey) (bool, error) {
	record := b.currentMusicPanelUserEphemeral(key)
	if record == nil {
		return false, nil
	}
	b.discardMusicPanelUserEphemeral(key, record.generation, record.messageID)
	if record.deleteFn == nil {
		return false, fmt.Errorf("music panel ephemeral delete function is unavailable")
	}
	if err := record.deleteFn(); err != nil {
		return true, err
	}
	return true, nil
}

func (b *Bot) tryUpdateMusicPanelUserEphemeral(handle commandInteractionHandle, key musicPanelEphemeralKey, spec commandMessageSpec) bool {
	if _, err := b.deleteCurrentMusicPanelUserEphemeral(handle, key); err != nil {
		message := "event=%q action=%q guild_id=%q user_id=%q panel_message_id=%q"
		args := []interface{}{"music_panel", "panel_ephemeral_delete_previous", key.guildID, key.userID, key.panelMessageID}
		message, args = appendMusicOperatorErrorFields(message, args, err, "discord_panel", "panel_ephemeral_delete_previous")
		logger.Error(message, args...)
	}
	return false
}

func (b *Bot) currentMusicPanelUserEphemeral(key musicPanelEphemeralKey) *musicPanelEphemeralRecord {
	if b == nil {
		return nil
	}
	b.musicPanelEphemeralsMux.Lock()
	defer b.musicPanelEphemeralsMux.Unlock()
	if b.musicPanelEphemerals == nil {
		return nil
	}
	record := b.musicPanelEphemerals[key]
	if record == nil {
		return nil
	}
	if !record.deadline.IsZero() && time.Now().After(record.deadline) {
		if record.cancel != nil {
			record.cancel()
		}
		b.discardMusicPanelUserEphemeralLocked(key, record.generation, record.messageID)
		return nil
	}
	return record
}

func (b *Bot) registerMusicPanelUserEphemeral(key musicPanelEphemeralKey, handle commandInteractionHandle, message *discordMessage) {
	if b == nil || !hasMessage(message) {
		return
	}
	messageID := strings.TrimSpace(messageID(message))
	if messageID == "" {
		return
	}
	var deleteFn func() error
	if message.InteractionOriginal {
		if handle.deleteOriginalResponseFn == nil {
			return
		}
		deleteFn = handle.deleteOriginalResponse
	} else {
		if handle.deleteFollowupFn == nil {
			return
		}
		deleteFn = func() error {
			return handle.deleteFollowup(messageID)
		}
	}

	b.musicPanelEphemeralsMux.Lock()
	if b.musicPanelEphemerals == nil {
		b.musicPanelEphemerals = make(map[musicPanelEphemeralKey]*musicPanelEphemeralRecord)
	}
	generation := int64(1)
	if existing := b.musicPanelEphemerals[key]; existing != nil {
		generation = existing.generation + 1
		if existing.cancel != nil {
			existing.cancel()
		}
	}
	record := &musicPanelEphemeralRecord{messageID: messageID, generation: generation, deadline: time.Now().Add(musicPanelEphemeralTTL), deleteFn: deleteFn}
	record.cancel = b.startMusicPanelEphemeralTimer(key, generation, messageID, deleteFn)
	b.musicPanelEphemerals[key] = record
	b.musicPanelEphemeralsMux.Unlock()
}

func (b *Bot) startMusicPanelEphemeralTimer(key musicPanelEphemeralKey, generation int64, messageID string, deleteFn func() error) func() {
	timer := time.AfterFunc(musicPanelEphemeralTTL, func() {
		b.expireMusicPanelUserEphemeral(key, generation, messageID, deleteFn)
	})
	return func() { timer.Stop() }
}

func (b *Bot) expireMusicPanelUserEphemeral(key musicPanelEphemeralKey, generation int64, messageID string, deleteFn func() error) {
	if b == nil {
		return
	}
	ctx := b.backgroundContext()
	if ctx != nil && ctx.Err() != nil {
		b.discardMusicPanelUserEphemeral(key, generation, messageID)
		return
	}
	if !b.discardMusicPanelUserEphemeral(key, generation, messageID) {
		return
	}
	if deleteFn != nil {
		if err := deleteFn(); err != nil {
			message := "event=%q action=%q guild_id=%q user_id=%q panel_message_id=%q message_id=%q"
			args := []interface{}{"music_panel", "panel_ephemeral_expire_delete", key.guildID, key.userID, key.panelMessageID, messageID}
			message, args = appendMusicOperatorErrorFields(message, args, err, "discord_panel", "panel_ephemeral_expire_delete")
			logger.Error(message, args...)
		}
	}
}

func (b *Bot) discardMusicPanelUserEphemeral(key musicPanelEphemeralKey, generation int64, messageID string) bool {
	if b == nil {
		return false
	}
	b.musicPanelEphemeralsMux.Lock()
	defer b.musicPanelEphemeralsMux.Unlock()
	return b.discardMusicPanelUserEphemeralLocked(key, generation, messageID)
}

func (b *Bot) discardMusicPanelUserEphemeralLocked(key musicPanelEphemeralKey, generation int64, messageID string) bool {
	if b.musicPanelEphemerals == nil {
		return false
	}
	record := b.musicPanelEphemerals[key]
	if record == nil || record.generation != generation || record.messageID != messageID {
		return false
	}
	if record.cancel != nil {
		record.cancel()
	}
	delete(b.musicPanelEphemerals, key)
	return true
}

func (k musicPanelEphemeralKey) String() string {
	return fmt.Sprintf("%s:%s:%s", k.guildID, k.panelMessageID, k.userID)
}
