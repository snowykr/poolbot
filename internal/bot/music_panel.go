package bot

import (
	"context"
	"fmt"
	"strings"
	"time"

	"poolbot/internal/logger"
	"poolbot/internal/models"
	"poolbot/internal/music"
)

const (
	musicPanelControlPrefix     = "music:ctrl:"
	musicPanelAddCustomID       = "music:add"
	musicPanelModalCustomID     = "music:add_modal"
	musicPanelQueuePrefix       = "music:queue:"
	musicPanelQueueActionPrefix = "music:qact:"
)

type musicPanelComponentData struct {
	CustomID  string
	Values    []string
	MessageID string
}

type musicPanelModalData struct {
	CustomID  string
	Values    map[string]string
	MessageID string
}

type musicPanelRefreshRequest struct {
	guildID  string
	recreate bool
	delay    time.Duration
	attempt  int
}

func (b *Bot) ensureMusicPanel(guildID string) (*discordMessage, error) {
	if b == nil {
		return nil, fmt.Errorf("discord runtime is unavailable")
	}
	if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
		return nil, fmt.Errorf("music panel refresh is unavailable during shutdown")
	}
	b.musicPanelEnsureMux.Lock()
	defer b.musicPanelEnsureMux.Unlock()
	return b.ensureMusicPanelLocked(guildID)
}

func (b *Bot) ensureMusicPanelLocked(guildID string) (*discordMessage, error) {
	if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
		return nil, fmt.Errorf("music panel refresh is unavailable during shutdown")
	}

	config, err := b.getMusicPanelConfig(guildID)
	if err != nil || config == nil || config.ChannelID == nil || strings.TrimSpace(*config.ChannelID) == "" {
		return nil, err
	}
	if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
		return nil, fmt.Errorf("music panel refresh is unavailable during shutdown")
	}
	channelID := strings.TrimSpace(*config.ChannelID)
	manager := b.getMusicSessionManager()
	if manager == nil {
		return nil, fmt.Errorf("music session manager is unavailable")
	}
	spec := renderMusicPanelMessage(manager.Snapshot(guildID))
	if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
		return nil, fmt.Errorf("music panel refresh is unavailable during shutdown")
	}
	runtime := b.resolveDiscordRuntime()
	if runtime == nil {
		return nil, fmt.Errorf("discord runtime is unavailable")
	}
	if config.PanelMessageID != nil && strings.TrimSpace(*config.PanelMessageID) != "" {
		messageID := strings.TrimSpace(*config.PanelMessageID)
		message, err := runtime.ChannelMessage(channelID, messageID)
		if err == nil && message != nil {
			if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
				return nil, fmt.Errorf("music panel refresh is unavailable during shutdown")
			}
			return runtime.EditChannelMessage(channelID, messageID, spec)
		}
		kind := runtime.ClassifyMessageRESTError(err)
		if kind != discordMessageRESTErrorUnknownMessage {
			return nil, err
		}
	}
	if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
		return nil, fmt.Errorf("music panel refresh is unavailable during shutdown")
	}
	message, err := runtime.CreateChannelMessage(channelID, spec)
	if err != nil {
		return nil, err
	}
	if message != nil {
		if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
			return nil, fmt.Errorf("music panel refresh is unavailable during shutdown")
		}
		stored, storeErr := b.storeMusicPanelMessageID(config, message.ID, nil)
		if storeErr != nil || !stored {
			if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
				return nil, fmt.Errorf("music panel refresh is unavailable during shutdown")
			}
			_ = runtime.ChannelMessageDelete(channelID, message.ID)
			if storeErr != nil {
				return nil, storeErr
			}
			latest, latestErr := b.getMusicPanelConfig(guildID)
			if latestErr != nil || latest == nil || latest.PanelMessageID == nil || strings.TrimSpace(*latest.PanelMessageID) == "" {
				return nil, fmt.Errorf("music panel message CAS lost without authoritative panel id")
			}
			if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
				return nil, fmt.Errorf("music panel refresh is unavailable during shutdown")
			}
			winner, winnerErr := runtime.ChannelMessage(channelID, strings.TrimSpace(*latest.PanelMessageID))
			if winnerErr != nil || winner == nil {
				if winnerErr == nil {
					winnerErr = fmt.Errorf("authoritative music panel message is unavailable after CAS loss")
				}
				return nil, winnerErr
			}
			if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
				return nil, fmt.Errorf("music panel refresh is unavailable during shutdown")
			}
			return runtime.EditChannelMessage(channelID, strings.TrimSpace(*latest.PanelMessageID), spec)
		}
	}
	return message, nil
}

type musicPanelRefreshState struct {
	ordinaryToken uint64
	recreateToken uint64
}

func (b *Bot) refreshMusicPanel(guildID string) {
	b.scheduleMusicPanelRefresh(musicPanelRefreshRequest{guildID: guildID})
}

func (b *Bot) suppressNextMusicPanelRefresh(guildID string) {
	if b == nil {
		return
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}
	b.musicPanelRefreshSuppressionsMux.Lock()
	defer b.musicPanelRefreshSuppressionsMux.Unlock()
	if b.musicPanelRefreshSuppressions == nil {
		b.musicPanelRefreshSuppressions = make(map[string]int)
	}
	b.musicPanelRefreshSuppressions[guildID]++
}

func (b *Bot) consumeMusicPanelRefreshSuppression(guildID string) bool {
	if b == nil {
		return false
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return false
	}
	b.musicPanelRefreshSuppressionsMux.Lock()
	defer b.musicPanelRefreshSuppressionsMux.Unlock()
	count := b.musicPanelRefreshSuppressions[guildID]
	if count <= 0 {
		return false
	}
	if count == 1 {
		delete(b.musicPanelRefreshSuppressions, guildID)
	} else {
		b.musicPanelRefreshSuppressions[guildID] = count - 1
	}
	return true
}

func (b *Bot) isCurrentMusicPanelRefresh(guildID string, recreate bool, token uint64) bool {
	b.musicPanelRefreshesMux.Lock()
	defer b.musicPanelRefreshesMux.Unlock()
	current := b.musicPanelRefreshes[guildID]
	if current == nil {
		return false
	}
	if recreate {
		return current.recreateToken == token
	}
	return current.ordinaryToken == token
}

func (b *Bot) ensureCurrentMusicPanel(guildID string, recreate bool, token uint64) (*discordMessage, error) {
	if b == nil {
		return nil, fmt.Errorf("discord runtime is unavailable")
	}
	if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
		return nil, fmt.Errorf("music panel refresh is unavailable during shutdown")
	}
	b.musicPanelEnsureMux.Lock()
	defer b.musicPanelEnsureMux.Unlock()
	if !b.isCurrentMusicPanelRefresh(guildID, recreate, token) {
		return nil, nil
	}
	return b.ensureMusicPanelLocked(guildID)
}

func (b *Bot) scheduleMusicPanelRefresh(req musicPanelRefreshRequest) {
	if b == nil || strings.TrimSpace(req.guildID) == "" || b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
		return
	}
	guildID := strings.TrimSpace(req.guildID)
	b.musicPanelRefreshesMux.Lock()
	if b.musicPanelRefreshes == nil {
		b.musicPanelRefreshes = make(map[string]*musicPanelRefreshState)
	}
	state := b.musicPanelRefreshes[guildID]
	if state == nil {
		state = &musicPanelRefreshState{}
		b.musicPanelRefreshes[guildID] = state
	}
	var token uint64
	if req.recreate {
		state.recreateToken++
		token = state.recreateToken
	} else {
		state.ordinaryToken++
		token = state.ordinaryToken
	}
	b.musicPanelRefreshesMux.Unlock()

	go func() {
		if req.delay > 0 {
			select {
			case <-time.After(req.delay):
			case <-b.backgroundContext().Done():
				return
			}
		}
		if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
			return
		}
		if !b.isCurrentMusicPanelRefresh(guildID, req.recreate, token) {
			return
		}

		if req.recreate {
			if err := b.recreateMusicPanel(guildID); err != nil {
				runtime := b.resolveDiscordRuntime()
				if runtime == nil || runtime.ClassifyMessageRESTError(err) != discordMessageRESTErrorTransient {
					return
				}
				attempt := req.attempt + 1
				if attempt > 5 {
					return
				}
				delay := time.Second << (attempt - 1)
				if delay > 30*time.Second {
					delay = 30 * time.Second
				}
				b.scheduleMusicPanelRefresh(musicPanelRefreshRequest{guildID: guildID, recreate: true, delay: delay, attempt: attempt})
				return
			}
		}
		_, err := b.ensureCurrentMusicPanel(guildID, req.recreate, token)
		if err == nil {
			return
		}
		runtime := b.resolveDiscordRuntime()
		if runtime == nil || runtime.ClassifyMessageRESTError(err) != discordMessageRESTErrorTransient {
			return
		}
		attempt := req.attempt + 1
		if attempt > 5 {
			return
		}
		delay := time.Second << (attempt - 1)
		if delay > 30*time.Second {
			delay = 30 * time.Second
		}
		b.scheduleMusicPanelRefresh(musicPanelRefreshRequest{guildID: guildID, recreate: req.recreate, delay: delay, attempt: attempt})
	}()
}

func (b *Bot) recreateMusicPanel(guildID string) error {
	if b == nil || b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
		return fmt.Errorf("music panel refresh is unavailable during shutdown")
	}
	config, err := b.getMusicPanelConfig(guildID)
	if err != nil || config == nil || config.ChannelID == nil || config.PanelMessageID == nil || strings.TrimSpace(*config.PanelMessageID) == "" {
		return err
	}
	if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
		return fmt.Errorf("music panel refresh is unavailable during shutdown")
	}
	runtime := b.resolveDiscordRuntime()
	if runtime == nil {
		return fmt.Errorf("discord runtime is unavailable")
	}
	channelID := strings.TrimSpace(*config.ChannelID)
	messageID := strings.TrimSpace(*config.PanelMessageID)
	deleteErr := runtime.ChannelMessageDelete(channelID, messageID)
	if deleteErr != nil {
		kind := runtime.ClassifyMessageRESTError(deleteErr)
		if kind == discordMessageRESTErrorTransient {
			return deleteErr
		}
		if kind != discordMessageRESTErrorUnknownMessage {
			return deleteErr
		}
	}
	if b.isVoiceFeatureShutdownStarted() || b.backgroundContext().Err() != nil {
		return fmt.Errorf("music panel refresh is unavailable during shutdown")
	}
	_, clearErr := b.clearMusicPanelMessageID(config, config.PanelMessageID)
	return clearErr
}

func (b *Bot) maybeScheduleMusicPanelReposition(handle *messageCreateHandle) {
	if b == nil || handle == nil || handle.authorIsBot {
		return
	}
	config, err := b.getMusicPanelConfig(handle.guildID)
	if err != nil || config == nil || config.ChannelID == nil || config.PanelMessageID == nil {
		return
	}
	if strings.TrimSpace(*config.ChannelID) != strings.TrimSpace(handle.channelID) {
		return
	}
	if b.musicAndTTSChannelsConflict(handle.guildID, handle.channelID) {
		logger.Warn("Skipping music panel reposition for guild %s channel %s because TTS and music channels are configured to the same channel", handle.guildID, handle.channelID)
		return
	}
	panelID := strings.TrimSpace(*config.PanelMessageID)
	if panelID == "" {
		return
	}
	messageID := strings.TrimSpace(handle.messageID)
	if messageID == "" {
		return
	}
	panelSnowflake, err := parseDisgoSnowflake(panelID)
	if err != nil {
		return
	}
	messageSnowflake, err := parseDisgoSnowflake(messageID)
	if err != nil {
		return
	}
	if messageSnowflake > panelSnowflake {
		b.scheduleMusicPanelRefresh(musicPanelRefreshRequest{guildID: handle.guildID, recreate: true, delay: 2 * time.Second})
	}
}
func (b *Bot) reconcilePersistentMusicPanels() error {
	if b == nil {
		return fmt.Errorf("database is unavailable")
	}
	var (
		configs []*models.MusicChannel
		err     error
	)
	if b.listAllMusicChannelConfigsFn != nil {
		configs, err = b.listAllMusicChannelConfigsFn()
	} else {
		if b.db == nil {
			return fmt.Errorf("database is unavailable")
		}
		configs, err = b.db.ListAllMusicChannelConfigs()
	}
	if err != nil {
		return err
	}
	for _, config := range configs {
		if config == nil {
			continue
		}
		if _, err := b.ensureMusicPanel(config.GuildID); err != nil {
			logger.Warn("Failed to ensure music panel for guild %s: %v", config.GuildID, err)
		}
	}
	return nil
}

func (b *Bot) getMusicPanelConfig(guildID string) (*models.MusicChannel, error) {
	if b == nil {
		return nil, fmt.Errorf("database is unavailable")
	}
	if b.getMusicPanelConfigFn != nil {
		return b.getMusicPanelConfigFn(strings.TrimSpace(guildID))
	}
	if b.db == nil {
		return nil, fmt.Errorf("database is unavailable")
	}
	return b.db.GetMusicChannelConfig(strings.TrimSpace(guildID))
}

func (b *Bot) storeMusicPanelMessageID(config *models.MusicChannel, messageID string, repostAfter *time.Time) (bool, error) {
	if b == nil || config == nil || config.ChannelID == nil {
		return false, fmt.Errorf("database is unavailable")
	}
	if b.storeMusicPanelMessageIDFn != nil {
		return b.storeMusicPanelMessageIDFn(config, messageID, repostAfter)
	}
	if b.db == nil {
		return false, fmt.Errorf("database is unavailable")
	}
	return b.db.CompareAndSwapMusicPanelMessageID(config.GuildID, *config.ChannelID, config.ConfigGeneration, config.PanelMessageID, &messageID, repostAfter)
}

func (b *Bot) clearMusicPanelMessageID(config *models.MusicChannel, expected *string) (bool, error) {
	if b == nil || config == nil || config.ChannelID == nil {
		return false, fmt.Errorf("database is unavailable")
	}
	if b.clearMusicPanelMessageIDFn != nil {
		return b.clearMusicPanelMessageIDFn(config, expected)
	}
	if b.db == nil {
		return false, fmt.Errorf("database is unavailable")
	}
	return b.db.ClearMusicPanelMessageIDIfMatches(config.GuildID, *config.ChannelID, config.ConfigGeneration, expected)
}

func (b *Bot) handleMusicPanelComponent(handle commandInteractionHandle, data musicPanelComponentData) {
	if data.CustomID == musicPanelAddCustomID {
		config, err := b.getMusicPanelConfig(handle.guildID)
		if err != nil || config == nil || config.ChannelID == nil || strings.TrimSpace(*config.ChannelID) != strings.TrimSpace(handle.channelID) || panelMessageMismatch(config, data.MessageID) {
			_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelWrongChannelMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
			return
		}
		_ = handle.respondDiscordModalSpec(discordModalSpec{CustomID: musicPanelModalCustomID, Title: "음악 추가", Components: []discordActionRowSpec{{TextInput: &discordTextInputSpec{CustomID: "query", Label: "검색어 또는 URL", Style: discordTextInputStyleShort, Placeholder: "YouTube 검색어 또는 URL", Required: true, MaxLength: 200}}}})
		return
	}
	if strings.HasPrefix(data.CustomID, musicPanelQueuePrefix) {
		config, err := b.getMusicPanelConfig(handle.guildID)
		if err != nil || config == nil || config.ChannelID == nil || strings.TrimSpace(*config.ChannelID) != strings.TrimSpace(handle.channelID) || panelMessageMismatch(config, data.MessageID) {
			_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelWrongChannelMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
			return
		}
		snapshot := b.musicSnapshot(handle.guildID)
		track := musicPanelSelectedTrack(snapshot, data.Values)
		if track == nil {
			_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelStaleStateMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
			return
		}
		_ = handle.respondDiscordMessageSpec(renderMusicPanelQueueItemMessage(snapshot, *track), commandInteractionResponseCreateMessage)
		return
	}
	if strings.HasPrefix(data.CustomID, musicPanelQueueActionPrefix) {
		b.handleMusicPanelQueueAction(handle, data)
		return
	}
	if !strings.HasPrefix(data.CustomID, musicPanelControlPrefix) {
		return
	}
	config, err := b.getMusicPanelConfig(handle.guildID)
	if err != nil || config == nil || config.ChannelID == nil || strings.TrimSpace(*config.ChannelID) != strings.TrimSpace(handle.channelID) || panelMessageMismatch(config, data.MessageID) {
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelWrongChannelMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
		return
	}
	if !b.musicPanelUserAuthorized(handle) {
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelUnauthorizedMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
		return
	}
	action := strings.TrimPrefix(data.CustomID, musicPanelControlPrefix)
	manager := b.getMusicSessionManager()
	changed := false
	deferUpdate := false
	switch action {
	case "prev":
		changed = manager.Previous(handle.guildID)
		deferUpdate = true
	case "toggle":
		b.suppressNextMusicPanelRefresh(handle.guildID)
		_, changed = manager.TogglePause(handle.guildID)
	case "stop":
		b.suppressNextMusicPanelRefresh(handle.guildID)
		changed = manager.Stop(handle.guildID)
	case "next":
		changed = manager.Next(handle.guildID)
		deferUpdate = true
	}
	if !changed {
		_ = b.consumeMusicPanelRefreshSuppression(handle.guildID)
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicCommandIdleMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
		return
	}
	if deferUpdate {
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{}, commandInteractionResponseDeferredUpdateMessage)
		b.refreshMusicPanel(handle.guildID)
		return
	}
	if err := handle.respondDiscordMessageSpec(renderMusicPanelMessage(manager.Snapshot(handle.guildID)), commandInteractionResponseUpdateMessage); err != nil {
		b.refreshMusicPanel(handle.guildID)
	}
}

func (b *Bot) handleMusicPanelModalSubmit(handle commandInteractionHandle, data musicPanelModalData) {
	query := strings.TrimSpace(data.Values["query"])
	if query == "" {
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicCommandEmptyMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
		return
	}
	config, err := b.getMusicPanelConfig(handle.guildID)
	if err != nil || config == nil || config.ChannelID == nil || strings.TrimSpace(*config.ChannelID) != strings.TrimSpace(handle.channelID) || panelMessageMismatch(config, data.MessageID) || (config.PanelMessageID != nil && strings.TrimSpace(data.MessageID) == "") {
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelWrongChannelMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
		return
	}
	if err := handle.respondDiscordMessageSpec(discordMessageSpec{Ephemeral: true}, commandInteractionResponseDeferredMessage); err != nil {
		return
	}
	userID := handle.guildMemberUserID()
	voiceChannelID := b.currentMusicUserVoiceChannelID(handle.guildID, userID)
	if voiceChannelID == "" {
		_, _ = b.sendOrUpdateMusicPanelUserEphemeral(handle, data.MessageID, discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelMissingVoiceMessage, Color: musicCommandErrorColor}}, Ephemeral: true}.toCommandMessageSpec())
		return
	}
	ctx, cancel := context.WithTimeout(b.musicCommandContext(), musicMetadataTimeout)
	defer cancel()
	track, err := b.addMusicTrack(ctx, musicAddTrackRequest{GuildID: handle.guildID, UserID: userID, VoiceChannelID: voiceChannelID, Query: query, Source: "panel_modal"})
	if err != nil {
		_, _ = b.sendOrUpdateMusicPanelUserEphemeral(handle, data.MessageID, discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelAdmissionErrorMessage(err), Color: musicCommandErrorColor}}, Ephemeral: true}.toCommandMessageSpec())
		return
	}
	b.refreshMusicPanel(handle.guildID)
	_, _ = b.sendOrUpdateMusicPanelUserEphemeral(handle, data.MessageID, discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "🎵 대기열 추가", Description: track.Title, Color: musicCommandColor}}, Ephemeral: true}.toCommandMessageSpec())
}

func renderMusicPanelMessage(snapshot music.SessionSnapshot) discordMessageSpec {
	return renderMusicPanelMessageWithConfig(snapshot)
}

func panelMessageMismatch(config *models.MusicChannel, messageID string) bool {
	if config == nil {
		return false
	}
	if config.PanelMessageID == nil || strings.TrimSpace(*config.PanelMessageID) == "" {
		return strings.TrimSpace(messageID) != ""
	}
	if strings.TrimSpace(messageID) == "" {
		return true
	}
	return strings.TrimSpace(*config.PanelMessageID) != strings.TrimSpace(messageID)
}
func renderMusicPanelQueueItemMessage(snapshot music.SessionSnapshot, track music.Track) discordMessageSpec {
	queueItemID := strings.TrimSpace(track.QueueItemID)
	components := []discordActionRowSpec{}
	if queueItemID != "" {
		index := musicPanelQueueIndexByID(snapshot, queueItemID)
		generation := fmt.Sprintf("%d", snapshot.QueueGeneration)
		components = append(components, discordActionRowSpec{Buttons: []discordButtonSpec{
			{CustomID: musicPanelQueueActionPrefix + strings.Join([]string{generation, queueItemID, "up"}, ":"), Label: "순서 올리기", Style: discordButtonStyleSecondary, Disabled: index <= 0},
			{CustomID: musicPanelQueueActionPrefix + strings.Join([]string{generation, queueItemID, "down"}, ":"), Label: "순서 내리기", Style: discordButtonStyleSecondary, Disabled: index < 0 || index >= len(snapshot.Queue)-1},
			{CustomID: musicPanelQueueActionPrefix + strings.Join([]string{generation, queueItemID, "remove"}, ":"), Label: "제거", Style: discordButtonStyleDanger},
		}})
	}
	return discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "🎵 대기열 항목", Description: formatMusicTrack(track), Color: musicCommandColor}}, Components: components, Ephemeral: true}
}

func (b *Bot) handleMusicPanelQueueAction(handle commandInteractionHandle, data musicPanelComponentData) {
	config, err := b.getMusicPanelConfig(handle.guildID)
	if err != nil || config == nil || config.ChannelID == nil || strings.TrimSpace(*config.ChannelID) != strings.TrimSpace(handle.channelID) {
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelWrongChannelMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
		return
	}
	if !b.musicPanelUserAuthorized(handle) {
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelUnauthorizedMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
		return
	}
	parts := strings.Split(strings.TrimPrefix(data.CustomID, musicPanelQueueActionPrefix), ":")
	if len(parts) != 3 {
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelStaleStateMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
		return
	}
	snapshot := b.musicSnapshot(handle.guildID)
	if parts[0] != fmt.Sprintf("%d", snapshot.QueueGeneration) {
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelStaleStateMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
		return
	}
	manager := b.getMusicSessionManager()
	changed := false
	switch parts[2] {
	case "up":
		changed = manager.MoveQueuedTrack(handle.guildID, parts[1], -1)
	case "down":
		changed = manager.MoveQueuedTrack(handle.guildID, parts[1], 1)
	case "remove":
		changed = manager.RemoveQueuedTrack(handle.guildID, parts[1])
	}
	if !changed {
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelStaleStateMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
		return
	}
	b.refreshMusicPanel(handle.guildID)
	updated := manager.Snapshot(handle.guildID)
	if parts[2] == "remove" {
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "🎵 대기열", Description: "대기열에서 제거했습니다.", Color: musicCommandColor}}, Ephemeral: true}, commandInteractionResponseUpdateMessage)
		return
	}
	track := musicPanelSelectedTrackByID(updated, parts[1])
	if track == nil {
		_ = handle.respondDiscordMessageSpec(renderMusicPanelMessage(updated), commandInteractionResponseUpdateMessage)
		return
	}
	_ = handle.respondDiscordMessageSpec(renderMusicPanelQueueItemMessage(updated, *track), commandInteractionResponseUpdateMessage)
}

func musicPanelSelectedTrack(snapshot music.SessionSnapshot, values []string) *music.Track {
	if len(values) != 1 {
		return nil
	}
	parts := strings.SplitN(values[0], ":", 2)
	if len(parts) != 2 || parts[0] != fmt.Sprintf("%d", snapshot.QueueGeneration) {
		return nil
	}
	return musicPanelSelectedTrackByID(snapshot, parts[1])
}

func musicPanelSelectedTrackByID(snapshot music.SessionSnapshot, queueItemID string) *music.Track {
	for _, track := range snapshot.Queue {
		if strings.TrimSpace(track.QueueItemID) == strings.TrimSpace(queueItemID) {
			copied := track
			return &copied
		}
	}
	return nil
}

func musicPanelQueueIndexByID(snapshot music.SessionSnapshot, queueItemID string) int {
	for i, track := range snapshot.Queue {
		if strings.TrimSpace(track.QueueItemID) == strings.TrimSpace(queueItemID) {
			return i
		}
	}
	return -1
}

func (b *Bot) musicPanelUserAuthorized(handle commandInteractionHandle) bool {
	userID := handle.guildMemberUserID()
	if userID == "" {
		return false
	}
	if handle.memberPermissions()&discordPermissionAdministrator != 0 {
		return true
	}
	targetVoice := b.currentMusicTargetVoiceChannelID(handle.guildID)
	userVoice := b.currentMusicUserVoiceChannelID(handle.guildID, userID)
	return targetVoice != "" && userVoice != "" && strings.TrimSpace(targetVoice) == strings.TrimSpace(userVoice)
}

func (h commandInteractionHandle) guildMemberUserID() string {
	if h.inner != nil && h.inner.Member != nil && h.inner.Member.User != nil {
		return strings.TrimSpace(h.inner.Member.User.ID)
	}
	return ""
}

func (h commandInteractionHandle) memberPermissions() int64 {
	if h.inner != nil && h.inner.Member != nil {
		return h.inner.Member.Permissions
	}
	return 0
}
