package bot

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"

	"poolbot/internal/logger"
	"poolbot/internal/models"
	"poolbot/internal/music"
)

const (
	musicPanelControlPrefix       = "music:ctrl:"
	musicPanelAddCustomID         = "music:add"
	musicPanelModalCustomID       = "music:add_modal"
	musicPanelQueuePrefix         = "music:queue:"
	musicPanelQueueActionPrefix   = "music:qact:"
	musicPanelSearchSelectPrefix  = "music:search:select:"
	musicPanelSearchConfirmPrefix = "music:search:confirm:"
	musicPanelSearchChangePrefix  = "music:search:change:"
	musicPanelSearchCancelPrefix  = "music:search:cancel:"
	musicPanelSearchModalPrefix   = "music:search_modal:"
)
const musicPanelSearchSessionTTL = 10 * time.Minute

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

type musicPanelSearchSession struct {
	id             string
	guildID        string
	panelMessageID string
	userID         string
	keyword        string
	results        []music.Track
	selectedIndex  int
	messageID      string
	expiresAt      time.Time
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

func (b *Bot) handleOrdinaryMessageCreateRoutingHandles(activity messageCreateHandle, tts ttsIngressMessageHandle) error {
	guildID := strings.TrimSpace(activity.guildID)
	run, preflight := b.ordinaryMessageRoutingWork(activity, tts)
	if !preflight {
		_, err := b.admitMessageRouting(guildID, run)
		return err
	}

	// A pending reservation puts the lookup on the bounded routing owner even for an idle guild.
	// Keep panel and TTS effects in source order without waiting for the music metadata lane.
	reservation, err := b.admitMessageRouting(guildID, nil)
	if err != nil {
		return err
	}
	reservation.resolve(run)
	return nil
}

// ordinaryMessageRoutingWork can resolve a reservation made at gateway admission.
func (b *Bot) ordinaryMessageRoutingWork(activity messageCreateHandle, tts ttsIngressMessageHandle) (run func(), preflight bool) {
	guildID := strings.TrimSpace(activity.guildID)
	channelID := strings.TrimSpace(activity.channelID)
	if activity.authorIsBot || guildID == "" || channelID == "" || strings.TrimSpace(activity.messageID) == "" ||
		(b.getMusicPanelConfigContextFn == nil && b.getMusicPanelConfigFn == nil && b.db == nil) {
		return func() { b.handleTTSIngressHandle(tts) }, false
	}

	return func() {
		ctx := b.backgroundContext()
		if ctx.Err() != nil {
			return
		}
		config, err := b.getMusicPanelConfigContext(ctx, guildID)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			logger.Warn("Skipping music panel reposition for guild %s channel %s after config lookup failed: %v", guildID, channelID, err)
		} else {
			b.handleMusicPanelMessageCreateRepositionWithConfigHandle(&activity, config)
		}
		b.handleTTSIngressHandle(tts)
	}, true
}

func (b *Bot) getMusicPanelConfigContext(ctx context.Context, guildID string) (*models.MusicChannel, error) {
	if b.getMusicPanelConfigContextFn != nil {
		return b.getMusicPanelConfigContextFn(ctx, guildID)
	}
	if b.getMusicPanelConfigFn != nil {
		return b.getMusicPanelConfig(guildID)
	}
	if b.db == nil {
		return nil, fmt.Errorf("database is unavailable")
	}
	return b.db.GetMusicChannelConfigContext(ctx, guildID)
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

func isMusicPanelModalCustomID(customID string) bool {
	customID = strings.TrimSpace(customID)
	return customID == musicPanelModalCustomID || strings.HasPrefix(customID, musicPanelSearchModalPrefix)
}

func newMusicPanelSearchSessionID() string {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err == nil {
		return hex.EncodeToString(raw[:])
	}
	return fmt.Sprintf("%d", time.Now().UnixNano())
}

func musicPanelSearchSessionID(customID, prefix string) string {
	return strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(customID), prefix))
}

func (b *Bot) storeMusicPanelSearchSession(session *musicPanelSearchSession) {
	if b == nil || session == nil || strings.TrimSpace(session.id) == "" {
		return
	}
	id := strings.TrimSpace(session.id)
	b.musicPanelSearchSessionsMux.Lock()
	defer b.musicPanelSearchSessionsMux.Unlock()
	if b.musicPanelSearchSessions == nil {
		b.musicPanelSearchSessions = make(map[string]*musicPanelSearchSession)
	}
	copied := *session
	copied.id = id
	copied.results = append([]music.Track(nil), session.results...)
	if copied.expiresAt.IsZero() {
		if existing := b.musicPanelSearchSessions[id]; existing != nil && !existing.expiresAt.IsZero() {
			copied.expiresAt = existing.expiresAt
		} else {
			copied.expiresAt = time.Now().Add(musicPanelSearchSessionTTL)
			time.AfterFunc(musicPanelSearchSessionTTL, func() {
				b.expireMusicPanelSearchSession(id, copied.expiresAt)
			})
		}
	}
	b.musicPanelSearchSessions[id] = &copied
}

func (b *Bot) musicPanelSearchSession(id string) *musicPanelSearchSession {
	if b == nil || strings.TrimSpace(id) == "" {
		return nil
	}
	id = strings.TrimSpace(id)
	b.musicPanelSearchSessionsMux.Lock()
	defer b.musicPanelSearchSessionsMux.Unlock()
	session := b.musicPanelSearchSessions[id]
	if session == nil {
		return nil
	}
	if !session.expiresAt.IsZero() && time.Now().After(session.expiresAt) {
		delete(b.musicPanelSearchSessions, id)
		return nil
	}
	copied := *session
	copied.results = append([]music.Track(nil), session.results...)
	return &copied
}

func (b *Bot) discardMusicPanelSearchSession(id string) {
	if b == nil || strings.TrimSpace(id) == "" {
		return
	}
	b.musicPanelSearchSessionsMux.Lock()
	defer b.musicPanelSearchSessionsMux.Unlock()
	delete(b.musicPanelSearchSessions, strings.TrimSpace(id))
}

func (b *Bot) expireMusicPanelSearchSession(id string, expiresAt time.Time) {
	if b == nil || strings.TrimSpace(id) == "" {
		return
	}
	b.musicPanelSearchSessionsMux.Lock()
	defer b.musicPanelSearchSessionsMux.Unlock()
	session := b.musicPanelSearchSessions[strings.TrimSpace(id)]
	if session == nil || !session.expiresAt.Equal(expiresAt) {
		return
	}
	delete(b.musicPanelSearchSessions, strings.TrimSpace(id))
}

func (b *Bot) validMusicPanelSearchSession(handle commandInteractionHandle, session *musicPanelSearchSession) bool {
	if session == nil {
		return false
	}
	if strings.TrimSpace(session.guildID) != strings.TrimSpace(handle.guildID) || strings.TrimSpace(session.userID) != handle.guildMemberUserID() {
		return false
	}
	config, err := b.getMusicPanelConfig(handle.guildID)
	if err != nil || config == nil || config.ChannelID == nil || strings.TrimSpace(*config.ChannelID) != strings.TrimSpace(handle.channelID) {
		return false
	}
	return !panelMessageMismatch(config, session.panelMessageID)
}

func musicPanelQueryIsURL(query string) bool {
	trimmed := strings.TrimSpace(query)
	return strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://")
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
	if strings.HasPrefix(data.CustomID, musicPanelSearchSelectPrefix) ||
		strings.HasPrefix(data.CustomID, musicPanelSearchConfirmPrefix) ||
		strings.HasPrefix(data.CustomID, musicPanelSearchChangePrefix) ||
		strings.HasPrefix(data.CustomID, musicPanelSearchCancelPrefix) {
		b.handleMusicPanelSearchComponent(handle, data)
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
	snapshotBeforeControl := manager.Snapshot(handle.guildID)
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
		cancelledRequests := b.cancelMusicGuildWorkForStop(handle.guildID)
		changed = manager.RequestStop(handle.guildID) || cancelledRequests
		deferUpdate = true
	case "next":
		changed = manager.Next(handle.guildID)
		deferUpdate = true
	}
	if !changed {
		_ = b.consumeMusicPanelRefreshSuppression(handle.guildID)
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicCommandIdleMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
		return
	}
	switch action {
	case "prev", "next":
		if snapshotBeforeControl.Current != nil {
			b.discardMusicPlaybackFailureNotifierForQueueItem(handle.guildID, snapshotBeforeControl.Current.QueueItemID)
		}
	case "stop":
		b.discardMusicPlaybackFailureNotifiersForGuild(handle.guildID)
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
	if strings.HasPrefix(data.CustomID, musicPanelSearchModalPrefix) {
		b.handleMusicPanelSearchModalSubmit(handle, data, query)
		return
	}
	config, err := b.getMusicPanelConfig(handle.guildID)
	if err != nil || config == nil || config.ChannelID == nil || config.PanelMessageID == nil || strings.TrimSpace(*config.ChannelID) != strings.TrimSpace(handle.channelID) || panelMessageMismatch(config, data.MessageID) || strings.TrimSpace(data.MessageID) == "" {
		_ = handle.respondDiscordMessageSpec(discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelWrongChannelMessage, Color: musicCommandErrorColor}}, Ephemeral: true}, commandInteractionResponseCreateMessage)
		return
	}
	panelMessageID := strings.TrimSpace(*config.PanelMessageID)
	userID := handle.guildMemberUserID()
	if b.currentMusicUserVoiceChannelID(handle.guildID, userID) == "" {
		_ = handle.respondDiscordMessageSpec(musicPanelMissingVoiceMessageSpec(), commandInteractionResponseCreateMessage)
		return
	}
	slot, reserved := b.reserveMusicGuildWork(handle.guildID)
	if !reserved {
		b.respondMusicPanelGuildBusy(handle)
		return
	}
	defer slot.cancelUnlessStarted()
	if !musicPanelQueryIsURL(query) {
		if err := handle.respondDiscordMessageSpec(discordMessageSpec{Ephemeral: true}, commandInteractionResponseDeferredMessage); err != nil {
			b.logMusicPanelInteractionFailure("initial_search_defer", handle, nil, err)
			return
		}
		slot.start(musicGuildWork{
			run: func(ctx context.Context) { b.createMusicPanelSearchSession(ctx, handle, panelMessageID, userID, query) },
			abandoned: func(reason error) {
				if b.respondMusicPanelSearchCancellation(slot.ctx, handle, nil, false) {
					return
				}
				b.followUpMusicPanelAbandoned("initial_search_abandoned", handle, nil, reason)
			},
		})
		return
	}
	if err := handle.respondDiscordMessageSpec(discordMessageSpec{Ephemeral: true}, commandInteractionResponseDeferredMessage); err != nil {
		b.logMusicPanelInteractionFailure("url_add_defer", handle, nil, musicPanelDeliveryError("interaction response", err))
		return
	}
	fallback := b.newMusicPanelAddFailureFallback(handle, false)
	sendFailure := func(spec commandMessageSpec, admissionErr error) error {
		_, err := b.sendOrUpdateMusicPanelUserEphemeral(handle, data.MessageID, spec)
		return fallback(spec, admissionErr, err)
	}
	slot.start(musicGuildWork{
		run: func(ctx context.Context) {
			b.addMusicTrackFromPanelModal(ctx, handle, data, userID, query, sendFailure)
		},
		abandoned: func(reason error) {
			spec := musicPanelAbandonedMessageSpec(reason)
			_, err := b.createMusicPanelSearchFollowupMessage(handle, spec)
			if err := fallback(spec.toCommandMessageSpec(), nil, err); err != nil {
				b.logMusicPanelInteractionFailure("url_add_abandoned", handle, nil, err)
			}
		},
	})
}

func (b *Bot) newMusicPanelAddFailureFallback(handle commandInteractionHandle, editsOriginalResponse bool) func(spec commandMessageSpec, admissionErr, deliveryErr error) error {
	guildID := strings.TrimSpace(handle.guildID)
	channelID := strings.TrimSpace(handle.channelID)
	userID := handle.guildMemberUserID()
	var once sync.Once
	var noticeErr error
	return func(spec commandMessageSpec, admissionErr, deliveryErr error) error {
		if deliveryErr == nil {
			return nil
		}
		if !discordInteractionResponseUndeliverable(deliveryErr, editsOriginalResponse) {
			return musicPanelDeliveryError("interaction response", deliveryErr)
		}
		once.Do(func() {
			noticeErr = musicPanelDeliveryError("interaction response", deliveryErr)
			if guildID == "" || channelID == "" || userID == "" {
				return
			}
			ctx, cancel := context.WithTimeout(b.backgroundContext(), musicPanelNoticeSendTimeout)
			defer cancel()
			// Do not redirect to a different channel or post in a channel that is no longer configured for music.
			config, configErr := b.getMusicPanelConfigContext(ctx, guildID)
			if ctx.Err() != nil || configErr != nil || config == nil || !config.Enabled || config.ChannelID == nil || strings.TrimSpace(*config.ChannelID) != channelID {
				return
			}
			// Use public admission copy; playback already uses the shared sanitized embed.
			if admissionErr != nil {
				spec = newCommandEmbedMessageSpec("❌ 오류", musicURLIngressFailureNoticeDescription(admissionErr), musicCommandErrorColor, false)
			}
			if sendErr := b.sendDurableMusicPanelFailureNotice(ctx, guildID, channelID, userID, config.ConfigGeneration, spec); sendErr != nil {
				noticeErr = musicPanelDeliveryError("channel notice", sendErr)
				return
			}
			noticeErr = nil
		})
		return noticeErr
	}
}

func musicPanelDeliveryError(operation string, err error) error {
	// Discord and transport error strings can include raw payloads and webhook URLs.
	info := classifyDiscordAPIError(err)
	return fmt.Errorf("%s failed (%T, HTTP status %d, Discord code %d)", operation, err, info.statusCode, info.apiCode)
}

func musicPanelAbandonedMessageSpec(reason error) discordMessageSpec {
	return discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicGuildWorkAbandonedMessage(reason), Color: musicCommandErrorColor}}, Ephemeral: true}
}

func (b *Bot) respondMusicPanelGuildBusy(handle commandInteractionHandle) {
	spec := discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicAddTrackErrorMessage(errMusicMetadataResolutionPending), Color: musicCommandErrorColor}}, Ephemeral: true}
	if err := handle.respondDiscordMessageSpec(spec, commandInteractionResponseCreateMessage); err != nil {
		b.logMusicPanelInteractionFailure("guild_busy_response", handle, nil, err)
	}
}

func (b *Bot) followUpMusicPanelAbandoned(action string, handle commandInteractionHandle, session *musicPanelSearchSession, reason error) {
	if _, err := b.createMusicPanelSearchFollowupMessage(handle, musicPanelAbandonedMessageSpec(reason)); err != nil {
		b.logMusicPanelInteractionFailure(action, handle, session, err)
	}
}

func musicPanelMissingVoiceMessageSpec() discordMessageSpec {
	return discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: musicPanelMissingVoiceMessage, Color: musicCommandErrorColor}}, Ephemeral: true}
}

func (b *Bot) addMusicTrackFromPanelModal(requestCtx context.Context, handle commandInteractionHandle, data musicPanelModalData, userID, query string, sendFailure func(commandMessageSpec, error) error) {
	voiceChannelID := b.currentMusicUserVoiceChannelID(handle.guildID, userID)
	if voiceChannelID == "" {
		if sendErr := sendFailure(musicPanelMissingVoiceMessageSpec().toCommandMessageSpec(), nil); sendErr != nil {
			b.logMusicPanelInteractionFailure("url_add_missing_voice_ephemeral", handle, nil, sendErr)
		}
		return
	}
	ctx, cancel := context.WithTimeout(requestCtx, musicMetadataTimeout)
	defer cancel()
	playbackResultGate := &musicPanelPlaybackResultGate{}
	track, err := b.addMusicTrack(ctx, musicAddTrackRequest{
		GuildID:        handle.guildID,
		UserID:         userID,
		VoiceChannelID: voiceChannelID,
		Query:          query,
		Source:         "panel_modal",
		PlaybackFailureNotifier: func(track music.Track) {
			b.registerMusicPlaybackFailureNotifierWithFailureSender(track, handle, data.MessageID, nil, func(spec commandMessageSpec) error {
				return playbackResultGate.sendFailure(func() error { return sendFailure(spec, nil) })
			})
		},
	})
	if musicRequestStopped(requestCtx) {
		if err == nil {
			b.stopMusicAfterStoppedRequestWasQueued(handle.guildID)
		}
		if sendErr := sendFailure(musicPanelAbandonedMessageSpec(errMusicRequestStopped).toCommandMessageSpec(), nil); sendErr != nil {
			b.logMusicPanelInteractionFailure("url_add_stopped_ephemeral", handle, nil, sendErr)
		}
		return
	}
	if err != nil {
		spec := newCommandEmbedMessageSpec("❌ 오류", musicPanelAdmissionErrorMessage(err), musicCommandErrorColor, true)
		if sendErr := sendFailure(spec, err); sendErr != nil {
			b.logMusicPanelInteractionFailure("url_add_error_ephemeral", handle, nil, sendErr)
		}
		return
	}
	b.refreshMusicPanel(handle.guildID)
	if _, sendErr := playbackResultGate.trySendSuccess(func() error {
		_, err := b.sendOrUpdateMusicPanelUserEphemeral(handle, data.MessageID, discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "🎵 대기열 추가", Description: musicPanelTrackTitleDescription(track), Color: musicCommandColor}}, Ephemeral: true}.toCommandMessageSpec())
		return err
	}); sendErr != nil {
		b.logMusicPanelInteractionFailure("url_add_success_ephemeral", handle, nil, musicPanelDeliveryError("interaction response", sendErr))
	}
}

func (b *Bot) handleMusicPanelSearchModalSubmit(handle commandInteractionHandle, data musicPanelModalData, query string) {
	sessionID := musicPanelSearchSessionID(data.CustomID, musicPanelSearchModalPrefix)
	session := b.musicPanelSearchSession(sessionID)
	if !b.validMusicPanelSearchSession(handle, session) {
		b.discardMusicPanelSearchSession(sessionID)
		_ = handle.respondDiscordMessageSpec(renderMusicPanelSearchStaleMessage(), commandInteractionResponseCreateMessage)
		return
	}
	slot, reserved := b.reserveMusicGuildWork(handle.guildID)
	if !reserved {
		b.respondMusicPanelGuildBusy(handle)
		return
	}
	defer slot.cancelUnlessStarted()
	if err := handle.respondDiscordMessageSpec(discordMessageSpec{}, commandInteractionResponseDeferredUpdateMessage); err != nil {
		b.logMusicPanelInteractionFailure("keyword_change_defer", handle, session, err)
		return
	}
	b.discardMusicPanelSearchSession(session.id)
	searchStarted := false
	originalDeleted := false
	searchHandle := handle
	if handle.deleteOriginalResponseFn != nil {
		searchHandle.deleteOriginalResponseFn = func() error {
			err := handle.deleteOriginalResponse()
			originalDeleted = err == nil
			return err
		}
	}
	slot.start(musicGuildWork{
		run: func(ctx context.Context) {
			searchStarted = true
			b.replaceMusicPanelSearchSession(ctx, searchHandle, data, session, query)
		},
		abandoned: func(reason error) {
			if searchStarted || musicRequestStopped(slot.ctx) {
				if b.respondMusicPanelSearchCancellation(slot.ctx, handle, session, searchStarted && !originalDeleted) {
					return
				}
			}
			if !searchStarted {
				b.storeMusicPanelSearchSession(session)
			}
			b.followUpMusicPanelAbandoned("keyword_change_abandoned", handle, session, reason)
		},
	})
}

func (b *Bot) replaceMusicPanelSearchSession(requestCtx context.Context, handle commandInteractionHandle, data musicPanelModalData, session *musicPanelSearchSession, query string) {
	replacement := &musicPanelSearchSession{
		id:             newMusicPanelSearchSessionID(),
		guildID:        session.guildID,
		panelMessageID: session.panelMessageID,
		userID:         session.userID,
		keyword:        query,
		selectedIndex:  -1,
		messageID:      session.messageID,
	}
	if strings.TrimSpace(data.MessageID) != "" {
		replacement.messageID = strings.TrimSpace(data.MessageID)
	}
	defer func() {
		if requestCtx.Err() != nil {
			b.discardMusicPanelSearchSession(session.id)
			b.discardMusicPanelSearchSession(replacement.id)
		}
	}()

	completionMode := "update_original"
	cancelled := func() bool {
		return b.respondMusicPanelSearchCancellation(requestCtx, handle, replacement, completionMode == "update_original")
	}
	if cancelled() {
		return
	}
	if handle.deleteOriginalResponseFn != nil {
		if err := handle.deleteOriginalResponse(); err == nil {
			completionMode = "fresh_followup"
		} else {
			b.logMusicPanelInteractionFailure("keyword_change_delete_original", handle, session, err)
		}
	} else {
		b.logMusicPanelInteractionFailure("keyword_change_delete_original_unavailable", handle, session, fmt.Errorf("interaction original response deleter is unavailable"))
	}

	if cancelled() {
		return
	}
	if completionMode == "update_original" {
		if handle.updateOriginalResponseFn == nil {
			b.storeMusicPanelSearchSession(session)
			b.logMusicPanelInteractionFailure("keyword_change_loading_unavailable", handle, session, fmt.Errorf("interaction original response updater is unavailable"))
			return
		}
		if _, err := handle.updateOriginalResponse(renderMusicPanelSearchLoadingMessage(query)); err != nil {
			if cancelled() {
				return
			}
			b.storeMusicPanelSearchSession(session)
			b.logMusicPanelInteractionFailure("keyword_change_loading_update", handle, session, err)
			return
		}
	}

	if completionMode == "fresh_followup" {
		loadingMessage, loadingErr := b.sendMusicPanelSearchFollowup(requestCtx, handle, replacement.panelMessageID, renderMusicPanelSearchLoadingMessage(query), false)
		if loadingErr != nil {
			if cancelled() {
				return
			}
			b.storeMusicPanelSearchSession(session)
			b.logMusicPanelInteractionFailure("keyword_change_loading_followup", handle, session, loadingErr)
			return
		}
		if hasMessage(loadingMessage) {
			replacement.messageID = messageID(loadingMessage)
		}
	}

	b.discardMusicPanelSearchSession(session.id)

	if cancelled() {
		return
	}
	ctx, cancel := context.WithTimeout(requestCtx, musicMetadataTimeout)
	defer cancel()
	result, searchErr := b.searchMusicTracksWithStats(ctx, musicSearchRequest{Query: query, Source: "panel_keyword_change", GuildID: handle.guildID, UserID: handle.guildMemberUserID()})
	if cancelled() {
		return
	}
	replacement.results = result.Tracks
	spec := renderMusicPanelSearchMessage(*replacement, searchErr)

	switch completionMode {
	case "fresh_followup":
		loadingRecord := b.currentMusicPanelSearchEphemeral(handle, replacement.panelMessageID)
		message, sendErr := b.createMusicPanelSearchFollowupMessage(handle, spec)
		if sendErr != nil {
			if cancelled() {
				return
			}
			b.logMusicPanelInteractionFailure("keyword_change_followup", handle, replacement, sendErr)
			return
		}
		if cancelled() {
			return
		}
		if hasMessage(message) {
			replacement.messageID = messageID(message)
		}
		if key, ok := newMusicPanelEphemeralKey(handle.guildID, replacement.panelMessageID, handle.guildMemberUserID()); ok {
			b.registerMusicPanelUserEphemeral(key, handle, message)
		}
		b.storeMusicPanelSearchSession(replacement)
		if cancelled() {
			return
		}
		if loadingRecord != nil && loadingRecord.deleteFn != nil {
			if err := loadingRecord.deleteFn(); err != nil {
				b.logMusicPanelInteractionFailure("keyword_change_loading_delete", handle, replacement, err)
			}
		}
	default:
		if handle.updateOriginalResponseFn == nil {
			b.logMusicPanelInteractionFailure("keyword_change_final_update_unavailable", handle, replacement, fmt.Errorf("interaction original response updater is unavailable"))
			return
		}
		message, updateErr := handle.updateOriginalResponse(spec)
		if updateErr != nil {
			if cancelled() {
				return
			}
			b.discardMusicPanelSearchSession(replacement.id)
			b.logMusicPanelInteractionFailure("keyword_change_final_update", handle, replacement, updateErr)
			return
		}
		if cancelled() {
			return
		}
		if hasMessage(message) {
			replacement.messageID = messageID(message)
		}
		b.storeMusicPanelSearchSession(replacement)
		if cancelled() {
			return
		}
	}
}

func (b *Bot) createMusicPanelSearchSession(requestCtx context.Context, handle commandInteractionHandle, panelMessageID, userID, query string) {
	if b.respondMusicPanelSearchCancellation(requestCtx, handle, nil, false) {
		return
	}
	ctx, cancel := context.WithTimeout(requestCtx, musicMetadataTimeout)
	defer cancel()
	result, err := b.searchMusicTracksWithStats(ctx, musicSearchRequest{Query: query, Source: "panel_initial_keyword", GuildID: handle.guildID, UserID: userID})
	session := &musicPanelSearchSession{
		id:             newMusicPanelSearchSessionID(),
		guildID:        handle.guildID,
		panelMessageID: panelMessageID,
		userID:         userID,
		keyword:        query,
		results:        result.Tracks,
		selectedIndex:  -1,
	}
	defer func() {
		if requestCtx.Err() != nil {
			b.discardMusicPanelSearchSession(session.id)
		}
	}()
	if b.respondMusicPanelSearchCancellation(requestCtx, handle, session, false) {
		return
	}
	spec := renderMusicPanelSearchMessage(*session, err)
	message, sendErr := b.sendMusicPanelSearchFollowup(requestCtx, handle, panelMessageID, spec, true)
	if sendErr != nil {
		if b.respondMusicPanelSearchCancellation(requestCtx, handle, session, false) {
			return
		}
		b.discardMusicPanelSearchSession(session.id)
		b.logMusicPanelInteractionFailure("initial_search_followup", handle, session, sendErr)
		return
	}
	if b.respondMusicPanelSearchCancellation(requestCtx, handle, session, false) {
		return
	}
	if hasMessage(message) {
		session.messageID = messageID(message)
	}
	b.storeMusicPanelSearchSession(session)
	b.respondMusicPanelSearchCancellation(requestCtx, handle, session, false)
}

func (b *Bot) respondMusicPanelSearchCancellation(requestCtx context.Context, handle commandInteractionHandle, session *musicPanelSearchSession, updateOriginal bool) bool {
	if requestCtx.Err() == nil {
		return false
	}
	if session != nil {
		b.discardMusicPanelSearchSession(session.id)
	}
	reason := errMusicRequestShutdown
	if musicRequestStopped(requestCtx) {
		reason = errMusicRequestStopped
	}
	if updateOriginal && handle.updateOriginalResponseFn != nil {
		if _, err := handle.updateOriginalResponse(musicPanelAbandonedMessageSpec(reason)); err != nil {
			b.logMusicPanelInteractionFailure("search_cancelled_update", handle, session, err)
		}
	} else {
		b.followUpMusicPanelAbandoned("search_cancelled_followup", handle, session, reason)
	}
	return true
}

func (b *Bot) sendMusicPanelSearchFollowup(requestCtx context.Context, handle commandInteractionHandle, panelMessageID string, spec discordMessageSpec, deletePrevious bool) (*discordMessage, error) {
	if deletePrevious {
		if key, ok := newMusicPanelEphemeralKey(handle.guildID, panelMessageID, handle.guildMemberUserID()); ok {
			if _, err := b.deleteCurrentMusicPanelUserEphemeral(handle, key); err != nil {
				b.logMusicPanelInteractionFailure("search_followup_delete_previous", handle, nil, err)
			}
		}
	}
	if err := requestCtx.Err(); err != nil {
		return nil, err
	}
	message, sendErr := b.createMusicPanelSearchFollowupMessage(handle, spec)
	if sendErr != nil {
		return nil, sendErr
	}
	if err := requestCtx.Err(); err != nil {
		return nil, err
	}
	if key, ok := newMusicPanelEphemeralKey(handle.guildID, panelMessageID, handle.guildMemberUserID()); ok {
		b.registerMusicPanelUserEphemeral(key, handle, message)
	}
	return message, nil
}

func (b *Bot) createMusicPanelSearchFollowupMessage(handle commandInteractionHandle, spec discordMessageSpec) (*discordMessage, error) {
	var (
		message *discordMessage
		sendErr error
	)
	if handle.followupDiscordSpecFn != nil {
		message, sendErr = handle.followupDiscordSpecFn(spec)
	} else if b.createFollowupMessageHandleFn != nil {
		message, sendErr = b.createFollowupMessageHandle(handle, true, spec.toCommandMessageSpec())
	} else {
		sendErr = fmt.Errorf("interaction followup sender is unavailable")
	}
	if sendErr != nil {
		return nil, sendErr
	}
	return message, nil
}

func (b *Bot) currentMusicPanelSearchEphemeral(handle commandInteractionHandle, panelMessageID string) *musicPanelEphemeralRecord {
	key, ok := newMusicPanelEphemeralKey(handle.guildID, panelMessageID, handle.guildMemberUserID())
	if !ok {
		return nil
	}
	return b.currentMusicPanelUserEphemeral(key)
}

func (b *Bot) logMusicPanelInteractionFailure(action string, handle commandInteractionHandle, session *musicPanelSearchSession, err error) {
	if err == nil {
		return
	}
	sessionID := ""
	panelMessageID := ""
	messageID := ""
	if session != nil {
		sessionID = strings.TrimSpace(session.id)
		panelMessageID = strings.TrimSpace(session.panelMessageID)
		messageID = strings.TrimSpace(session.messageID)
	}
	message := "event=%q action=%q guild_id=%q channel_id=%q user_id=%q panel_message_id=%q message_id=%q session_id=%q"
	args := []interface{}{"music_panel", action, strings.TrimSpace(handle.guildID), strings.TrimSpace(handle.channelID), handle.guildMemberUserID(), panelMessageID, messageID, sessionID}
	message, args = appendMusicOperatorErrorFields(message, args, err, "discord_panel", action)
	logger.Error(message, args...)
}

func (b *Bot) handleMusicPanelSearchComponent(handle commandInteractionHandle, data musicPanelComponentData) {
	switch {
	case strings.HasPrefix(data.CustomID, musicPanelSearchSelectPrefix):
		b.handleMusicPanelSearchSelect(handle, data)
	case strings.HasPrefix(data.CustomID, musicPanelSearchConfirmPrefix):
		b.handleMusicPanelSearchConfirm(handle, data)
	case strings.HasPrefix(data.CustomID, musicPanelSearchChangePrefix):
		b.handleMusicPanelSearchChange(handle, data)
	case strings.HasPrefix(data.CustomID, musicPanelSearchCancelPrefix):
		b.handleMusicPanelSearchCancel(handle, data)
	}
}

func (b *Bot) handleMusicPanelSearchSelect(handle commandInteractionHandle, data musicPanelComponentData) {
	sessionID := musicPanelSearchSessionID(data.CustomID, musicPanelSearchSelectPrefix)
	session := b.musicPanelSearchSession(sessionID)
	if !b.validMusicPanelSearchSession(handle, session) || strings.TrimSpace(session.messageID) != strings.TrimSpace(data.MessageID) {
		b.discardMusicPanelSearchSession(sessionID)
		_ = handle.respondDiscordMessageSpec(renderMusicPanelSearchStaleMessage(), commandInteractionResponseUpdateMessage)
		return
	}
	index := -1
	if len(data.Values) == 1 {
		_, _ = fmt.Sscanf(data.Values[0], "%d", &index)
	}
	if index < 0 || index >= len(session.results) {
		b.discardMusicPanelSearchSession(sessionID)
		_ = handle.respondDiscordMessageSpec(renderMusicPanelSearchStaleMessage(), commandInteractionResponseUpdateMessage)
		return
	}
	session.selectedIndex = index
	b.storeMusicPanelSearchSession(session)
	_ = handle.respondDiscordMessageSpec(renderMusicPanelSearchMessage(*session, nil), commandInteractionResponseUpdateMessage)
}

func (b *Bot) handleMusicPanelSearchConfirm(handle commandInteractionHandle, data musicPanelComponentData) {
	sessionID := musicPanelSearchSessionID(data.CustomID, musicPanelSearchConfirmPrefix)
	session := b.musicPanelSearchSession(sessionID)
	if !b.validMusicPanelSearchSession(handle, session) || strings.TrimSpace(session.messageID) != strings.TrimSpace(data.MessageID) || session.selectedIndex < 0 || session.selectedIndex >= len(session.results) {
		b.discardMusicPanelSearchSession(sessionID)
		_ = handle.respondDiscordMessageSpec(renderMusicPanelSearchStaleMessage(), commandInteractionResponseUpdateMessage)
		return
	}
	userID := handle.guildMemberUserID()
	if b.currentMusicUserVoiceChannelID(handle.guildID, userID) == "" {
		b.discardMusicPanelSearchSession(session.id)
		_ = handle.respondDiscordMessageSpec(musicPanelMissingVoiceMessageSpec(), commandInteractionResponseUpdateMessage)
		return
	}
	selected := session.results[session.selectedIndex]
	slot, reserved := b.reserveMusicGuildWork(handle.guildID)
	if !reserved {
		b.respondMusicPanelGuildBusy(handle)
		return
	}
	defer slot.cancelUnlessStarted()
	if err := handle.respondDiscordMessageSpec(renderMusicPanelSearchEnqueueLoadingMessage(selected), commandInteractionResponseUpdateMessage); err != nil {
		b.logMusicPanelInteractionFailure("confirm_loading_update", handle, session, musicPanelDeliveryError("interaction response", err))
		return
	}
	b.discardMusicPanelSearchSession(session.id)
	if handle.updateOriginalResponseFn == nil {
		b.logMusicPanelInteractionFailure("confirm_final_update_unavailable", handle, session, fmt.Errorf("interaction original response updater is unavailable"))
		return
	}
	fallback := b.newMusicPanelAddFailureFallback(handle, true)
	sendFailure := func(spec commandMessageSpec, admissionErr error) error {
		_, err := handle.updateOriginalResponse(spec.toDiscordMessageSpec())
		return fallback(spec, admissionErr, err)
	}
	slot.start(musicGuildWork{
		run: func(ctx context.Context) {
			b.enqueueMusicPanelSearchSelection(ctx, handle, session, userID, selected, sendFailure)
		},
		abandoned: func(reason error) {
			if err := sendFailure(musicPanelAbandonedMessageSpec(reason).toCommandMessageSpec(), nil); err != nil {
				b.logMusicPanelInteractionFailure("confirm_abandoned_update", handle, session, err)
			}
		},
	})
}

func (b *Bot) enqueueMusicPanelSearchSelection(requestCtx context.Context, handle commandInteractionHandle, session *musicPanelSearchSession, userID string, selected music.Track, sendFailure func(commandMessageSpec, error) error) {
	if !b.validMusicPanelSearchSession(handle, session) {
		if _, updateErr := handle.updateOriginalResponse(renderMusicPanelSearchStaleMessage()); updateErr != nil {
			b.logMusicPanelInteractionFailure("confirm_stale_update", handle, session, musicPanelDeliveryError("interaction response", updateErr))
		}
		return
	}
	voiceChannelID := b.currentMusicUserVoiceChannelID(handle.guildID, userID)
	if voiceChannelID == "" {
		if err := sendFailure(musicPanelMissingVoiceMessageSpec().toCommandMessageSpec(), nil); err != nil {
			b.logMusicPanelInteractionFailure("confirm_missing_voice_update", handle, session, err)
		}
		return
	}
	playbackResultGate := &musicPanelPlaybackResultGate{}
	track, err := b.enqueueResolvedMusicTrack(musicAddResolvedTrackRequest{
		GuildID:        handle.guildID,
		UserID:         userID,
		VoiceChannelID: voiceChannelID,
		Track:          selected,
		Source:         "panel_search_confirm",
		PlaybackFailureNotifier: func(track music.Track) {
			b.registerMusicPlaybackFailureNotifierWithFailureSender(track, handle, session.panelMessageID, nil, func(spec commandMessageSpec) error {
				return playbackResultGate.sendFailure(func() error { return sendFailure(spec, nil) })
			})
		},
	})
	if musicRequestStopped(requestCtx) {
		if err == nil {
			b.stopMusicAfterStoppedRequestWasQueued(handle.guildID)
		}
		if err := sendFailure(musicPanelAbandonedMessageSpec(errMusicRequestStopped).toCommandMessageSpec(), nil); err != nil {
			b.logMusicPanelInteractionFailure("confirm_stopped_update", handle, session, err)
		}
		return
	}
	if err != nil {
		spec := newCommandEmbedMessageSpec("❌ 오류", musicPanelAdmissionErrorMessage(err), musicCommandErrorColor, true)
		if sendErr := sendFailure(spec, err); sendErr != nil {
			b.logMusicPanelInteractionFailure("confirm_error_update", handle, session, sendErr)
		}
		return
	}
	b.refreshMusicPanel(handle.guildID)
	spec := discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "🎵 대기열 추가", Description: musicPanelTrackTitleDescription(track), Color: musicCommandColor}}, Ephemeral: true}
	if _, sendErr := playbackResultGate.trySendSuccess(func() error {
		_, err := handle.updateOriginalResponse(spec)
		return err
	}); sendErr != nil {
		b.logMusicPanelInteractionFailure("confirm_final_update", handle, session, musicPanelDeliveryError("interaction response", sendErr))
	}
}

func (b *Bot) handleMusicPanelSearchChange(handle commandInteractionHandle, data musicPanelComponentData) {
	sessionID := musicPanelSearchSessionID(data.CustomID, musicPanelSearchChangePrefix)
	session := b.musicPanelSearchSession(sessionID)
	if !b.validMusicPanelSearchSession(handle, session) || strings.TrimSpace(session.messageID) != strings.TrimSpace(data.MessageID) {
		b.discardMusicPanelSearchSession(sessionID)
		_ = handle.respondDiscordMessageSpec(renderMusicPanelSearchStaleMessage(), commandInteractionResponseUpdateMessage)
		return
	}
	if err := handle.respondDiscordModalSpec(discordModalSpec{CustomID: musicPanelSearchModalPrefix + session.id, Title: "키워드 변경", Components: []discordActionRowSpec{{TextInput: &discordTextInputSpec{CustomID: "query", Label: "검색어", Style: discordTextInputStyleShort, Placeholder: "YouTube 검색어", Required: true, MaxLength: 200, Value: session.keyword}}}}); err != nil {
		b.logMusicPanelInteractionFailure("keyword_change_modal", handle, session, err)
	}
}

func (b *Bot) handleMusicPanelSearchCancel(handle commandInteractionHandle, data musicPanelComponentData) {
	sessionID := musicPanelSearchSessionID(data.CustomID, musicPanelSearchCancelPrefix)
	session := b.musicPanelSearchSession(sessionID)
	if !b.validMusicPanelSearchSession(handle, session) || strings.TrimSpace(session.messageID) != strings.TrimSpace(data.MessageID) {
		b.discardMusicPanelSearchSession(sessionID)
		_ = handle.respondDiscordMessageSpec(renderMusicPanelSearchStaleMessage(), commandInteractionResponseUpdateMessage)
		return
	}
	b.discardMusicPanelSearchSession(session.id)
	if err := handle.respondDiscordMessageSpec(discordMessageSpec{}, commandInteractionResponseDeferredUpdateMessage); err != nil {
		_ = handle.deleteOriginalResponse()
		return
	}
	if err := handle.deleteOriginalResponse(); err != nil {
		spec := discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "🎵 음악 추가 취소", Description: "음악 추가 작업을 취소했습니다.", Color: musicCommandColor}}, Components: nil, Ephemeral: true}
		if handle.updateOriginalResponseFn != nil {
			_, _ = handle.updateOriginalResponse(spec)
		} else {
			b.logMusicPanelInteractionFailure("cancel_update_original_unavailable", handle, session, fmt.Errorf("interaction original response updater is unavailable"))
		}
	}
}

func renderMusicPanelSearchLoadingMessage(query string) discordMessageSpec {
	description := "새 키워드로 검색하는 중입니다. 잠시만 기다려 주세요."
	if trimmed := strings.TrimSpace(query); trimmed != "" {
		description = fmt.Sprintf("검색어: %s\n새 키워드로 검색하는 중입니다. 잠시만 기다려 주세요.", truncateDiscordComponentText(sanitizeMusicPanelDisplayText(trimmed), 100))
	}
	return discordMessageSpec{
		Embeds:     []discordEmbedSpec{{Title: "🔎 검색 중", Description: description, Color: musicCommandColor}},
		Components: nil,
		Ephemeral:  true,
	}
}
func renderMusicPanelSearchMessage(session musicPanelSearchSession, searchErr error) discordMessageSpec {
	if searchErr != nil || len(session.results) == 0 {
		description := "검색 결과가 없습니다. 다른 키워드로 다시 검색해 주세요."
		title := "🔎 검색 결과 없음"
		if searchErr != nil {
			title = "❌ 오류"
			description = musicMetadataErrorMessage(searchErr)
		}
		return discordMessageSpec{
			Embeds: []discordEmbedSpec{{Title: title, Description: description, Color: musicCommandErrorColor}},
			Components: []discordActionRowSpec{{Buttons: []discordButtonSpec{
				{CustomID: musicPanelSearchChangePrefix + session.id, Label: "키워드 변경", Style: discordButtonStyleSecondary},
				{CustomID: musicPanelSearchCancelPrefix + session.id, Label: "취소", Style: discordButtonStyleDanger},
			}}},
			Ephemeral: true,
		}
	}
	options := make([]discordStringSelectOptionSpec, 0, len(session.results))
	for i, track := range session.results {
		label := sanitizeMusicPanelDisplayText(track.Title)
		if label == "" {
			label = "제목 없음"
		}
		options = append(options, discordStringSelectOptionSpec{
			Label:       truncateDiscordComponentText(label, 100),
			Value:       fmt.Sprintf("%d", i),
			Description: truncateDiscordComponentText(sanitizeMusicPanelDisplayText(strings.Join([]string{track.Duration, track.Uploader}, " ")), 100),
			Default:     i == session.selectedIndex,
		})
	}
	description := fmt.Sprintf("검색어: %s\n아래 목록에서 노래를 선택해 주세요.", sanitizeMusicPanelDisplayText(session.keyword))
	if session.selectedIndex >= 0 && session.selectedIndex < len(session.results) {
		description = "선택한 곡:\n" + formatMusicTrack(session.results[session.selectedIndex])
	}
	return discordMessageSpec{
		Embeds: []discordEmbedSpec{{Title: "🔎 음악 검색 결과", Description: description, Color: musicCommandColor}},
		Components: []discordActionRowSpec{
			{StringSelect: &discordStringSelectSpec{CustomID: musicPanelSearchSelectPrefix + session.id, Placeholder: "검색 결과 선택", Options: options, MinValues: 1, MaxValues: 1}},
			{Buttons: []discordButtonSpec{
				{CustomID: musicPanelSearchConfirmPrefix + session.id, Label: "선택", Style: discordButtonStyleSuccess, Disabled: session.selectedIndex < 0},
				{CustomID: musicPanelSearchChangePrefix + session.id, Label: "키워드 변경", Style: discordButtonStyleSecondary},
				{CustomID: musicPanelSearchCancelPrefix + session.id, Label: "취소", Style: discordButtonStyleDanger},
			}},
		},
		Ephemeral: true,
	}
}

func musicPanelTrackTitleDescription(track music.Track) string {
	title := sanitizeMusicPanelDisplayText(track.Title)
	if title == "" {
		return "제목 없음"
	}
	return title
}

func renderMusicPanelSearchStaleMessage() discordMessageSpec {
	return discordMessageSpec{Embeds: []discordEmbedSpec{{Title: "❌ 오류", Description: "검색 상태가 만료되었거나 음악 패널이 변경되었습니다. 음악 추가를 다시 시작해 주세요.", Color: musicCommandErrorColor}}, Components: nil, Ephemeral: true}
}

func renderMusicPanelSearchEnqueueLoadingMessage(track music.Track) discordMessageSpec {
	description := "대기열에 등록 중입니다. 잠시만 기다려 주세요."
	if formatted := strings.TrimSpace(formatMusicTrack(track)); formatted != "" {
		description = "대기열에 등록 중입니다. 잠시만 기다려 주세요.\n\n" + formatted
	}
	return discordMessageSpec{
		Embeds:     []discordEmbedSpec{{Title: "🎵 대기열 등록 중", Description: description, Color: musicCommandColor}},
		Components: nil,
		Ephemeral:  true,
	}
}

func truncateDiscordComponentText(value string, limit int) string {
	value = strings.TrimSpace(value)
	if len([]rune(value)) <= limit {
		return value
	}
	runes := []rune(value)
	if limit <= 1 {
		return string(runes[:limit])
	}
	return string(runes[:limit-1]) + "…"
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
	if parts[2] == "remove" {
		b.discardMusicPlaybackFailureNotifierForQueueItem(handle.guildID, parts[1])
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
