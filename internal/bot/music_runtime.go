package bot

import (
	"context"
	"fmt"
	"strings"
	"time"

	disgobot "github.com/disgoorg/disgo/bot"
	disgogateway "github.com/disgoorg/disgo/gateway"
	"github.com/disgoorg/snowflake/v2"
	"poolbot/internal/disgovoice"
	"poolbot/internal/logger"
)

func newMusicDisgoClientIfConfigured(discordToken, musicDiscordToken, discordLogLevel string, observer voiceGatewayCloseLogObserver) (*disgobot.Client, error) {
	if musicDiscordToken == "" {
		return nil, nil
	}
	if musicDiscordToken == discordToken {
		return nil, fmt.Errorf("MUSIC_DISCORD_TOKEN must use a different Discord bot token from DISCORD_TOKEN")
	}
	client, err := newMusicDisgoClientFn(musicDiscordToken, discordLogLevel, observer)
	if err != nil {
		return nil, fmt.Errorf("failed to create music Discord client: %w", err)
	}
	return client, nil
}

func (b *Bot) handleMusicReadyEvent(username, userID string, guildCount int) {
	if b.closeGatewayOnReadyStorm("music") {
		return
	}

	b.rememberReadyMusicBotUserID(userID)

	logger.Info("Music bot logged in: %s (ID: %s)", username, userID)
	logger.Info("Music bot connected servers: %d", guildCount)

	if err := b.initMusicDisgoVoiceManager(); err != nil {
		logger.Error("Failed to initialize music voice manager: %v", err)
	}
}

func (b *Bot) handleMusicVoiceServerUpdateHandle(handle voiceServerUpdateHandle) {
	if manager := b.getMusicDisgoVoiceManager(); manager != nil {
		guildID, err := snowflake.Parse(strings.TrimSpace(handle.guildID))
		if err != nil || guildID == 0 {
			return
		}
		manager.HandleVoiceServerUpdate(disgogateway.EventVoiceServerUpdate{
			GuildID:  guildID,
			Token:    strings.TrimSpace(handle.token),
			Endpoint: handle.endpoint,
		})
	}
}

func (b *Bot) handleMusicVoiceStateUpdate(voiceState *discordVoiceStateUpdate) {
	if manager := b.getMusicDisgoVoiceManager(); manager != nil {
		if update, ok := convertDiscordVoiceStateUpdate(voiceState); ok {
			manager.HandleVoiceStateUpdate(update)
		}
	}
}

func (b *Bot) getMusicDisgoVoiceManager() disgovoice.Manager {
	if b == nil {
		return nil
	}

	b.musicDisgoVoiceManagerMux.Lock()
	defer b.musicDisgoVoiceManagerMux.Unlock()

	return b.musicDisgoVoiceManager
}

func (b *Bot) initMusicDisgoVoiceManager() error {
	if b == nil {
		return errMusicDisgoVoiceManagerUnavailable
	}

	b.musicDisgoVoiceManagerMux.Lock()
	defer b.musicDisgoVoiceManagerMux.Unlock()

	if b.musicDisgoVoiceManager != nil {
		return nil
	}
	runtime := b.musicRuntime
	if runtime == nil {
		return errMusicDisgoVoiceManagerUnavailable
	}
	voiceSession := newDisgoVoiceGatewaySessionFromRuntime(runtime)
	if voiceSession == nil {
		return errMusicDisgoVoiceManagerUnavailable
	}
	selfUserID := b.readyMusicBotUserIDSnapshot()
	if selfUserID == "" {
		return errMusicDisgoVoiceManagerUnavailable
	}
	manager, err := disgovoice.NewManager(
		voiceSession,
		selfUserID,
		disgovoice.WithConnectionOwner(disgovoice.ConnectionOwnerMusic),
		disgovoice.WithGatewayCloseDiagnosticsObserver(b.logMusicVoiceGatewayCloseDiagnostics),
		disgovoice.WithLogger(newDisgoLoggerWithVoiceGatewayCloseObserver(b.configuredDiscordLogLevel(), b.logVoiceGatewayCloseDiagnosticsFromDependencyLog)),
	)
	if err != nil {
		return err
	}
	b.musicDisgoVoiceManager = manager
	return nil
}

func (b *Bot) shutdownMusicDisgoVoiceManager() {
	if b == nil {
		return
	}

	b.musicDisgoVoiceManagerMux.Lock()
	manager := b.musicDisgoVoiceManager
	b.musicDisgoVoiceManager = nil
	b.musicDisgoVoiceManagerMux.Unlock()

	if manager != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		manager.Close(ctx)
	}
}

func (b *Bot) rememberReadyMusicBotUserID(userID string) {
	if b == nil {
		return
	}
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return
	}
	b.readyMusicBotUserIDMux.Lock()
	b.readyMusicBotUserID = userID
	b.readyMusicBotUserIDMux.Unlock()
}

func (b *Bot) readyMusicBotUserIDSnapshot() string {
	if b == nil {
		return ""
	}
	b.readyMusicBotUserIDMux.RLock()
	defer b.readyMusicBotUserIDMux.RUnlock()
	return strings.TrimSpace(b.readyMusicBotUserID)
}
