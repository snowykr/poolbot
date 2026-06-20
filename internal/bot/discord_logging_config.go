package bot

func (b *Bot) configuredDiscordLogLevel() string {
	if b == nil || b.config == nil {
		return ""
	}
	return b.config.DiscordLogLevel
}
