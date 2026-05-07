package bot

import (
	"testing"
	"time"

	"poolbot/internal/models"
)

func TestBotGetTTSChannelConfigCachesUncachedLoads(t *testing.T) {
	b := newTestBot()
	channelID := "tts-text"
	externalBotUserID := "poolbot"
	loadCalls := 0
	b.loadTTSChannelConfigUncachedFn = func(guildID string) (*models.TTSChannel, error) {
		loadCalls++
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ConfigGeneration: 7, Enabled: true}, nil
	}

	first, err := b.getTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("first getTTSChannelConfig returned error: %v", err)
	}
	second, err := b.getTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("second getTTSChannelConfig returned error: %v", err)
	}
	if loadCalls != 1 {
		t.Fatalf("expected one uncached load, got %d", loadCalls)
	}
	if first == second {
		t.Fatal("expected cached config getter to return clones, got same pointer")
	}
	*first.ChannelID = "mutated"
	if *second.ChannelID != channelID {
		t.Fatalf("expected cached config clone to remain %q, got %q", channelID, *second.ChannelID)
	}

	b.invalidateTTSChannelConfigCache("guild-1")
	third, err := b.getTTSChannelConfig("guild-1")
	if err != nil {
		t.Fatalf("third getTTSChannelConfig returned error: %v", err)
	}
	if loadCalls != 2 {
		t.Fatalf("expected invalidation to force reload, got %d loads", loadCalls)
	}
	if third == nil || third.ChannelID == nil || *third.ChannelID != channelID {
		t.Fatalf("expected reloaded config after invalidation, got %#v", third)
	}
}

func TestBotGetTTSUserVoiceCachesUncachedLoads(t *testing.T) {
	b := newTestBot()
	loadCalls := 0
	b.loadTTSUserVoiceUncachedFn = func(guildID, userID string) (*models.TTSUserVoice, error) {
		loadCalls++
		return &models.TTSUserVoice{GuildID: guildID, UserID: userID, VoiceKey: "edge-female"}, nil
	}

	first, err := b.getTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("first getTTSUserVoice returned error: %v", err)
	}
	second, err := b.getTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("second getTTSUserVoice returned error: %v", err)
	}
	if loadCalls != 1 {
		t.Fatalf("expected one uncached load, got %d", loadCalls)
	}
	if first == second {
		t.Fatal("expected cached voice getter to return clones, got same pointer")
	}
	first.VoiceKey = "mutated"
	if second.VoiceKey != "edge-female" {
		t.Fatalf("expected cached voice clone to remain edge-female, got %q", second.VoiceKey)
	}

	b.invalidateTTSUserVoiceCache("guild-1", "user-1")
	third, err := b.getTTSUserVoice("guild-1", "user-1")
	if err != nil {
		t.Fatalf("third getTTSUserVoice returned error: %v", err)
	}
	if loadCalls != 2 {
		t.Fatalf("expected invalidation to force voice reload, got %d loads", loadCalls)
	}
	if third == nil || third.VoiceKey != "edge-female" {
		t.Fatalf("expected reloaded voice after invalidation, got %#v", third)
	}
}

func TestTTSConfigCacheBoundsAndExpiry(t *testing.T) {
	base := time.Unix(1700000000, 0)
	cache := newTTSChannelConfigCache()
	cache.ttl = time.Second
	cache.maxEntries = 1
	cache.now = func() time.Time { return base }
	channelID := "tts-text"
	cache.set("guild-1", &models.TTSChannel{GuildID: "guild-1", ChannelID: &channelID, ConfigGeneration: 1, Enabled: true})
	cache.set("guild-2", &models.TTSChannel{GuildID: "guild-2", ChannelID: &channelID, ConfigGeneration: 2, Enabled: true})

	if _, hit, _ := cache.get("guild-1"); hit {
		t.Fatal("expected oldest config cache entry to be evicted when over cap")
	}
	if got, hit, found := cache.get("guild-2"); !hit || !found || got == nil {
		t.Fatalf("expected newest config cache entry to remain, got %#v hit=%t found=%t", got, hit, found)
	}

	cache.now = func() time.Time { return base.Add(2 * time.Second) }
	if _, hit, _ := cache.get("guild-2"); hit {
		t.Fatal("expected expired config cache entry to be purged")
	}

	cache.set("guild-3", nil)
	if got, hit, found := cache.get("guild-3"); !hit || found || got != nil {
		t.Fatalf("expected negative config cache hit, got %#v hit=%t found=%t", got, hit, found)
	}
}

func TestTTSVoiceCacheBoundsAndExpiry(t *testing.T) {
	base := time.Unix(1700000000, 0)
	cache := newTTSUserVoiceCache()
	cache.ttl = time.Second
	cache.maxEntries = 1
	cache.now = func() time.Time { return base }
	cache.set("guild-1", "user-1", &models.TTSUserVoice{GuildID: "guild-1", UserID: "user-1", VoiceKey: "edge-female"})
	cache.set("guild-1", "user-2", &models.TTSUserVoice{GuildID: "guild-1", UserID: "user-2", VoiceKey: "edge-male"})

	if _, hit, _ := cache.get("guild-1", "user-1"); hit {
		t.Fatal("expected oldest voice cache entry to be evicted when over cap")
	}
	if got, hit, found := cache.get("guild-1", "user-2"); !hit || !found || got == nil {
		t.Fatalf("expected newest voice cache entry to remain, got %#v hit=%t found=%t", got, hit, found)
	}

	cache.now = func() time.Time { return base.Add(2 * time.Second) }
	if _, hit, _ := cache.get("guild-1", "user-2"); hit {
		t.Fatal("expected expired voice cache entry to be purged")
	}

	cache.set("guild-1", "user-3", nil)
	if got, hit, found := cache.get("guild-1", "user-3"); !hit || found || got != nil {
		t.Fatalf("expected negative voice cache hit, got %#v hit=%t found=%t", got, hit, found)
	}
}

func TestTTSConfigCacheInvalidationAfterConfigWrites(t *testing.T) {
	b := newTestBot()
	channelID := "tts-text"
	externalBotUserID := "poolbot"
	b.getTTSChannelConfigFn = func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ConfigGeneration: 1, Enabled: true}, nil
	}
	b.ttsChannelConfigCache.set("guild-1", &models.TTSChannel{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ConfigGeneration: 1, Enabled: true})
	b.replaceTTSChannelConfigFn = func(config *models.TTSChannelConfig) error { return nil }
	b.upsertTTSChannelIDFn = func(guildID, channelID string) error { return nil }
	b.upsertTTSExternalBotUserIDFn = func(guildID, userID string) error { return nil }
	b.upsertTTSChatRoleIDFn = func(guildID, roleID string) error { return nil }

	if err := b.replaceTTSChannelConfigFn(&models.TTSChannelConfig{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, Enabled: true}); err != nil {
		t.Fatalf("replaceTTSChannelConfigFn returned error: %v", err)
	}
	b.invalidateTTSChannelConfigCache("guild-1")
	if _, hit, _ := b.ttsChannelConfigCache.get("guild-1"); hit {
		t.Fatal("expected replaceTTSChannelConfig to invalidate cached config")
	}

	b.ttsChannelConfigCache.set("guild-1", &models.TTSChannel{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ConfigGeneration: 1, Enabled: true})
	if err := b.upsertTTSChannelID("guild-1", channelID); err != nil {
		t.Fatalf("upsertTTSChannelID returned error: %v", err)
	}
	if _, hit, _ := b.ttsChannelConfigCache.get("guild-1"); hit {
		t.Fatal("expected upsertTTSChannelID to invalidate cached config")
	}

	b.ttsChannelConfigCache.set("guild-1", &models.TTSChannel{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ConfigGeneration: 1, Enabled: true})
	if err := b.upsertTTSExternalBotUserID("guild-1", externalBotUserID); err != nil {
		t.Fatalf("upsertTTSExternalBotUserID returned error: %v", err)
	}
	if _, hit, _ := b.ttsChannelConfigCache.get("guild-1"); hit {
		t.Fatal("expected upsertTTSExternalBotUserID to invalidate cached config")
	}

	b.ttsChannelConfigCache.set("guild-1", &models.TTSChannel{GuildID: "guild-1", ChannelID: &channelID, ExternalBotUserID: &externalBotUserID, ConfigGeneration: 1, Enabled: true})
	if err := b.upsertTTSChatRoleID("guild-1", "role-1"); err != nil {
		t.Fatalf("upsertTTSChatRoleID returned error: %v", err)
	}
	if _, hit, _ := b.ttsChannelConfigCache.get("guild-1"); hit {
		t.Fatal("expected upsertTTSChatRoleID to invalidate cached config")
	}
}

func TestTTSUserVoiceCacheInvalidationAfterVoiceWrites(t *testing.T) {
	b := newTestBot()
	b.ttsUserVoiceCache.set("guild-1", "user-1", &models.TTSUserVoice{GuildID: "guild-1", UserID: "user-1", VoiceKey: "edge-female"})
	b.upsertTTSUserVoiceFn = func(guildID, userID, voiceKey string) error { return nil }
	b.deleteTTSUserVoiceFn = func(guildID, userID string) error { return nil }

	if err := b.upsertTTSUserVoice("guild-1", "user-1", "edge-male"); err != nil {
		t.Fatalf("upsertTTSUserVoice returned error: %v", err)
	}
	if _, hit, _ := b.ttsUserVoiceCache.get("guild-1", "user-1"); hit {
		t.Fatal("expected upsertTTSUserVoice to invalidate cached voice")
	}

	b.ttsUserVoiceCache.set("guild-1", "user-1", &models.TTSUserVoice{GuildID: "guild-1", UserID: "user-1", VoiceKey: "edge-female"})
	if err := b.deleteTTSUserVoiceFn("guild-1", "user-1"); err != nil {
		t.Fatalf("deleteTTSUserVoiceFn returned error: %v", err)
	}
	b.invalidateTTSUserVoiceCache("guild-1", "user-1")
	if _, hit, _ := b.ttsUserVoiceCache.get("guild-1", "user-1"); hit {
		t.Fatal("expected deleteTTSUserVoice to invalidate cached voice")
	}
}

func TestTTSPlaybackRevalidationForcedRefreshOnce(t *testing.T) {
	b := newTestBot()
	session := &discordSession{State: newDiscordState()}
	session.State.User = &discordUser{ID: "poolbot", Username: "PoolBot"}
	bindTestDiscordSession(b, session)
	if err := session.State.GuildAdd(&discordGuild{ID: "guild-1", VoiceStates: []*discordVoiceState{{UserID: "author-1", ChannelID: "voice-1"}}}); err != nil {
		t.Fatalf("GuildAdd returned error: %v", err)
	}
	b.currentTTSTargetVoiceChannelIDFn = func(guildID string) string { return "voice-1" }
	b.getCachedChannelFn = func(channelID string) (*discordChannel, error) {
		return &discordChannel{ID: channelID, GuildID: "guild-1", Type: discordChannelTypeGuildVoice}, nil
	}
	staleBot := "poolbot"
	b.ttsChannelConfigCache.set("guild-1", &models.TTSChannel{GuildID: "guild-1", ExternalBotUserID: &staleBot, ConfigGeneration: 1, Enabled: true})
	loadCalls := 0
	b.loadTTSChannelConfigUncachedFn = func(guildID string) (*models.TTSChannel, error) {
		loadCalls++
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &staleBot, ConfigGeneration: 2, Enabled: true}, nil
	}

	job := &ttsIngressJob{GuildID: "guild-1", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", ConfigGeneration: 2}
	if err := b.revalidateTTSPlaybackJob(job); err != nil {
		t.Fatalf("revalidateTTSPlaybackJob returned error: %v", err)
	}
	if loadCalls != 1 {
		t.Fatalf("expected one forced refresh, got %d", loadCalls)
	}
	if job.ConfigLookupSource != "cache_refresh" {
		t.Fatalf("expected cache_refresh lookup source after forced refresh, got %q", job.ConfigLookupSource)
	}
	if err := b.revalidateTTSPlaybackJob(job); err != nil {
		t.Fatalf("second revalidateTTSPlaybackJob returned error: %v", err)
	}
	if loadCalls != 1 {
		t.Fatalf("expected cached refreshed config on second revalidation, got %d loads", loadCalls)
	}
	if job.ConfigLookupSource != "cache_hit" {
		t.Fatalf("expected cache_hit lookup source after cached revalidation, got %q", job.ConfigLookupSource)
	}
}

func TestTTSChannelConfigLookupSourceClassification(t *testing.T) {
	b := newTestBot()
	selectedBotUserID := "poolbot"
	loadCalls := 0
	b.loadTTSChannelConfigUncachedFn = func(guildID string) (*models.TTSChannel, error) {
		loadCalls++
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 7, Enabled: true}, nil
	}

	config, source, err := b.getTTSChannelConfigForRevalidation("guild-1", 7)
	if err != nil {
		t.Fatalf("db_fallback revalidation returned error: %v", err)
	}
	if source != "db_fallback" {
		t.Fatalf("expected db_fallback on cache miss, got %q", source)
	}
	if config == nil || config.ConfigGeneration != 7 {
		t.Fatalf("expected loaded config generation 7, got %#v", config)
	}

	_, source, err = b.getTTSChannelConfigForRevalidation("guild-1", 7)
	if err != nil {
		t.Fatalf("cache_hit revalidation returned error: %v", err)
	}
	if source != "cache_hit" {
		t.Fatalf("expected cache_hit after cached match, got %q", source)
	}

	selectedBotUserID = "external-bot"
	config, source, err = b.getTTSChannelConfigForRevalidation("guild-1", 8)
	if err != nil {
		t.Fatalf("cache_refresh revalidation returned error: %v", err)
	}
	if source != "cache_refresh" {
		t.Fatalf("expected cache_refresh after generation mismatch, got %q", source)
	}
	if loadCalls != 2 {
		t.Fatalf("expected exactly two uncached loads across miss+refresh, got %d", loadCalls)
	}
	if config == nil || config.ConfigGeneration != 7 {
		t.Fatalf("expected refreshed config to be returned, got %#v", config)
	}
}
