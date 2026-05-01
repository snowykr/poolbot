package bot

import (
	"strings"
	"sync"
	"time"

	"poolbot/internal/models"
)

const (
	ttsChannelConfigCacheTTL        = 5 * time.Second
	ttsChannelConfigCacheMaxEntries = 256
	ttsUserVoiceCacheTTL            = 30 * time.Second
	ttsUserVoiceCacheMaxEntries     = 2048
)

// These caches optimize hot-path DB lookups only for this process.
// Freshness is guaranteed for local writes that invalidate through the bot-layer
// wrappers; out-of-process database mutations are only observed after TTL expiry
// or an explicit forced refresh.

type ttsChannelConfigCacheEntry struct {
	value     *models.TTSChannel
	found     bool
	expiresAt time.Time
	seq       uint64
}

type ttsChannelConfigCache struct {
	mu          sync.Mutex
	entries     map[string]ttsChannelConfigCacheEntry
	ttl         time.Duration
	maxEntries  int
	now         func() time.Time
	sequenceNum uint64
}

type ttsUserVoiceCacheEntry struct {
	value     *models.TTSUserVoice
	found     bool
	expiresAt time.Time
	seq       uint64
}

type ttsUserVoiceCache struct {
	mu          sync.Mutex
	entries     map[string]ttsUserVoiceCacheEntry
	ttl         time.Duration
	maxEntries  int
	now         func() time.Time
	sequenceNum uint64
}

func newTTSChannelConfigCache() *ttsChannelConfigCache {
	return &ttsChannelConfigCache{
		entries:    make(map[string]ttsChannelConfigCacheEntry),
		ttl:        ttsChannelConfigCacheTTL,
		maxEntries: ttsChannelConfigCacheMaxEntries,
		now:        time.Now,
	}
}

func newTTSUserVoiceCache() *ttsUserVoiceCache {
	return &ttsUserVoiceCache{
		entries:    make(map[string]ttsUserVoiceCacheEntry),
		ttl:        ttsUserVoiceCacheTTL,
		maxEntries: ttsUserVoiceCacheMaxEntries,
		now:        time.Now,
	}
}

func (c *ttsChannelConfigCache) get(guildID string) (*models.TTSChannel, bool, bool) {
	if c == nil {
		return nil, false, false
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return nil, false, false
	}
	now := c.currentTime()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.purgeExpiredLocked(now)
	entry, ok := c.entries[guildID]
	if !ok {
		return nil, false, false
	}
	if !entry.found {
		return nil, true, false
	}
	return cloneTTSChannel(entry.value), true, true
}

func (c *ttsChannelConfigCache) set(guildID string, value *models.TTSChannel) {
	if c == nil {
		return
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}
	now := c.currentTime()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.purgeExpiredLocked(now)
	c.sequenceNum++
	c.entries[guildID] = ttsChannelConfigCacheEntry{
		value:     cloneTTSChannel(value),
		found:     value != nil,
		expiresAt: now.Add(c.ttl),
		seq:       c.sequenceNum,
	}
	c.evictOverflowLocked()
}

func (c *ttsChannelConfigCache) invalidate(guildID string) {
	if c == nil {
		return
	}
	guildID = strings.TrimSpace(guildID)
	if guildID == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, guildID)
}

func (c *ttsChannelConfigCache) currentTime() time.Time {
	if c != nil && c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *ttsChannelConfigCache) purgeExpiredLocked(now time.Time) {
	for key, entry := range c.entries {
		if !entry.expiresAt.IsZero() && !entry.expiresAt.After(now) {
			delete(c.entries, key)
		}
	}
}

func (c *ttsChannelConfigCache) evictOverflowLocked() {
	if c.maxEntries <= 0 {
		c.entries = map[string]ttsChannelConfigCacheEntry{}
		return
	}
	for len(c.entries) > c.maxEntries {
		oldestKey := ""
		var oldestSeq uint64
		for key, entry := range c.entries {
			if oldestKey == "" || entry.seq < oldestSeq {
				oldestKey = key
				oldestSeq = entry.seq
			}
		}
		if oldestKey == "" {
			return
		}
		delete(c.entries, oldestKey)
	}
}

func ttsUserVoiceCacheKey(guildID, userID string) string {
	return strings.TrimSpace(guildID) + "\x00" + strings.TrimSpace(userID)
}

func (c *ttsUserVoiceCache) get(guildID, userID string) (*models.TTSUserVoice, bool, bool) {
	if c == nil {
		return nil, false, false
	}
	key := ttsUserVoiceCacheKey(guildID, userID)
	if key == "\x00" {
		return nil, false, false
	}
	now := c.currentTime()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.purgeExpiredLocked(now)
	entry, ok := c.entries[key]
	if !ok {
		return nil, false, false
	}
	if !entry.found {
		return nil, true, false
	}
	return cloneTTSUserVoice(entry.value), true, true
}

func (c *ttsUserVoiceCache) set(guildID, userID string, value *models.TTSUserVoice) {
	if c == nil {
		return
	}
	key := ttsUserVoiceCacheKey(guildID, userID)
	if key == "\x00" {
		return
	}
	now := c.currentTime()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.purgeExpiredLocked(now)
	c.sequenceNum++
	c.entries[key] = ttsUserVoiceCacheEntry{
		value:     cloneTTSUserVoice(value),
		found:     value != nil,
		expiresAt: now.Add(c.ttl),
		seq:       c.sequenceNum,
	}
	c.evictOverflowLocked()
}

func (c *ttsUserVoiceCache) invalidate(guildID, userID string) {
	if c == nil {
		return
	}
	key := ttsUserVoiceCacheKey(guildID, userID)
	if key == "\x00" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, key)
}

func (c *ttsUserVoiceCache) currentTime() time.Time {
	if c != nil && c.now != nil {
		return c.now()
	}
	return time.Now()
}

func (c *ttsUserVoiceCache) purgeExpiredLocked(now time.Time) {
	for key, entry := range c.entries {
		if !entry.expiresAt.IsZero() && !entry.expiresAt.After(now) {
			delete(c.entries, key)
		}
	}
}

func (c *ttsUserVoiceCache) evictOverflowLocked() {
	if c.maxEntries <= 0 {
		c.entries = map[string]ttsUserVoiceCacheEntry{}
		return
	}
	for len(c.entries) > c.maxEntries {
		oldestKey := ""
		var oldestSeq uint64
		for key, entry := range c.entries {
			if oldestKey == "" || entry.seq < oldestSeq {
				oldestKey = key
				oldestSeq = entry.seq
			}
		}
		if oldestKey == "" {
			return
		}
		delete(c.entries, oldestKey)
	}
}

func cloneOptionalString(value *string) *string {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}

func cloneTTSChannel(value *models.TTSChannel) *models.TTSChannel {
	if value == nil {
		return nil
	}
	copyValue := *value
	copyValue.ChannelID = cloneOptionalString(value.ChannelID)
	copyValue.ExternalBotUserID = cloneOptionalString(value.ExternalBotUserID)
	copyValue.ChatRoleID = cloneOptionalString(value.ChatRoleID)
	return &copyValue
}

func cloneTTSUserVoice(value *models.TTSUserVoice) *models.TTSUserVoice {
	if value == nil {
		return nil
	}
	copyValue := *value
	return &copyValue
}
