// Package tts provides Text-to-Speech functionality for Discord guilds using ElevenLabs.
//
// CRITICAL LIMITATION (2025-11-12):
// discordgo는 Discord가 요구하는 최신 암호화 모드(aead_aes256_gcm_rtpsize,
// aead_xchacha20_poly1305_rtpsize)를 지원하지 않아 음성 기능이 작동하지 않거나
// 불안정한 상태입니다.
//
// 이 문제는 아직 해결되지 않았다. 해결된 공식 배포가 나오면 해결할 예정이다.
//
// Error: websocket: close 4016: Unknown encryption mode
// Cause: discordgo v0.29.0 uses deprecated xsalsa20_poly1305 encryption mode
// Impact: Voice connections fail with 100% failure rate
// Status: Waiting for official discordgo fix (see docs/voice-encryption-issue-resolution.md)
package tts

import (
	"fmt"
	"sync"
	"time"

	"poolbot/internal/database"
	"poolbot/internal/logger"

	"github.com/bwmarrin/discordgo"
	"golang.org/x/time/rate"
)

// Service manages TTS functionality for Discord guilds
type Service struct {
	apiKey           string
	db               *database.Database
	voiceConnections map[string]*VoiceConnection // guildID -> VoiceConnection
	rateLimiters     map[string]*rate.Limiter    // userID -> rate limiter
	voiceCache       map[string]cacheEntry       // userID:guildID -> voiceID cache
	mu               sync.RWMutex
}

// cacheEntry represents a cached voice preference with expiry
type cacheEntry struct {
	voiceID   string
	expiresAt time.Time
}

// VoiceConnection represents an active voice connection in a guild
type VoiceConnection struct {
	GuildID   string
	ChannelID string
	VoiceConn *discordgo.VoiceConnection
	mu        sync.Mutex
}

// NewService creates a new TTS service
func NewService(apiKey string, db *database.Database) *Service {
	if apiKey == "" {
		logger.Warn("ElevenLabs API key is not set - TTS functionality will be disabled")
	} else {
		// Mask API key in logs (show only first and last 4 characters)
		masked := apiKey
		if len(apiKey) > 8 {
			masked = apiKey[:4] + "..." + apiKey[len(apiKey)-4:]
		}
		logger.Info("TTS service initialized with API key: %s", masked)
	}

	return &Service{
		apiKey:           apiKey,
		db:               db,
		voiceConnections: make(map[string]*VoiceConnection),
		rateLimiters:     make(map[string]*rate.Limiter),
		voiceCache:       make(map[string]cacheEntry),
	}
}

// JoinVoiceChannel joins a voice channel in a guild
//
// WARNING: This function currently fails due to Discord encryption mode incompatibility.
// Discord returns error 4016 (Unknown encryption mode) because discordgo v0.29.0 uses
// deprecated xsalsa20_poly1305 instead of required aead_xchacha20_poly1305_rtpsize.
// Voice connection will enter reconnection loop and timeout after 5 seconds.
func (s *Service) JoinVoiceChannel(session *discordgo.Session, guildID, channelID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Check if already connected
	if vc, exists := s.voiceConnections[guildID]; exists {
		if vc.ChannelID == channelID {
			logger.Info("Already connected to voice channel %s in guild %s", channelID, guildID)
			return nil
		}
		// Leave current channel
		if err := vc.VoiceConn.Disconnect(); err != nil {
			logger.Warn("Failed to disconnect from previous voice channel: %v", err)
		}
		delete(s.voiceConnections, guildID)
	}

	// Join the voice channel
	voiceConn, err := session.ChannelVoiceJoin(guildID, channelID, false, true)
	if err != nil {
		return fmt.Errorf("failed to join voice channel: %w", err)
	}

	s.voiceConnections[guildID] = &VoiceConnection{
		GuildID:   guildID,
		ChannelID: channelID,
		VoiceConn: voiceConn,
	}

	logger.Info("Joined voice channel %s in guild %s", channelID, guildID)
	return nil
}

// LeaveVoiceChannel leaves the voice channel in a guild
func (s *Service) LeaveVoiceChannel(guildID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	vc, exists := s.voiceConnections[guildID]
	if !exists {
		return fmt.Errorf("not connected to any voice channel in guild %s", guildID)
	}

	if err := vc.VoiceConn.Disconnect(); err != nil {
		return fmt.Errorf("failed to disconnect: %w", err)
	}

	delete(s.voiceConnections, guildID)
	logger.Info("Left voice channel in guild %s", guildID)
	return nil
}

// GetVoiceConnection returns the voice connection for a guild
func (s *Service) GetVoiceConnection(guildID string) (*VoiceConnection, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	vc, exists := s.voiceConnections[guildID]
	return vc, exists
}

// SynthesizeSpeech synthesizes speech from text and plays it in the voice channel
func (s *Service) SynthesizeSpeech(guildID, userID, text string) error {
	// Check if API key is configured
	if s.apiKey == "" {
		return fmt.Errorf("ElevenLabs API key is not configured")
	}

	// Check rate limit
	if err := s.checkRateLimit(userID); err != nil {
		return fmt.Errorf("rate limit exceeded: %w", err)
	}

	// Get voice connection
	vc, exists := s.GetVoiceConnection(guildID)
	if !exists {
		return fmt.Errorf("not connected to any voice channel in guild %s", guildID)
	}

	// Wait for voice connection to be ready
	if err := s.waitForReady(vc, 5*time.Second); err != nil {
		return fmt.Errorf("voice connection not ready: %w", err)
	}

	// Get user's voice preference (with caching)
	voiceID, err := s.getUserVoiceID(userID, guildID)
	if err != nil {
		logger.Warn("Failed to get user voice preference, using default: %v", err)
		voiceID = VoiceIDMap["male1"] // TODO: 음성 ID가 존재하지 않는 경우에 대한 예외처리 또는 사전 해결 필요
	}

	// Create ElevenLabs client
	client, err := NewElevenLabsClient(s.apiKey, voiceID)
	if err != nil {
		return fmt.Errorf("failed to create ElevenLabs client: %w", err)
	}
	defer client.Close()

	// Connect to ElevenLabs
	if err := client.Connect(); err != nil {
		return fmt.Errorf("failed to connect to ElevenLabs: %w", err)
	}

	// Send text
	if err := client.SendText(text); err != nil {
		return fmt.Errorf("failed to send text: %w", err)
	}

	// Send EOS
	if err := client.SendEOS(); err != nil {
		return fmt.Errorf("failed to send EOS: %w", err)
	}

	// Collect Opus audio frames from ElevenLabs
	opusFrames, err := client.CollectAllAudio()
	if err != nil {
		return fmt.Errorf("failed to collect audio: %w", err)
	}

	if len(opusFrames) == 0 {
		return fmt.Errorf("no audio data received from ElevenLabs")
	}

	logger.Info("Collected %d Opus frames from ElevenLabs", len(opusFrames))

	// Stream Opus frames to Discord
	if err := s.streamToDiscord(vc, opusFrames); err != nil {
		return fmt.Errorf("failed to stream audio: %w", err)
	}

	return nil
}

// waitForReady waits for voice connection to be ready with timeout
func (s *Service) waitForReady(vc *VoiceConnection, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if vc.VoiceConn != nil && vc.VoiceConn.Ready {
			logger.Debug("Voice connection ready")
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}

	return fmt.Errorf("voice connection ready timeout after %v", timeout)
}

// checkRateLimit checks if user has exceeded rate limit
// Rate limit: 3 messages per 10 seconds per user
// TODO: find out some better ways to control rate limits
func (s *Service) checkRateLimit(userID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	limiter, exists := s.rateLimiters[userID]
	if !exists {
		// Create new rate limiter: 3 messages per 10 seconds (burst of 3)
		limiter = rate.NewLimiter(rate.Every(10*time.Second/3), 3)
		s.rateLimiters[userID] = limiter
	}

	if !limiter.Allow() {
		return fmt.Errorf("user %s exceeded rate limit (3 messages per 10 seconds)", userID)
	}

	return nil
}

// streamToDiscord streams Opus audio frames to Discord voice connection
// ElevenLabs provides Opus directly.
func (s *Service) streamToDiscord(vc *VoiceConnection, opusFrames [][]byte) error {
	vc.mu.Lock()
	defer vc.mu.Unlock()

	// Validate voice connection
	if vc.VoiceConn == nil {
		return fmt.Errorf("voice connection is nil")
	}

	// Double-check ready state (should already be ready from waitForReady)
	if !vc.VoiceConn.Ready {
		return fmt.Errorf("voice connection not ready")
	}

	// Start speaking
	vc.VoiceConn.Speaking(true)
	defer vc.VoiceConn.Speaking(false)

	logger.Info("Streaming %d Opus frames to Discord (48kHz, 64kbps)", len(opusFrames))

	// Send Opus frames to Discord at proper rate
	// Opus frames are typically 20ms each
	frameDuration := 20 * time.Millisecond
	ticker := time.NewTicker(frameDuration)
	defer ticker.Stop()

	sentFrames := 0
	droppedFrames := 0

	for i, frame := range opusFrames {
		if len(frame) == 0 {
			continue
		}

		// Wait for next frame time (rate limiting)
		if i > 0 {
			<-ticker.C
		}

		// Blocking send with timeout
		select {
		case vc.VoiceConn.OpusSend <- frame:
			sentFrames++
		case <-time.After(100 * time.Millisecond):
			// Frame send timeout - skip frame
			droppedFrames++
			logger.Warn("Frame send timeout, dropping frame %d", i)
		}
	}

	logger.Info("Finished streaming audio to Discord: %d frames sent, %d frames dropped", sentFrames, droppedFrames)

	if droppedFrames > 0 {
		logger.Warn("Audio quality may be degraded due to %d dropped frames", droppedFrames)
	}

	return nil
}

// getUserVoiceID gets the user's preferred voice ID (with caching)
func (s *Service) getUserVoiceID(userID, guildID string) (string, error) {
	cacheKey := userID + ":" + guildID

	// Check cache first
	s.mu.RLock()
	entry, exists := s.voiceCache[cacheKey]
	s.mu.RUnlock()

	if exists && time.Now().Before(entry.expiresAt) {
		// Cache hit
		logger.Debug("Voice preference cache hit for user %s", userID)
		return entry.voiceID, nil
	}

	// Cache miss or expired - query database
	voice, err := s.db.GetUserVoice(userID, guildID)
	if err != nil {
		return "", err
	}

	voiceID := VoiceIDMap["male1"] // default
	if voice != nil {
		if id, exists := VoiceIDMap[voice.Voice]; exists { // TODO: 음성 ID가 존재하지 않는 경우에 대한 예외처리 또는 사전 해결 필요
			voiceID = id
		}
	}

	// Update cache (5 minute TTL)
	s.mu.Lock()
	s.voiceCache[cacheKey] = cacheEntry{
		voiceID:   voiceID,
		expiresAt: time.Now().Add(5 * time.Minute),
	}
	s.mu.Unlock()

	logger.Debug("Voice preference cached for user %s: %s", userID, voiceID)
	return voiceID, nil
}

// IsChannelEnabled checks if TTS is enabled for a channel
func (s *Service) IsChannelEnabled(guildID, channelID string) (bool, error) {
	config, err := s.db.GetTTSChannel(guildID, channelID)
	if err != nil {
		return false, err
	}

	if config == nil {
		return false, nil
	}

	return config.Enabled, nil
}

// Close closes all voice connections
func (s *Service) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for guildID, vc := range s.voiceConnections {
		if err := vc.VoiceConn.Disconnect(); err != nil {
			logger.Error("Failed to disconnect from voice channel in guild %s: %v", guildID, err)
		}
	}

	s.voiceConnections = make(map[string]*VoiceConnection)
	logger.Info("Closed all TTS voice connections")
}
