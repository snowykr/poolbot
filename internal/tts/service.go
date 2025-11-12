package tts

import (
	"fmt"
	"sync"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/database"
	"poolbot/internal/logger"
)

// Service manages TTS functionality for Discord guilds
type Service struct {
	apiKey           string
	db               *database.Database
	voiceConnections map[string]*VoiceConnection // guildID -> VoiceConnection
	mu               sync.RWMutex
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
	}
}

// JoinVoiceChannel joins a voice channel in a guild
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

	// Get voice connection
	vc, exists := s.GetVoiceConnection(guildID)
	if !exists {
		return fmt.Errorf("not connected to any voice channel in guild %s", guildID)
	}

	// Get user's voice preference
	voiceID, err := s.getUserVoiceID(userID, guildID)
	if err != nil {
		logger.Warn("Failed to get user voice preference, using default: %v", err)
		voiceID = VoiceIDMap["male1"]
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

	// Collect audio from ElevenLabs
	pcmAudio, err := client.CollectAllAudio()
	if err != nil {
		return fmt.Errorf("failed to collect audio: %w", err)
	}

	if len(pcmAudio) == 0 {
		return fmt.Errorf("no audio data received from ElevenLabs")
	}

	logger.Info("Collected %d bytes of PCM audio", len(pcmAudio))

	// Stream audio to Discord
	if err := s.streamToDiscord(vc, pcmAudio); err != nil {
		return fmt.Errorf("failed to stream audio: %w", err)
	}

	return nil
}

// streamToDiscord streams PCM audio to Discord voice connection
// TODO: This currently does NOT work properly - Discord expects Opus-encoded audio
// but we're sending raw PCM. Options for fixing:
// 1. Use github.com/layeh/gopus (requires CGO)
// 2. Use ffmpeg to convert PCM -> Opus (external dependency)
// 3. Find a Pure Go Opus encoder (rare/non-existent)
// For MVP, this implementation is a placeholder.
func (s *Service) streamToDiscord(vc *VoiceConnection, pcmAudio []byte) error {
	vc.mu.Lock()
	defer vc.mu.Unlock()

	// Wait for voice connection to be ready
	if vc.VoiceConn == nil {
		return fmt.Errorf("voice connection is nil")
	}

	// Check if voice connection is ready
	if vc.VoiceConn.Ready == false {
		logger.Warn("Voice connection not ready, waiting...")
		// In production, should wait for ready signal
		return fmt.Errorf("voice connection not ready")
	}

	// Start speaking
	vc.VoiceConn.Speaking(true)
	defer vc.VoiceConn.Speaking(false)

	// TODO: Convert PCM (24kHz, 16-bit, mono) to Opus (48kHz)
	// Current implementation: Just log the audio size
	// This will NOT produce audible output in Discord
	logger.Warn("Audio format conversion not implemented - %d bytes of PCM audio received but cannot be played", len(pcmAudio))
	logger.Warn("To fix: implement PCM->Opus conversion using gopus or ffmpeg")

	// Placeholder: attempt to send raw PCM (will likely not work)
	// Discord expects Opus frames of 960 samples @ 48kHz (20ms)
	// Each frame = 960 * 2 bytes = 1920 bytes
	// Our PCM is 24kHz, so we'd need 480 samples per 20ms = 960 bytes per frame

	const frameSize = 960 // 20ms of 24kHz PCM (16-bit mono)
	for offset := 0; offset < len(pcmAudio); offset += frameSize {
		end := offset + frameSize
		if end > len(pcmAudio) {
			end = len(pcmAudio)
		}

		frame := pcmAudio[offset:end]

		// This will likely not work without Opus encoding
		// but it completes the data flow for testing
		select {
		case vc.VoiceConn.OpusSend <- frame:
			// Sent
		default:
			logger.Warn("OpusSend channel full, dropping frame")
		}
	}

	logger.Info("Attempted to stream %d PCM frames to Discord (note: Opus encoding required for actual audio)", len(pcmAudio)/frameSize)
	return nil
}

// getUserVoiceID gets the user's preferred voice ID
func (s *Service) getUserVoiceID(userID, guildID string) (string, error) {
	voice, err := s.db.GetUserVoice(userID, guildID)
	if err != nil {
		return "", err
	}

	if voice == nil {
		// Return default voice
		return VoiceIDMap["male1"], nil
	}

	voiceID, exists := VoiceIDMap[voice.Voice]
	if !exists {
		return VoiceIDMap["male1"], nil
	}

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
