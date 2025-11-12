package tts

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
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

	// Stream audio to Discord
	if err := s.streamToDiscord(vc, client); err != nil {
		return fmt.Errorf("failed to stream audio: %w", err)
	}

	return nil
}

// streamToDiscord streams audio from ElevenLabs to Discord voice connection
func (s *Service) streamToDiscord(vc *VoiceConnection, client *ElevenLabsClient) error {
	vc.mu.Lock()
	defer vc.mu.Unlock()

	// Wait for voice connection to be ready
	if vc.VoiceConn == nil {
		return fmt.Errorf("voice connection is nil")
	}

	// Start speaking
	vc.VoiceConn.Speaking(true)
	defer vc.VoiceConn.Speaking(false)

	// Create a buffer to accumulate audio data
	audioBuffer := new(bytes.Buffer)

	// Read audio from ElevenLabs
	for {
		audioData, isFinal, err := client.ReadAudio()
		if err != nil {
			if err == io.EOF {
				break
			}
			return fmt.Errorf("failed to read audio: %w", err)
		}

		if isFinal {
			logger.Debug("Received final audio chunk")
			break
		}

		if len(audioData) > 0 {
			// Decode base64 audio
			decoded, err := base64.StdEncoding.DecodeString(string(audioData))
			if err != nil {
				logger.Warn("Failed to decode audio: %v", err)
				continue
			}

			audioBuffer.Write(decoded)

			// Send to Discord in chunks
			// ElevenLabs returns MP3, but Discord expects Opus or PCM
			// For MVP, we'll send raw data - in production you'd need to convert to Opus
			// This is a simplified version that may need audio format conversion
			if audioBuffer.Len() > 3840 { // Discord Opus frame size
				chunk := make([]byte, 3840)
				n, _ := audioBuffer.Read(chunk)
				if n > 0 {
					vc.VoiceConn.OpusSend <- chunk[:n]
				}
			}
		}
	}

	// Send remaining audio
	if audioBuffer.Len() > 0 {
		remaining := audioBuffer.Bytes()
		vc.VoiceConn.OpusSend <- remaining
	}

	logger.Info("Finished streaming audio to Discord")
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
