package tts

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/gorilla/websocket"
	"poolbot/internal/logger"
)

// ElevenLabs voice IDs mapping
var VoiceIDMap = map[string]string{
	"male1":   "pNInz6obpgDQGcFmaJgB", // Adam
	"male2":   "VR6AewLTigWG4xSOukaG", // Arnold
	"female1": "EXAVITQu4vr4xnSDxMaL", // Bella
	"female2": "21m00Tcm4TlvDq8ikWAM", // Rachel
}

// ElevenLabsClient represents a websocket client for ElevenLabs TTS API
type ElevenLabsClient struct {
	apiKey  string
	voiceID string
	conn    *websocket.Conn
	mu      sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
}

// ElevenLabsRequest represents the text input message format
type ElevenLabsRequest struct {
	Text           string `json:"text"`
	VoiceSettings  *VoiceSettings `json:"voice_settings,omitempty"`
	GenerationConfig *GenerationConfig `json:"generation_config,omitempty"`
}

// VoiceSettings represents voice configuration
type VoiceSettings struct {
	Stability       float64 `json:"stability"`
	SimilarityBoost float64 `json:"similarity_boost"`
}

// GenerationConfig represents generation configuration
type GenerationConfig struct {
	ChunkLengthSchedule []int `json:"chunk_length_schedule"`
}

// ElevenLabsResponse represents the response format
type ElevenLabsResponse struct {
	Audio          string `json:"audio,omitempty"`
	IsFinal        bool   `json:"isFinal,omitempty"`
	NormalizedAlignment *struct{} `json:"normalizedAlignment,omitempty"`
}

// NewElevenLabsClient creates a new ElevenLabs websocket client
func NewElevenLabsClient(apiKey, voiceID string) (*ElevenLabsClient, error) {
	if apiKey == "" {
		return nil, fmt.Errorf("ElevenLabs API key is required")
	}

	ctx, cancel := context.WithCancel(context.Background())

	client := &ElevenLabsClient{
		apiKey:  apiKey,
		voiceID: voiceID,
		ctx:     ctx,
		cancel:  cancel,
	}

	return client, nil
}

// Connect establishes websocket connection to ElevenLabs
func (c *ElevenLabsClient) Connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn != nil {
		return fmt.Errorf("already connected")
	}

	url := fmt.Sprintf("wss://api.elevenlabs.io/v1/text-to-speech/%s/stream-input?model_id=eleven_multilingual_v2", c.voiceID)

	header := make(map[string][]string)
	header["xi-api-key"] = []string{c.apiKey}

	dialer := websocket.DefaultDialer
	conn, _, err := dialer.Dial(url, header)
	if err != nil {
		return fmt.Errorf("failed to connect to ElevenLabs: %w", err)
	}

	c.conn = conn
	logger.Info("Connected to ElevenLabs TTS websocket")

	// Send initial configuration
	config := map[string]interface{}{
		"text": " ",
		"voice_settings": map[string]interface{}{
			"stability":        0.5,
			"similarity_boost": 0.8,
		},
		"generation_config": map[string]interface{}{
			"chunk_length_schedule": []int{120, 160, 250, 290},
		},
	}

	if err := c.conn.WriteJSON(config); err != nil {
		c.conn.Close()
		c.conn = nil
		return fmt.Errorf("failed to send initial config: %w", err)
	}

	return nil
}

// SendText sends text to be converted to speech
func (c *ElevenLabsClient) SendText(text string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn == nil {
		return fmt.Errorf("not connected")
	}

	req := map[string]interface{}{
		"text": text,
		"try_trigger_generation": true,
	}

	if err := c.conn.WriteJSON(req); err != nil {
		return fmt.Errorf("failed to send text: %w", err)
	}

	logger.Debug("Sent text to ElevenLabs: %s", text)
	return nil
}

// SendEOS sends end-of-stream signal
func (c *ElevenLabsClient) SendEOS() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn == nil {
		return fmt.Errorf("not connected")
	}

	eos := map[string]interface{}{
		"text": "",
	}

	if err := c.conn.WriteJSON(eos); err != nil {
		return fmt.Errorf("failed to send EOS: %w", err)
	}

	logger.Debug("Sent EOS to ElevenLabs")
	return nil
}

// ReadAudio reads audio data from the websocket
// Returns audio bytes, isFinal flag, and error
func (c *ElevenLabsClient) ReadAudio() ([]byte, bool, error) {
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()

	if conn == nil {
		return nil, false, fmt.Errorf("not connected")
	}

	_, message, err := conn.ReadMessage()
	if err != nil {
		if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
			logger.Error("Websocket error: %v", err)
		}
		return nil, false, err
	}

	var response ElevenLabsResponse
	if err := json.Unmarshal(message, &response); err != nil {
		return nil, false, fmt.Errorf("failed to parse response: %w", err)
	}

	// Check if this is the final message
	if response.IsFinal {
		logger.Debug("Received final message from ElevenLabs")
		return nil, true, nil
	}

	// Decode base64 audio data
	if response.Audio == "" {
		return nil, false, nil
	}

	// Audio is base64 encoded
	audioData := []byte(response.Audio)

	return audioData, false, nil
}

// StreamAudio streams audio data to the provided writer
func (c *ElevenLabsClient) StreamAudio(w io.Writer) error {
	for {
		select {
		case <-c.ctx.Done():
			return c.ctx.Err()
		default:
			audioData, isFinal, err := c.ReadAudio()
			if err != nil {
				if err == io.EOF {
					return nil
				}
				return err
			}

			if isFinal {
				logger.Debug("Audio stream completed")
				return nil
			}

			if len(audioData) > 0 {
				// Decode base64
				decoded := make([]byte, len(audioData)*3/4)
				n, err := io.ReadFull(bytes.NewReader(audioData), decoded)
				if err != nil && err != io.ErrUnexpectedEOF {
					logger.Warn("Failed to decode audio data: %v", err)
					continue
				}

				if _, err := w.Write(decoded[:n]); err != nil {
					return fmt.Errorf("failed to write audio: %w", err)
				}
			}
		}
	}
}

// Close closes the websocket connection
func (c *ElevenLabsClient) Close() error {
	c.cancel()

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn != nil {
		err := c.conn.Close()
		c.conn = nil
		logger.Info("Closed ElevenLabs websocket connection")
		return err
	}

	return nil
}
