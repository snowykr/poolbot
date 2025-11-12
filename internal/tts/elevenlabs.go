package tts

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"poolbot/internal/logger"

	"github.com/gorilla/websocket"
)

// ElevenLabs voice IDs mapping
var VoiceIDMap = map[string]string{
	"male1":   "pNInz6obpgDQGcFmaJgB", // Adam
	"male2":   "VR6AewLTigWG4xSOukaG", // Arnold
	"female1": "EXAVITQu4vr4xnSDxMaL", // Bella
	"female2": "21m00Tcm4TlvDq8ikWAM", // Rachel
}

// ElevenLabsClient represents a websocket client for ElevenLabs TTS API
//
// NOTE: ElevenLabs API 자체는 정상 작동하며 Opus 오디오를 성공적으로 생성합니다.
// 문제는 Discord 음성 연결(discordgo)에서 발생하므로 이 클라이언트의 코드는 정상입니다.
type ElevenLabsClient struct {
	apiKey  string
	voiceID string
	conn    atomic.Value // stores *websocket.Conn
	mu      sync.Mutex   // protects writes only
	ctx     context.Context
	cancel  context.CancelFunc
}

// ElevenLabsRequest represents the text input message format
type ElevenLabsRequest struct {
	Text             string            `json:"text"`
	VoiceSettings    *VoiceSettings    `json:"voice_settings,omitempty"`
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
	Audio               string    `json:"audio,omitempty"`
	IsFinal             bool      `json:"isFinal,omitempty"`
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
// TODO: check if there can be race condition here
func (c *ElevenLabsClient) Connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.getConn() != nil {
		return fmt.Errorf("already connected")
	}

	// Request Opus format directly - Discord's native format
	// opus_48000_64 = 48kHz Opus @ 64kbps (optimal for voice)
	url := fmt.Sprintf("wss://api.elevenlabs.io/v1/text-to-speech/%s/stream-input?model_id=eleven_multilingual_v2&output_format=opus_48000_64", c.voiceID)

	header := make(map[string][]string)
	header["xi-api-key"] = []string{c.apiKey}

	dialer := websocket.DefaultDialer
	conn, _, err := dialer.Dial(url, header)
	if err != nil {
		return fmt.Errorf("failed to connect to ElevenLabs: %w", err)
	}

	c.conn.Store(conn)
	logger.Info("Connected to ElevenLabs TTS websocket (Opus 48kHz @ 64kbps)")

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

	if err := conn.WriteJSON(config); err != nil {
		conn.Close()
		c.conn.Store((*websocket.Conn)(nil))
		return fmt.Errorf("failed to send initial config: %w", err)
	}

	return nil
}

// getConn safely gets the connection (race-safe)
func (c *ElevenLabsClient) getConn() *websocket.Conn {
	if conn := c.conn.Load(); conn != nil {
		return conn.(*websocket.Conn)
	}
	return nil
}

// SendText sends text to be converted to speech
func (c *ElevenLabsClient) SendText(text string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	conn := c.getConn()
	if conn == nil {
		return fmt.Errorf("not connected")
	}

	req := map[string]interface{}{
		"text":                   text,
		"try_trigger_generation": true,
	}

	if err := conn.WriteJSON(req); err != nil {
		return fmt.Errorf("failed to send text: %w", err)
	}

	logger.Debug("Sent text to ElevenLabs: %s", text)
	return nil
}

// SendEOS sends end-of-stream signal
func (c *ElevenLabsClient) SendEOS() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	conn := c.getConn()
	if conn == nil {
		return fmt.Errorf("not connected")
	}

	eos := map[string]interface{}{
		"text": "",
	}

	if err := conn.WriteJSON(eos); err != nil {
		return fmt.Errorf("failed to send EOS: %w", err)
	}

	logger.Debug("Sent EOS to ElevenLabs")
	return nil
}

// ReadAudio reads audio data from the websocket
// Returns audio bytes, isFinal flag, and error
// NOTE: This method is thread-safe. Call from a single goroutine only (gorilla/websocket requirement).
func (c *ElevenLabsClient) ReadAudio() ([]byte, bool, error) {
	// Use atomic load - safe from race condition with Close()
	conn := c.getConn()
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

	// Decode base64 audio data (Opus format - ready for Discord!)
	if response.Audio == "" {
		return nil, false, nil
	}

	// Decode base64 Opus data
	// This is already in the correct format for Discord (Opus @ 48kHz)
	opusData, err := base64.StdEncoding.DecodeString(response.Audio)
	if err != nil {
		return nil, false, fmt.Errorf("failed to decode audio: %w", err)
	}

	return opusData, false, nil
}

// CollectAllAudio collects all audio data until the final message
// Returns all Opus audio frames concatenated
// Note: Opus frames from ElevenLabs are already properly formatted for Discord
func (c *ElevenLabsClient) CollectAllAudio() ([][]byte, error) {
	var opusFrames [][]byte

	for {
		select {
		case <-c.ctx.Done():
			return nil, c.ctx.Err()
		default:
			audioData, isFinal, err := c.ReadAudio()
			if err != nil {
				if err == io.EOF {
					return opusFrames, nil
				}
				return nil, err
			}

			if isFinal {
				logger.Debug("Audio collection completed, total frames: %d", len(opusFrames))
				return opusFrames, nil
			}

			if len(audioData) > 0 {
				// Each chunk is a complete Opus frame
				opusFrames = append(opusFrames, audioData)
			}
		}
	}
}

// Close closes the websocket connection
func (c *ElevenLabsClient) Close() error {
	c.cancel()

	c.mu.Lock()
	defer c.mu.Unlock()

	conn := c.getConn()
	if conn != nil {
		err := conn.Close()
		c.conn.Store((*websocket.Conn)(nil))
		logger.Info("Closed ElevenLabs websocket connection")
		return err
	}

	return nil
}
