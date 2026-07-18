package bot

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	disgodiscord "github.com/disgoorg/disgo/discord"
	disgorest "github.com/disgoorg/disgo/rest"
	"github.com/disgoorg/snowflake/v2"
	"poolbot/internal/tts"
)

type registeredCommand struct {
	ID   string
	Name string
}

type cartesiaCommandCapabilityOutcome string

const (
	cartesiaCommandCapabilityReady         cartesiaCommandCapabilityOutcome = "cartesia_command_capability_ready"
	cartesiaCommandCapabilityNotConfigured cartesiaCommandCapabilityOutcome = "cartesia_command_capability_not_configured"
	cartesiaCommandCapabilityUnavailable   cartesiaCommandCapabilityOutcome = "cartesia_command_capability_unavailable"
)

const cartesiaCommandReadyResponseMaxBytes = 8 * 1024

type cartesiaCommandReadyResponse struct {
	Status   string `json:"status"`
	Cartesia struct {
		Status          string   `json:"status"`
		Configured      bool     `json:"configured"`
		RequiresNetwork bool     `json:"requires_network"`
		Voices          []string `json:"voices"`
	} `json:"cartesia"`
}

var cartesiaCommandVoiceKeys = []string{
	tts.VoiceKeyCartesiaHaeun,
	tts.VoiceKeyCartesiaMinji,
	tts.VoiceKeyCartesiaTaehyun,
	tts.VoiceKeyCartesiaJaewon,
}

func (b *Bot) probeCartesiaVoiceCommands(ctx context.Context) cartesiaCommandCapabilityOutcome {
	if b != nil && b.probeCartesiaVoiceCommandsFn != nil {
		return b.probeCartesiaVoiceCommandsFn(ctx)
	}
	if b == nil || b.config == nil {
		return cartesiaCommandCapabilityUnavailable
	}

	baseURL := strings.TrimRight(strings.TrimSpace(b.config.TTSSynthBaseURL), "/")
	if baseURL == "" {
		return cartesiaCommandCapabilityUnavailable
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/readyz?refresh=1", nil)
	if err != nil {
		return cartesiaCommandCapabilityUnavailable
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return cartesiaCommandCapabilityUnavailable
	}
	defer func() {
		_ = response.Body.Close()
	}()
	if response.StatusCode != http.StatusOK {
		return cartesiaCommandCapabilityUnavailable
	}

	body, err := io.ReadAll(io.LimitReader(response.Body, cartesiaCommandReadyResponseMaxBytes+1))
	if err != nil || len(body) > cartesiaCommandReadyResponseMaxBytes {
		return cartesiaCommandCapabilityUnavailable
	}
	var payload cartesiaCommandReadyResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		return cartesiaCommandCapabilityUnavailable
	}
	if payload.Status != "ready" {
		return cartesiaCommandCapabilityUnavailable
	}
	if payload.Cartesia.Status == "not_configured" && !payload.Cartesia.Configured {
		return cartesiaCommandCapabilityNotConfigured
	}
	if payload.Cartesia.Status == "ready" &&
		payload.Cartesia.Configured &&
		payload.Cartesia.RequiresNetwork &&
		sameCartesiaCommandVoiceKeys(payload.Cartesia.Voices) {
		return cartesiaCommandCapabilityReady
	}
	return cartesiaCommandCapabilityUnavailable
}

func sameCartesiaCommandVoiceKeys(voices []string) bool {
	if len(voices) != len(cartesiaCommandVoiceKeys) {
		return false
	}
	for index, voice := range voices {
		if voice != cartesiaCommandVoiceKeys[index] {
			return false
		}
	}
	return true
}

func (b *Bot) setCartesiaVoiceCommandsEnabled(enabled bool) {
	if b == nil {
		return
	}
	b.cartesiaVoiceCommandsMux.Lock()
	b.cartesiaVoiceCommandsEnabled = enabled
	b.cartesiaVoiceCommandsMux.Unlock()
}

func (b *Bot) cartesiaVoiceCommandsAvailable() bool {
	if b == nil {
		return false
	}
	b.cartesiaVoiceCommandsMux.RLock()
	enabled := b.cartesiaVoiceCommandsEnabled
	b.cartesiaVoiceCommandsMux.RUnlock()
	return enabled
}
func (b *Bot) ttsVoiceCommandEnabled(voiceKey string) bool {
	return !tts.IsCartesiaVoice(voiceKey) || b.cartesiaVoiceCommandsAvailable()
}

func (b *Bot) refreshCartesiaVoiceCommands(ctx context.Context) bool {
	enabled := b.probeCartesiaVoiceCommands(ctx) == cartesiaCommandCapabilityReady
	b.setCartesiaVoiceCommandsEnabled(enabled)
	return enabled
}

type commandRegistrar interface {
	RegisterGlobalCommands(applicationID string, commands []commandSpec) ([]registeredCommand, error)
}

type commandRegistrarFunc func(applicationID string, commands []commandSpec) ([]registeredCommand, error)

func (f commandRegistrarFunc) RegisterGlobalCommands(applicationID string, commands []commandSpec) ([]registeredCommand, error) {
	return f(applicationID, commands)
}

type disgoCommandRegistrar struct {
	applications disgorest.Applications
}

func newDisgoCommandRegistrar(applications disgorest.Applications) commandRegistrar {
	return &disgoCommandRegistrar{applications: applications}
}

func (r *disgoCommandRegistrar) RegisterGlobalCommands(applicationID string, commands []commandSpec) ([]registeredCommand, error) {
	if r == nil || r.applications == nil {
		return nil, fmt.Errorf("disgo applications client is unavailable")
	}

	parsedApplicationID, err := parseDisgoApplicationID(applicationID)
	if err != nil {
		return nil, err
	}

	registered, err := r.applications.SetGlobalCommands(parsedApplicationID, buildDisgoApplicationCommands(commands))
	if err != nil {
		return nil, err
	}
	return registeredDisgoCommands(registered), nil
}

func parseDisgoApplicationID(applicationID string) (snowflake.ID, error) {
	parsedID, err := snowflake.Parse(strings.TrimSpace(applicationID))
	if err != nil || parsedID == 0 {
		return 0, fmt.Errorf("invalid application id %q", strings.TrimSpace(applicationID))
	}
	return parsedID, nil
}

func registeredDisgoCommands(commands []disgodiscord.ApplicationCommand) []registeredCommand {
	registered := make([]registeredCommand, 0, len(commands))
	for _, command := range commands {
		if command == nil {
			continue
		}
		registered = append(registered, registeredCommand{
			ID:   command.ID().String(),
			Name: strings.TrimSpace(command.Name()),
		})
	}
	return registered
}
