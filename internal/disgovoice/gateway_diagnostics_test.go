package disgovoice

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	disgovoice "github.com/disgoorg/disgo/voice"

	"poolbot/internal/logger"
)

func TestDisgoVoiceManagerObservesGatewayCloseDiagnostics(t *testing.T) {
	manager := &managerImpl{inner: &stubDisgoManager{}}

	logs := captureDisgoVoiceLogsAtLevel(t, "info", func() {
		manager.ObserveGatewayCloseDiagnostics("guild-1", "voice-1", true, errors.New("voice gateway closed: secret websocket detail"))
	})

	requireDisgoVoiceLogLineWithFragments(t, logs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="close"`,
		`outcome="snapshot"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="voice-1"`,
		`reconnect="true"`,
		`close_error_class="transport_close"`,
	})
	if strings.Contains(logs, "secret websocket detail") {
		t.Fatalf("expected close diagnostics to avoid raw close error text, got logs:\n%s", logs)
	}
}

func TestDisgoVoiceManagerObservesTrackedGatewayCloseTarget(t *testing.T) {
	type observedClose struct {
		guildID        string
		voiceChannelID string
		reconnect      bool
		errorClass     string
	}
	observed := make(chan observedClose, 1)
	manager := &managerImpl{
		inner: &stubDisgoManager{},
		closeObserver: func(guildID string, voiceChannelID string, reconnect bool, err error) {
			observed <- observedClose{
				guildID:        guildID,
				voiceChannelID: voiceChannelID,
				reconnect:      reconnect,
				errorClass:     GatewayCloseErrorClass(err),
			}
		},
		targets: map[disgovoice.Gateway]voiceGatewayDiagnosticsTarget{},
	}
	gateway := &stubVoiceGateway{}
	manager.rememberGatewayTarget(gateway, " guild-1 ", " voice-1 ")
	manager.attachGatewayTargetConnection(gateway, &transportConnection{})
	manager.attachGatewayTargetMediaKey(gateway, installedMediaKeyForTest(t))

	logs := captureDisgoVoiceLogsAtLevel(t, "info", func() {
		manager.observeGatewayCloseTarget(gateway, true, errors.New("voice gateway closed: secret websocket detail"))
	})

	select {
	case got := <-observed:
		if got.guildID != "guild-1" {
			t.Fatalf("expected tracked guild id guild-1, got %q", got.guildID)
		}
		if got.voiceChannelID != "voice-1" {
			t.Fatalf("expected tracked voice channel id voice-1, got %q", got.voiceChannelID)
		}
		if !got.reconnect {
			t.Fatal("expected tracked close observer to receive reconnect=true")
		}
		if got.errorClass != "transport_close" {
			t.Fatalf("expected sanitized close error class transport_close, got %q", got.errorClass)
		}
	default:
		t.Fatal("expected tracked close observer to receive the remembered target")
	}
	requireDisgoVoiceLogLineWithFragments(t, logs, []string{
		`event="voice_gateway_diagnostics"`,
		`action="close"`,
		`outcome="snapshot"`,
		`guild_id="guild-1"`,
		`target_voice_channel_id="voice-1"`,
		`reconnect="true"`,
		`close_error_class="transport_close"`,
	})
	if strings.Contains(logs, "secret websocket detail") {
		t.Fatalf("expected tracked close diagnostics to avoid raw close error text, got logs:\n%s", logs)
	}
}

func TestVoiceGatewayCloseRetainsTrackedTargetAcrossReconnectCloses(t *testing.T) {
	type observedClose struct {
		guildID        string
		voiceChannelID string
		reconnect      bool
	}
	observed := make(chan observedClose, 3)
	manager := &managerImpl{
		inner: &stubDisgoManager{},
		closeObserver: func(guildID string, voiceChannelID string, reconnect bool, _ error) {
			observed <- observedClose{
				guildID:        guildID,
				voiceChannelID: voiceChannelID,
				reconnect:      reconnect,
			}
		},
		targets: map[disgovoice.Gateway]voiceGatewayDiagnosticsTarget{},
	}
	gateway := &stubVoiceGateway{}
	manager.rememberGatewayTarget(gateway, "guild-1", "voice-1")
	manager.attachGatewayTargetConnection(gateway, &transportConnection{})
	manager.attachGatewayTargetMediaKey(gateway, installedMediaKeyForTest(t))

	manager.observeGatewayCloseTarget(gateway, true, errors.New("first close secret detail"))
	manager.observeGatewayCloseTarget(gateway, true, errors.New("second close secret detail"))
	manager.observeGatewayCloseTarget(gateway, false, errors.New("terminal close secret detail"))
	manager.observeGatewayCloseTarget(gateway, true, errors.New("post-terminal close secret detail"))

	for index, wantReconnect := range []bool{true, true, false} {
		select {
		case got := <-observed:
			if got.guildID != "guild-1" || got.voiceChannelID != "voice-1" || got.reconnect != wantReconnect {
				t.Fatalf("observed close %d = %#v, want guild-1 voice-1 reconnect=%t", index+1, got, wantReconnect)
			}
		default:
			t.Fatalf("expected observed close %d", index+1)
		}
	}
	select {
	case got := <-observed:
		t.Fatalf("expected terminal reconnect=false close to forget target, got extra observation %#v", got)
	default:
	}
}

func TestDisgoVoiceManagerForgetsTrackedGatewayTargetsOnDisconnectAndClose(t *testing.T) {
	gateway := &stubVoiceGateway{}
	conn := &stubDisgoConn{udp: &stubUDPConn{}, gateway: gateway}
	raw := &stubDisgoManager{conn: conn}
	manager := &managerImpl{inner: raw, targets: map[disgovoice.Gateway]voiceGatewayDiagnosticsTarget{}}

	joined, err := manager.Join(context.Background(), "11", "22", JoinConfig{})
	if err != nil {
		t.Fatalf("Join returned error: %v", err)
	}
	if got := trackedGatewayTargetCountForTest(manager); got != 1 {
		t.Fatalf("tracked gateway targets after join = %d, want 1", got)
	}
	if err := joined.Disconnect(); err != nil {
		t.Fatalf("Disconnect returned error: %v", err)
	}
	if got := trackedGatewayTargetCountForTest(manager); got != 0 {
		t.Fatalf("tracked gateway targets after disconnect = %d, want 0", got)
	}

	joined, err = manager.Join(context.Background(), "11", "22", JoinConfig{})
	if err != nil {
		t.Fatalf("second Join returned error: %v", err)
	}
	if got := trackedGatewayTargetCountForTest(manager); got != 1 {
		t.Fatalf("tracked gateway targets after second join = %d, want 1", got)
	}
	manager.Close(context.Background())
	if got := trackedGatewayTargetCountForTest(manager); got != 0 {
		t.Fatalf("tracked gateway targets after manager close = %d, want 0", got)
	}
	if err := joined.Disconnect(); err != nil {
		t.Fatalf("Disconnect after manager close returned error: %v", err)
	}
}

func captureDisgoVoiceLogsAtLevel(t *testing.T, level string, run func()) string {
	t.Helper()
	tempDir := t.TempDir()
	previousWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get working directory: %v", err)
	}
	if err := os.Chdir(tempDir); err != nil {
		t.Fatalf("failed to change working directory: %v", err)
	}
	closed := false
	t.Cleanup(func() {
		if err := os.Chdir(previousWD); err != nil {
			t.Fatalf("failed to restore working directory: %v", err)
		}
		if !closed {
			if err := logger.Close(); err != nil {
				t.Fatalf("failed to close logger: %v", err)
			}
		}
	})

	logger.Init(level)
	run()
	if err := logger.Close(); err != nil {
		t.Fatalf("failed to close logger: %v", err)
	}
	closed = true

	logBytes, err := os.ReadFile(filepath.Join(tempDir, "logs", "poolbot.log"))
	if err != nil {
		if os.IsNotExist(err) {
			return ""
		}
		t.Fatalf("failed to read log file: %v", err)
	}
	return string(logBytes)
}

func requireDisgoVoiceLogLineWithFragments(t *testing.T, logs string, fragments []string) {
	t.Helper()
	for _, line := range strings.Split(logs, "\n") {
		matches := true
		for _, fragment := range fragments {
			if !strings.Contains(line, fragment) {
				matches = false
				break
			}
		}
		if matches {
			return
		}
	}
	t.Fatalf("expected one log line to contain fragments %v, got logs:\n%s", fragments, logs)
}

type stubVoiceGateway struct{}

func (g *stubVoiceGateway) SSRC() uint32 { return 0 }

func (g *stubVoiceGateway) Open(context.Context, disgovoice.State) error { return nil }

func (g *stubVoiceGateway) Close() {}

func (g *stubVoiceGateway) CloseWithCode(int, string) {}

func (g *stubVoiceGateway) Status() disgovoice.Status { return 0 }

func (g *stubVoiceGateway) Send(context.Context, disgovoice.Opcode, disgovoice.GatewayMessageData) error {
	return nil
}

func (g *stubVoiceGateway) Latency() time.Duration { return 0 }

func trackedGatewayTargetCountForTest(manager *managerImpl) int {
	manager.targetMu.Lock()
	defer manager.targetMu.Unlock()
	return len(manager.targets)
}

func installedMediaKeyForTest(t *testing.T) *mediaKeyTrackingUDPConn {
	t.Helper()

	mediaKey := trackMediaKey(&stubUDPConn{})
	if err := mediaKey.SetSecretKey("", nil); err != nil {
		t.Fatalf("SetSecretKey returned error: %v", err)
	}
	return mediaKey
}
