package disgovoice

import (
	"errors"
	"strings"
	"testing"

	disgovoice "github.com/disgoorg/disgo/voice"
)

func TestDisgoVoiceManagerInvokesDependencyCloseHandlerBeforeObserver(t *testing.T) {
	events := make([]string, 0, 2)
	manager := &managerImpl{
		inner: &stubDisgoManager{},
		closeObserver: func(_ string, _ string, _ bool, _ error) {
			events = append(events, "observer")
		},
		targets: map[disgovoice.Gateway]voiceGatewayDiagnosticsTarget{},
	}
	gateway := &stubVoiceGateway{}
	manager.rememberGatewayTarget(gateway, "guild-1", "voice-1")
	handler := manager.observedGatewayCloseHandler(func(disgovoice.Gateway, error, bool) {
		events = append(events, "dependency")
	})

	handler(gateway, errors.New("terminal close"), false)

	if got, want := strings.Join(events, ","), "dependency,observer"; got != want {
		t.Fatalf("gateway close order = %s, want %s", got, want)
	}
}

func TestDisgoVoiceManagerObservesGatewayCloseWhenDependencyCloseHandlerMissing(t *testing.T) {
	observed := make(chan string, 1)
	manager := &managerImpl{
		inner: &stubDisgoManager{},
		closeObserver: func(guildID string, _ string, _ bool, _ error) {
			observed <- guildID
		},
		targets: map[disgovoice.Gateway]voiceGatewayDiagnosticsTarget{},
	}
	gateway := &stubVoiceGateway{}
	manager.rememberGatewayTarget(gateway, "guild-1", "voice-1")

	manager.observedGatewayCloseHandler(nil)(gateway, errors.New("terminal close"), false)

	select {
	case got := <-observed:
		if got != "guild-1" {
			t.Fatalf("observed guild id = %q, want guild-1", got)
		}
	default:
		t.Fatal("expected PoolBot observer to run without dependency close handler")
	}
}

func TestDisgoVoiceManagerRunsDependencyCloseHandlerWhenObserverMissing(t *testing.T) {
	handled := make(chan struct{}, 1)
	manager := &managerImpl{
		inner:   &stubDisgoManager{},
		targets: map[disgovoice.Gateway]voiceGatewayDiagnosticsTarget{},
	}
	gateway := &stubVoiceGateway{}
	manager.rememberGatewayTarget(gateway, "guild-1", "voice-1")

	manager.observedGatewayCloseHandler(func(disgovoice.Gateway, error, bool) {
		handled <- struct{}{}
	})(gateway, errors.New("terminal close"), false)

	select {
	case <-handled:
	default:
		t.Fatal("expected dependency close handler to run without PoolBot observer")
	}
}
