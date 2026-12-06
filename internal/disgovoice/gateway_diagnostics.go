package disgovoice

import (
	"context"
	"errors"
	"fmt"
	"strings"

	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/godave"

	"poolbot/internal/logger"
)

// GatewayCloseDiagnosticsObserver observes sanitized voice gateway close events.
type GatewayCloseDiagnosticsObserver func(guildID string, voiceChannelID string, reconnect bool, err error)

type voiceGatewayDiagnosticsTarget struct {
	guildID        string
	voiceChannelID string
	connection     *transportConnection
	mediaKey       *mediaKeyTrackingUDPConn
}

// WithGatewayCloseDiagnosticsObserver registers a bounded diagnostic observer
// for voice gateway close events.
func WithGatewayCloseDiagnosticsObserver(observer GatewayCloseDiagnosticsObserver) ManagerOption {
	return func(m *managerImpl) {
		m.closeObserver = observer
	}
}

func (m *managerImpl) newObservedGateway(daveManager godave.Session, eventHandlerFunc disgovoice.EventHandlerFunc, closeHandlerFunc disgovoice.CloseHandlerFunc, opts ...disgovoice.GatewayConfigOpt) disgovoice.Gateway {
	return disgovoice.NewGateway(daveManager, eventHandlerFunc, m.observedGatewayCloseHandler(closeHandlerFunc), opts...)
}

func (m *managerImpl) observedGatewayCloseHandler(closeHandlerFunc disgovoice.CloseHandlerFunc) disgovoice.CloseHandlerFunc {
	return func(gateway disgovoice.Gateway, err error) {
		if closeHandlerFunc != nil {
			closeHandlerFunc(gateway, err)
		}
		if m == nil || gateway == nil {
			return
		}
		reopenedByDependency := gateway.Status() == disgovoice.StatusReady
		m.observeGatewayCloseTarget(gateway, reopenedByDependency, err)
	}
}

func (m *managerImpl) observeGatewayCloseTarget(gateway disgovoice.Gateway, reopenedByDependency bool, err error) {
	if m == nil || gateway == nil {
		return
	}
	m.targetMu.Lock()
	target, ok := m.targets[gateway]
	joinHadCompleted := target.connection != nil
	reconnect := reopenedByDependency && joinHadCompleted && target.mediaKey.mediaKeyInstalled()
	if !reconnect {
		delete(m.targets, gateway)
	}
	observer := m.closeObserver
	m.targetMu.Unlock()
	if !ok {
		return
	}
	if reconnect {
		target.connection.announceSpeakingOnNextSend()
	}
	m.ObserveGatewayCloseDiagnostics(target.guildID, target.voiceChannelID, reconnect, err)
	if observer != nil {
		observer(target.guildID, target.voiceChannelID, reconnect, err)
	}
}

func (m *managerImpl) rememberGatewayTarget(gateway disgovoice.Gateway, guildID, voiceChannelID string) {
	if m == nil || gateway == nil {
		return
	}
	m.targetMu.Lock()
	defer m.targetMu.Unlock()
	if m.targets == nil {
		m.targets = map[disgovoice.Gateway]voiceGatewayDiagnosticsTarget{}
	}
	m.targets[gateway] = voiceGatewayDiagnosticsTarget{guildID: strings.TrimSpace(guildID), voiceChannelID: strings.TrimSpace(voiceChannelID)}
}

func (m *managerImpl) attachGatewayTargetConnection(gateway disgovoice.Gateway, connection *transportConnection) {
	if m == nil || gateway == nil {
		return
	}
	m.targetMu.Lock()
	defer m.targetMu.Unlock()
	target, ok := m.targets[gateway]
	if !ok {
		return
	}
	target.connection = connection
	m.targets[gateway] = target
}

func (m *managerImpl) attachGatewayTargetMediaKey(gateway disgovoice.Gateway, udp disgovoice.UDPConn) {
	if m == nil || gateway == nil {
		return
	}
	mediaKey, tracked := udp.(*mediaKeyTrackingUDPConn)
	if !tracked {
		return
	}
	m.targetMu.Lock()
	defer m.targetMu.Unlock()
	target, ok := m.targets[gateway]
	if !ok {
		return
	}
	target.mediaKey = mediaKey
	m.targets[gateway] = target
}

func (m *managerImpl) forgetGatewayTarget(gateway disgovoice.Gateway) {
	if m == nil || gateway == nil {
		return
	}
	m.targetMu.Lock()
	defer m.targetMu.Unlock()
	delete(m.targets, gateway)
}

// ObserveGatewayCloseDiagnostics emits a privacy-safe diagnostic line for a
// voice gateway close without exposing raw transport error text.
func (m *managerImpl) ObserveGatewayCloseDiagnostics(guildID string, voiceChannelID string, reconnect bool, err error) {
	logger.Info(
		"event=%q action=%q outcome=%q guild_id=%q target_voice_channel_id=%q reconnect=%q close_error_present=%q close_error_class=%q",
		"voice_gateway_diagnostics",
		"close",
		"snapshot",
		strings.TrimSpace(guildID),
		strings.TrimSpace(voiceChannelID),
		fmt.Sprintf("%t", reconnect),
		fmt.Sprintf("%t", err != nil),
		GatewayCloseErrorClass(err),
	)
}

// GatewayCloseErrorClass returns the bounded close error class shared by voice
// gateway diagnostics logs.
func GatewayCloseErrorClass(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, context.Canceled) {
		return "context_canceled"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "context_deadline_exceeded"
	}
	return "transport_close"
}

func (m *managerImpl) clearGatewayTargets() {
	if m == nil {
		return
	}
	m.targetMu.Lock()
	defer m.targetMu.Unlock()
	for gateway := range m.targets {
		delete(m.targets, gateway)
	}
}
