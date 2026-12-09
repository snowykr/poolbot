package disgovoice

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	disgodiscord "github.com/disgoorg/disgo/discord"
	disgogateway "github.com/disgoorg/disgo/gateway"
	disgovoice "github.com/disgoorg/disgo/voice"
	"github.com/disgoorg/godave"
	"github.com/disgoorg/snowflake/v2"
)

const (
	recoveryTestSelfUserID = snowflake.ID(33)
	recoveryTestGuildID    = snowflake.ID(11)
	recoveryTestChannelID  = snowflake.ID(22)
)

func TestGatewayCloseObserverReportsWhetherDisgoRecoveredTheConnection(t *testing.T) {
	type gatewayClose struct {
		arrange       func(*gatewayCloseRecoveryHarness)
		wantReconnect bool
	}
	rejoinSucceeds := func(*gatewayCloseRecoveryHarness) {}
	rejoinFails := func(h *gatewayCloseRecoveryHarness) {
		h.discord.rejectJoins(errors.New("voice state update rejected"))
	}
	botLeftChannel := func(h *gatewayCloseRecoveryHarness) { h.discord.removeBotFromChannel() }

	tests := []struct {
		name               string
		closes             []gatewayClose
		wantTrackedTargets int
	}{
		{
			name:               "disgo reopens the connection with a fresh session",
			closes:             []gatewayClose{{arrange: rejoinSucceeds, wantReconnect: true}},
			wantTrackedTargets: 1,
		},
		{
			name:               "disgo fails to reopen the connection",
			closes:             []gatewayClose{{arrange: rejoinFails, wantReconnect: false}},
			wantTrackedTargets: 0,
		},
		{
			name:               "bot left the voice channel before the close",
			closes:             []gatewayClose{{arrange: botLeftChannel, wantReconnect: false}},
			wantTrackedTargets: 0,
		},
		{
			name: "connection is lost for good after an earlier recovery",
			closes: []gatewayClose{
				{arrange: rejoinSucceeds, wantReconnect: true},
				{arrange: rejoinFails, wantReconnect: false},
			},
			wantTrackedTargets: 0,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			h := newGatewayCloseRecoveryHarness(t)

			for index, gatewayClose := range test.closes {
				gatewayClose.arrange(h)
				h.gateway.dropConnection(errors.New("voice gateway read failed"))

				select {
				case got := <-h.observed:
					want := observedGatewayClose{guildID: "11", voiceChannelID: "22", reconnect: gatewayClose.wantReconnect}
					if got != want {
						t.Fatalf("observed close %d = %+v, want %+v", index+1, got, want)
					}
				default:
					t.Fatalf("close %d was not reported to the observer", index+1)
				}
			}

			if got := trackedGatewayTargetCountForTest(h.manager); got != test.wantTrackedTargets {
				t.Fatalf("tracked gateway targets = %d, want %d", got, test.wantTrackedTargets)
			}
		})
	}
}

func TestConnectionAnnouncesSpeakingAgainAfterRecoveredGatewayClose(t *testing.T) {
	h := newGatewayCloseRecoveryHarness(t)

	if err := h.connection.SendOpusFrame(context.Background(), []byte{0x01}); err != nil {
		t.Fatalf("SendOpusFrame before the close returned error: %v", err)
	}
	if got := h.gateway.speakingAnnouncements(); got != 1 {
		t.Fatalf("speaking announcements before the close = %d, want 1", got)
	}

	h.gateway.dropConnection(errors.New("voice gateway read failed"))

	if err := h.connection.SendOpusFrame(context.Background(), []byte{0x02}); err != nil {
		t.Fatalf("SendOpusFrame after the recovered close returned error: %v", err)
	}
	if got := h.gateway.speakingAnnouncements(); got != 2 {
		t.Fatalf("speaking announcements after the recovered close = %d, want 2", got)
	}
}

func TestGatewayCloseDuringJoinHandshakeIsNotReportedAsRecovered(t *testing.T) {
	readyWithoutSessionDescription := make(chan (<-chan struct{}), 1)
	h := newUnjoinedGatewayCloseRecoveryHarness(func(gateway *scriptedVoiceGateway) {
		readyWithoutSessionDescription <- gateway.withholdNextSessionDescription()
	})

	joinCtx, cancelJoin := context.WithCancel(context.Background())
	defer cancelJoin()
	joined := make(chan error, 1)
	go func() {
		_, err := h.manager.Join(joinCtx, recoveryTestGuildID.String(), recoveryTestChannelID.String(), JoinConfig{})
		joined <- err
	}()

	var readyGateway <-chan struct{}
	select {
	case readyGateway = <-readyWithoutSessionDescription:
	case <-time.After(5 * time.Second):
		t.Fatal("voice gateway was never created during the join handshake")
	}
	select {
	case <-readyGateway:
	case <-time.After(5 * time.Second):
		t.Fatal("voice gateway never reached READY during the join handshake")
	}

	h.gateway.dropConnection(errors.New("voice gateway read failed"))

	select {
	case got := <-h.observed:
		want := observedGatewayClose{guildID: "11", voiceChannelID: "22", reconnect: false}
		if got != want {
			t.Fatalf("observed close during the join handshake = %+v, want %+v", got, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("close during the join handshake was not reported to the observer")
	}
	if got := h.gateway.Status(); got != disgovoice.StatusReady {
		t.Fatalf("gateway status after disgo reopened it = %v, want ready", got)
	}

	cancelJoin()
	select {
	case <-joined:
	case <-time.After(5 * time.Second):
		t.Fatal("Join did not return after its context was cancelled")
	}
	if got := trackedGatewayTargetCountForTest(h.manager); got != 0 {
		t.Fatalf("tracked gateway targets = %d, want 0", got)
	}
}

func TestGatewayCloseIsNotRecoveredWhenTheFreshSessionKeyCannotBeInstalled(t *testing.T) {
	h := newGatewayCloseRecoveryHarness(t)
	if err := h.connection.SendOpusFrame(context.Background(), []byte{0x01}); err != nil {
		t.Fatalf("SendOpusFrame before the close returned error: %v", err)
	}

	h.udp.rejectSecretKeys(errors.New("unsupported encryption mode"))
	h.gateway.dropConnection(errors.New("voice gateway read failed"))

	select {
	case got := <-h.observed:
		want := observedGatewayClose{guildID: "11", voiceChannelID: "22", reconnect: false}
		if got != want {
			t.Fatalf("observed close = %+v, want %+v", got, want)
		}
	default:
		t.Fatal("close was not reported to the observer")
	}
	if got := h.gateway.Status(); got != disgovoice.StatusReady {
		t.Fatalf("gateway status after disgo reopened it = %v, want ready", got)
	}
	if err := h.connection.SendOpusFrame(context.Background(), []byte{0x02}); !errors.Is(err, errMediaKeyNotInstalled) {
		t.Fatalf("SendOpusFrame with the previous session key = %v, want %v", err, errMediaKeyNotInstalled)
	}
	if got := trackedGatewayTargetCountForTest(h.manager); got != 0 {
		t.Fatalf("tracked gateway targets = %d, want 0", got)
	}
}

type observedGatewayClose struct {
	guildID        string
	voiceChannelID string
	reconnect      bool
}

type gatewayCloseRecoveryHarness struct {
	manager    *managerImpl
	discord    *simulatedDiscordVoiceBackend
	gateway    *scriptedVoiceGateway
	udp        *stubUDPConn
	connection Connection
	observed   chan observedGatewayClose

	beforeDependencyCloseHandlerReturns func()
}

func newGatewayCloseRecoveryHarness(t *testing.T) *gatewayCloseRecoveryHarness {
	t.Helper()

	h := newUnjoinedGatewayCloseRecoveryHarness(func(*scriptedVoiceGateway) {})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, err := h.manager.Join(ctx, recoveryTestGuildID.String(), recoveryTestChannelID.String(), JoinConfig{})
	if err != nil {
		t.Fatalf("Join returned error: %v", err)
	}
	h.connection = connection
	return h
}

func newUnjoinedGatewayCloseRecoveryHarness(scriptGateway func(*scriptedVoiceGateway)) *gatewayCloseRecoveryHarness {
	h := &gatewayCloseRecoveryHarness{
		discord:  &simulatedDiscordVoiceBackend{},
		udp:      &stubUDPConn{},
		observed: make(chan observedGatewayClose, 4),
	}
	h.manager = &managerImpl{
		closeObserver: func(guildID string, voiceChannelID string, reconnect bool, _ error) {
			h.observed <- observedGatewayClose{guildID: guildID, voiceChannelID: voiceChannelID, reconnect: reconnect}
		},
		targets: map[disgovoice.Gateway]voiceGatewayDiagnosticsTarget{},
	}
	h.manager.inner = disgovoice.NewManager(
		h.discord.updateVoiceState,
		recoveryTestSelfUserID,
		disgovoice.WithLogger(slog.New(slog.DiscardHandler)),
		disgovoice.WithDaveSessionLogger(slog.New(slog.DiscardHandler)),
		disgovoice.WithConnConfigOpts(
			disgovoice.WithConnGatewayCreateFunc(func(_ godave.Session, onEvent disgovoice.EventHandlerFunc, onClose disgovoice.CloseHandlerFunc, _ ...disgovoice.GatewayConfigOpt) disgovoice.Gateway {
				h.gateway = &scriptedVoiceGateway{onEvent: onEvent, onClose: h.manager.observedGatewayCloseHandler(func(gateway disgovoice.Gateway, err error) {
					onClose(gateway, err)
					if h.beforeDependencyCloseHandlerReturns != nil {
						h.beforeDependencyCloseHandlerReturns()
					}
				})}
				scriptGateway(h.gateway)
				return h.gateway
			}),
			disgovoice.WithUDPConnCreateFunc(func(godave.Session, disgovoice.SsrcLookupFunc, ...disgovoice.UDPConnConfigOpt) disgovoice.UDPConn {
				return trackMediaKey(h.udp)
			}),
		),
	)
	h.discord.voice = h.manager.inner
	return h
}

type simulatedDiscordVoiceBackend struct {
	mu       sync.Mutex
	voice    disgovoice.Manager
	joinErr  error
	sessions int
}

func (d *simulatedDiscordVoiceBackend) rejectJoins(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.joinErr = err
}

func (d *simulatedDiscordVoiceBackend) removeBotFromChannel() {
	d.voice.HandleVoiceStateUpdate(disgogateway.EventVoiceStateUpdate{VoiceState: disgodiscord.VoiceState{
		GuildID: recoveryTestGuildID,
		UserID:  recoveryTestSelfUserID,
	}})
}

func (d *simulatedDiscordVoiceBackend) updateVoiceState(_ context.Context, guildID snowflake.ID, channelID *snowflake.ID, _ bool, _ bool) error {
	if channelID == nil {
		return nil
	}
	d.mu.Lock()
	if d.joinErr != nil {
		defer d.mu.Unlock()
		return d.joinErr
	}
	d.sessions++
	sessionID := fmt.Sprintf("session-%d", d.sessions)
	d.mu.Unlock()

	d.voice.HandleVoiceStateUpdate(disgogateway.EventVoiceStateUpdate{VoiceState: disgodiscord.VoiceState{
		GuildID:   guildID,
		ChannelID: channelID,
		UserID:    recoveryTestSelfUserID,
		SessionID: sessionID,
	}})
	endpoint := "voice.discord.test"
	d.voice.HandleVoiceServerUpdate(disgogateway.EventVoiceServerUpdate{
		Token:    "token-" + sessionID,
		GuildID:  guildID,
		Endpoint: &endpoint,
	})
	return nil
}

type scriptedVoiceGateway struct {
	mu                         sync.Mutex
	status                     disgovoice.Status
	sessions                   uint32
	announcements              int
	onSpeakingAnnounced        func(ssrc uint32)
	withheldSessionDescription chan struct{}
	onEvent                    disgovoice.EventHandlerFunc
	onClose                    disgovoice.CloseHandlerFunc
}

func (g *scriptedVoiceGateway) withholdNextSessionDescription() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.withheldSessionDescription = make(chan struct{})
	return g.withheldSessionDescription
}

func (g *scriptedVoiceGateway) takeWithheldSessionDescription() chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	withheld := g.withheldSessionDescription
	g.withheldSessionDescription = nil
	return withheld
}

func (g *scriptedVoiceGateway) dropConnection(err error) {
	g.setStatus(disgovoice.StatusDisconnected)
	g.onClose(g, err)
}

func (g *scriptedVoiceGateway) speakingAnnouncements() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.announcements
}

func (g *scriptedVoiceGateway) setStatus(status disgovoice.Status) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.status = status
}

func (g *scriptedVoiceGateway) observeSpeakingAnnouncements(observe func(ssrc uint32)) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.onSpeakingAnnounced = observe
}

func (g *scriptedVoiceGateway) SSRC() uint32 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.sessions
}

func (g *scriptedVoiceGateway) Open(context.Context, disgovoice.State) error {
	g.mu.Lock()
	g.sessions++
	g.status = disgovoice.StatusReady
	g.mu.Unlock()
	if withheld := g.takeWithheldSessionDescription(); withheld != nil {
		close(withheld)
		return nil
	}
	g.onEvent(g, disgovoice.OpcodeSessionDescription, 0, disgovoice.GatewayMessageDataSessionDescription{})
	return nil
}

func (g *scriptedVoiceGateway) Close() { g.setStatus(disgovoice.StatusDisconnected) }

func (g *scriptedVoiceGateway) CloseWithCode(int, string) {
	g.setStatus(disgovoice.StatusDisconnected)
}

func (g *scriptedVoiceGateway) Status() disgovoice.Status {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.status
}

func (g *scriptedVoiceGateway) Send(_ context.Context, _ disgovoice.Opcode, data disgovoice.GatewayMessageData) error {
	if speaking, ok := data.(disgovoice.GatewayMessageDataSpeaking); ok && speaking.Speaking == disgovoice.SpeakingFlagMicrophone {
		g.mu.Lock()
		g.announcements++
		observe := g.onSpeakingAnnounced
		g.mu.Unlock()
		if observe != nil {
			observe(speaking.SSRC)
		}
	}
	return nil
}

func (g *scriptedVoiceGateway) Latency() time.Duration { return 0 }
