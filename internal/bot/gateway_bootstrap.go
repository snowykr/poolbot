package bot

import "sync"

type gatewayBootstrapKind int

const (
	gatewayBootstrapResumed gatewayBootstrapKind = iota + 1
	gatewayBootstrapReady
)

type gatewayBootstrapState struct {
	mu             sync.Mutex
	running        bool
	pendingReady   bool
	pendingResumed bool
}

func (s *gatewayBootstrapState) request(kind gatewayBootstrapKind) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch kind {
	case gatewayBootstrapReady:
		s.pendingReady = true
	case gatewayBootstrapResumed:
		s.pendingResumed = true
	}
	if s.running {
		return false
	}
	s.running = true
	return true
}

func (s *gatewayBootstrapState) next() (gatewayBootstrapKind, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.pendingReady:
		s.pendingReady = false
		s.pendingResumed = false
		return gatewayBootstrapReady, true
	case s.pendingResumed:
		s.pendingResumed = false
		return gatewayBootstrapResumed, true
	default:
		s.running = false
		return 0, false
	}
}

func (s *gatewayBootstrapState) abandon() {
	s.mu.Lock()
	s.running = false
	s.pendingReady = false
	s.pendingResumed = false
	s.mu.Unlock()
}

func (b *Bot) requestGatewayBootstrap(kind gatewayBootstrapKind) {
	if !b.gatewayBootstrap.request(kind) {
		return
	}
	if !b.goBackground("gateway_bootstrap", b.runPendingGatewayBootstraps) {
		b.gatewayBootstrap.abandon()
	}
}

func (b *Bot) runPendingGatewayBootstraps() {
	drained := false
	defer func() {
		if !drained {
			b.gatewayBootstrap.abandon()
		}
	}()

	for b.backgroundContext().Err() == nil {
		kind, ok := b.gatewayBootstrap.next()
		if !ok {
			drained = true
			return
		}
		switch kind {
		case gatewayBootstrapReady:
			b.runReadyBootstrap()
		case gatewayBootstrapResumed:
			b.runResumedBootstrap()
		}
	}
}
