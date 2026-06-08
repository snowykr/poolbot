package discorde2e

import (
	"fmt"
	"strings"
)

const probeBackendDisgo = "disgo"

func normalizeProbeBackend(value string) (string, error) {
	backend := strings.ToLower(strings.TrimSpace(value))
	if backend == "" {
		return probeBackendDisgo, nil
	}
	switch backend {
	case probeBackendDisgo:
		return backend, nil
	default:
		return "", fmt.Errorf("unsupported probe backend %q", value)
	}
}

func newProbeSessionForBackend(backend, token string) (probeSession, error) {
	normalized, err := normalizeProbeBackend(backend)
	if err != nil {
		return nil, err
	}
	switch normalized {
	case probeBackendDisgo:
		return newDisgoProbeSessionAdapter(token)
	default:
		return nil, fmt.Errorf("unsupported probe backend %q", backend)
	}
}
