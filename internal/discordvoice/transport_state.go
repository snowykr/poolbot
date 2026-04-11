package discordvoice

import (
	"net/url"
	"slices"
	"strings"
)

const (
	voiceGatewayVersionQuery = "v=8&encoding=json"

	encryptionModeAEADAES256GCMRTPSize         = "aead_aes256_gcm_rtpsize"
	encryptionModeAEADXChaCha20Poly1305RTPSize = "aead_xchacha20_poly1305_rtpsize"
)

var preferredEncryptionModes = []string{
	encryptionModeAEADAES256GCMRTPSize,
	encryptionModeAEADXChaCha20Poly1305RTPSize,
}

type transportState struct {
	GatewayURL     string
	PreferredMode  string
	NegotiatedMode string
	OfferedModes   []string
}

func buildTransportState(endpoint string, offered []string, negotiated string) transportState {
	state := transportState{
		GatewayURL:     normalizeVoiceGatewayURL(endpoint),
		NegotiatedMode: strings.TrimSpace(negotiated),
	}
	if len(offered) > 0 {
		state.OfferedModes = append([]string(nil), offered...)
	}
	state.PreferredMode = selectEncryptionMode(state.OfferedModes, state.NegotiatedMode)
	return state
}

func normalizeVoiceGatewayURL(endpoint string) string {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return ""
	}

	if !strings.Contains(endpoint, "://") {
		return (&url.URL{Scheme: "wss", Host: strings.TrimSuffix(endpoint, ":80"), Path: "/", RawQuery: voiceGatewayVersionQuery}).String()
	}

	parsed, err := url.Parse(endpoint)
	if err != nil {
		return (&url.URL{Scheme: "wss", Host: strings.TrimSuffix(endpoint, ":80"), Path: "/", RawQuery: voiceGatewayVersionQuery}).String()
	}
	if parsed.Scheme == "" {
		parsed.Scheme = "wss"
	}
	if parsed.Host == "" {
		parsed.Host = strings.TrimSuffix(parsed.Path, ":80")
		parsed.Path = "/"
	} else {
		parsed.Host = strings.TrimSuffix(parsed.Host, ":80")
	}
	if parsed.Path == "" {
		parsed.Path = "/"
	}
	parsed.RawQuery = voiceGatewayVersionQuery
	return parsed.String()
}

func selectEncryptionMode(offered []string, negotiated string) string {
	for _, mode := range preferredEncryptionModes {
		if slices.Contains(offered, mode) {
			return mode
		}
	}
	negotiated = strings.TrimSpace(negotiated)
	if isSupportedEncryptionMode(negotiated) {
		return negotiated
	}
	return ""
}

func isSupportedEncryptionMode(mode string) bool {
	return slices.Contains(preferredEncryptionModes, strings.TrimSpace(mode))
}
