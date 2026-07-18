package tts

import "strings"

const (
	// VoiceKeyEdgeFemale is the canonical key for the default Korean Edge female voice.
	VoiceKeyEdgeFemale = "edge-female"
	// VoiceKeyEdgeMale is the canonical key for the Korean Edge male voice.
	VoiceKeyEdgeMale = "edge-male"
	// VoiceKeyGTTSKo is the canonical key for the Korean gTTS voice.
	VoiceKeyGTTSKo = "gtts-ko"
	// VoiceKeyCartesiaHaeun is the canonical key for the Cartesia Haeun voice.
	VoiceKeyCartesiaHaeun = "cartesia-haeun"
	// VoiceKeyCartesiaMinji is the canonical key for the Cartesia Minji voice.
	VoiceKeyCartesiaMinji = "cartesia-minji"
	// VoiceKeyCartesiaTaehyun is the canonical key for the Cartesia Taehyun voice.
	VoiceKeyCartesiaTaehyun = "cartesia-taehyun"
	// VoiceKeyCartesiaJaewon is the canonical key for the Cartesia Jaewon voice.
	VoiceKeyCartesiaJaewon = "cartesia-jaewon"
	// LegacyVoiceKeyKRDefault is the legacy stored key that now aliases to edge-female.
	LegacyVoiceKeyKRDefault = "kr-default"
	// DefaultCanonicalVoiceKey is the safe fallback used for empty, legacy, or unknown keys.
	DefaultCanonicalVoiceKey = VoiceKeyEdgeFemale
)

var canonicalVoiceKeyOrder = []string{
	VoiceKeyEdgeFemale,
	VoiceKeyEdgeMale,
	VoiceKeyGTTSKo,
	VoiceKeyCartesiaHaeun,
	VoiceKeyCartesiaMinji,
	VoiceKeyCartesiaTaehyun,
	VoiceKeyCartesiaJaewon,
}

var voiceKeyAliases = map[string]string{
	LegacyVoiceKeyKRDefault: VoiceKeyEdgeFemale,
}

var canonicalVoiceKeys = map[string]struct{}{
	VoiceKeyEdgeFemale:      {},
	VoiceKeyEdgeMale:        {},
	VoiceKeyGTTSKo:          {},
	VoiceKeyCartesiaHaeun:   {},
	VoiceKeyCartesiaMinji:   {},
	VoiceKeyCartesiaTaehyun: {},
	VoiceKeyCartesiaJaewon:  {},
}

// NormalizeVoiceKey canonicalizes stored, configured, or user-provided voice keys.
func NormalizeVoiceKey(voiceKey string) string {
	voiceKey = strings.TrimSpace(voiceKey)
	if voiceKey == "" {
		return DefaultCanonicalVoiceKey
	}
	if canonicalVoiceKey, ok := voiceKeyAliases[voiceKey]; ok {
		return canonicalVoiceKey
	}
	if _, ok := canonicalVoiceKeys[voiceKey]; ok {
		return voiceKey
	}

	return DefaultCanonicalVoiceKey
}

// IsCanonicalVoiceKey reports whether the input is already one of the supported canonical keys.
func IsCanonicalVoiceKey(voiceKey string) bool {
	_, ok := canonicalVoiceKeys[strings.TrimSpace(voiceKey)]
	return ok
}

// CanStreamVoice reports whether the voice supports streaming synthesis.
func CanStreamVoice(voiceKey string) bool {
	voiceKey = strings.TrimSpace(voiceKey)
	if canonicalVoiceKey, ok := voiceKeyAliases[voiceKey]; ok {
		voiceKey = canonicalVoiceKey
	}
	return voiceKey == VoiceKeyGTTSKo
}

// CanSpeculativelySynthesize reports whether the voice may be synthesized before playback is confirmed.
func CanSpeculativelySynthesize(voiceKey string) bool {
	voiceKey = strings.TrimSpace(voiceKey)
	if canonicalVoiceKey, ok := voiceKeyAliases[voiceKey]; ok {
		voiceKey = canonicalVoiceKey
	}
	switch voiceKey {
	case VoiceKeyEdgeFemale, VoiceKeyEdgeMale, VoiceKeyGTTSKo:
		return true
	default:
		return false
	}
}

// IsCartesiaVoice reports whether the normalized voice is provided by Cartesia.
func IsCartesiaVoice(voiceKey string) bool {
	voiceKey = strings.TrimSpace(voiceKey)
	switch voiceKey {
	case VoiceKeyCartesiaHaeun, VoiceKeyCartesiaMinji, VoiceKeyCartesiaTaehyun, VoiceKeyCartesiaJaewon:
		return true
	default:
		return false
	}
}
