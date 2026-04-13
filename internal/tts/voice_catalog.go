package tts

import "strings"

const (
	// VoiceKeyEdgeFemale is the canonical key for the default Korean Edge female voice.
	VoiceKeyEdgeFemale = "edge-female"
	// VoiceKeyEdgeMale is the canonical key for the Korean Edge male voice.
	VoiceKeyEdgeMale = "edge-male"
	// VoiceKeyGTTSKo is the canonical key for the Korean gTTS voice.
	VoiceKeyGTTSKo = "gtts-ko"
	// LegacyVoiceKeyKRDefault is the legacy stored key that now aliases to edge-female.
	LegacyVoiceKeyKRDefault = "kr-default"
	// DefaultCanonicalVoiceKey is the safe fallback used for empty, legacy, or unknown keys.
	DefaultCanonicalVoiceKey = VoiceKeyEdgeFemale
)

var voiceKeyAliases = map[string]string{
	LegacyVoiceKeyKRDefault: VoiceKeyEdgeFemale,
}

var canonicalVoiceKeys = map[string]struct{}{
	VoiceKeyEdgeFemale: {},
	VoiceKeyEdgeMale:   {},
	VoiceKeyGTTSKo:     {},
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
