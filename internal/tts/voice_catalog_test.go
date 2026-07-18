package tts

import (
	"reflect"
	"testing"
)

func TestNormalizeVoiceKey(t *testing.T) {
	tests := []struct {
		name     string
		voiceKey string
		want     string
	}{
		{name: "empty", voiceKey: "", want: DefaultCanonicalVoiceKey},
		{name: "legacy alias", voiceKey: LegacyVoiceKeyKRDefault, want: VoiceKeyEdgeFemale},
		{name: "edge female", voiceKey: VoiceKeyEdgeFemale, want: VoiceKeyEdgeFemale},
		{name: "edge male", voiceKey: VoiceKeyEdgeMale, want: VoiceKeyEdgeMale},
		{name: "gtts ko", voiceKey: VoiceKeyGTTSKo, want: VoiceKeyGTTSKo},
		{name: "cartesia haeun", voiceKey: VoiceKeyCartesiaHaeun, want: VoiceKeyCartesiaHaeun},
		{name: "cartesia minji", voiceKey: VoiceKeyCartesiaMinji, want: VoiceKeyCartesiaMinji},
		{name: "cartesia taehyun", voiceKey: VoiceKeyCartesiaTaehyun, want: VoiceKeyCartesiaTaehyun},
		{name: "cartesia jaewon", voiceKey: VoiceKeyCartesiaJaewon, want: VoiceKeyCartesiaJaewon},
		{name: "invalid", voiceKey: "invalid-voice", want: DefaultCanonicalVoiceKey},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := NormalizeVoiceKey(tt.voiceKey); got != tt.want {
				t.Fatalf("NormalizeVoiceKey(%q) = %q, want %q", tt.voiceKey, got, tt.want)
			}
		})
	}
}

func TestIsCanonicalVoiceKey(t *testing.T) {
	tests := []struct {
		name     string
		voiceKey string
		want     bool
	}{
		{name: "edge female", voiceKey: VoiceKeyEdgeFemale, want: true},
		{name: "edge male", voiceKey: VoiceKeyEdgeMale, want: true},
		{name: "gtts ko", voiceKey: VoiceKeyGTTSKo, want: true},
		{name: "legacy alias", voiceKey: LegacyVoiceKeyKRDefault, want: false},
		{name: "invalid voice", voiceKey: "invalid-voice", want: false},
		{name: "empty", voiceKey: "", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsCanonicalVoiceKey(tt.voiceKey); got != tt.want {
				t.Fatalf("IsCanonicalVoiceKey(%q) = %v, want %v", tt.voiceKey, got, tt.want)
			}
		})
	}
}

func TestCanonicalVoiceKeysAreExact(t *testing.T) {
	want := []string{
		VoiceKeyEdgeFemale,
		VoiceKeyEdgeMale,
		VoiceKeyGTTSKo,
		VoiceKeyCartesiaHaeun,
		VoiceKeyCartesiaMinji,
		VoiceKeyCartesiaTaehyun,
		VoiceKeyCartesiaJaewon,
	}
	if !reflect.DeepEqual(canonicalVoiceKeyOrder, want) {
		t.Fatalf("canonicalVoiceKeyOrder = %v, want %v", canonicalVoiceKeyOrder, want)
	}
	if len(canonicalVoiceKeys) != len(want) {
		t.Fatalf("canonicalVoiceKeys length = %d, want %d", len(canonicalVoiceKeys), len(want))
	}
	for _, voiceKey := range want {
		if _, ok := canonicalVoiceKeys[voiceKey]; !ok {
			t.Fatalf("canonicalVoiceKeys missing %q", voiceKey)
		}
	}
}

func TestVoiceCapabilities(t *testing.T) {
	tests := []struct {
		voiceKey                   string
		canStream                  bool
		canSpeculativelySynthesize bool
	}{
		{VoiceKeyEdgeFemale, false, true},
		{VoiceKeyEdgeMale, false, true},
		{VoiceKeyGTTSKo, true, true},
		{VoiceKeyCartesiaHaeun, false, false},
		{VoiceKeyCartesiaMinji, false, false},
		{VoiceKeyCartesiaTaehyun, false, false},
		{VoiceKeyCartesiaJaewon, false, false},
		{LegacyVoiceKeyKRDefault, false, true},
		{"unknown", false, false},
	}
	for _, tt := range tests {
		t.Run(tt.voiceKey, func(t *testing.T) {
			if got := CanStreamVoice(tt.voiceKey); got != tt.canStream {
				t.Fatalf("CanStreamVoice(%q) = %v, want %v", tt.voiceKey, got, tt.canStream)
			}
			if got := CanSpeculativelySynthesize(tt.voiceKey); got != tt.canSpeculativelySynthesize {
				t.Fatalf("CanSpeculativelySynthesize(%q) = %v, want %v", tt.voiceKey, got, tt.canSpeculativelySynthesize)
			}
		})
	}
}
