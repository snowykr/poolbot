package tts

import (
	"reflect"
	"sort"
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
	got := make([]string, 0, len(canonicalVoiceKeys))
	for voiceKey := range canonicalVoiceKeys {
		got = append(got, voiceKey)
	}
	sort.Strings(got)

	want := []string{VoiceKeyEdgeFemale, VoiceKeyEdgeMale, VoiceKeyGTTSKo}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("canonicalVoiceKeys = %v, want %v", got, want)
	}
}
