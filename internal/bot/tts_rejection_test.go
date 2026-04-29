package bot

import (
	"context"
	stdErrors "errors"
	"fmt"
	"testing"

	"poolbot/internal/tts"
)

func TestTTSJobScopedTextModelRejectionClassifier(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "text rejected synthesize 400",
			err:  &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 400, Body: `{"code":"text_rejected"}`},
			want: true,
		},
		{
			name: "model rejected synthesize stream 400",
			err:  &tts.HTTPStatusError{Operation: "synthesize-stream", StatusCode: 400, Body: `{"code":"model_rejected"}`},
			want: true,
		},
		{
			name: "wrapped text rejected synth failure",
			err:  fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 400, Body: `{"code":"text_rejected"}`}),
			want: true,
		},
		{
			name: "synth failure sentinel alone remains non skippable",
			err:  errTTSPlaybackSynthFailed,
		},
		{
			name: "generic empty text validation remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 400, Body: `{"error":"text must be a non-empty string"}`},
		},
		{
			name: "generic length validation remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 400, Body: `{"error":"text must be at most 166 characters"}`},
		},
		{
			name: "voice key validation remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 400, Body: `{"error":"voice_key must be one of edge-female, edge-male, gtts-ko"}`},
		},
		{
			name: "speed validation remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 400, Body: `{"error":"speed must be between 0.8 and 1.2"}`},
		},
		{
			name: "invalid JSON remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 400, Body: `{`},
		},
		{
			name: "non object JSON remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 400, Body: `"text_rejected"`},
		},
		{
			name: "schema validation remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 400, Body: `{"error":"request body must be an object"}`},
		},
		{
			name: "unknown 400 code remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 400, Body: `{"code":"other_rejection"}`},
		},
		{
			name: "whitespace padded code remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 400, Body: `{"code":" text_rejected "}`},
		},
		{
			name: "whitespace padded operation remains non skippable",
			err:  &tts.HTTPStatusError{Operation: " synthesize ", StatusCode: 400, Body: `{"code":"text_rejected"}`},
		},
		{
			name: "unknown 4xx remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 429, Body: `{"code":"text_rejected"}`},
		},
		{
			name: "ready operation remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "readyz", StatusCode: 400, Body: `{"code":"text_rejected"}`},
		},
		{
			name: "409 remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "synthesize-stream", StatusCode: 409, Body: `{"code":"model_rejected"}`},
		},
		{
			name: "500 remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 500, Body: `{"code":"text_rejected"}`},
		},
		{
			name: "503 remains non skippable",
			err:  &tts.HTTPStatusError{Operation: "synthesize", StatusCode: 503, Body: `{"code":"model_rejected"}`},
		},
		{name: "transport error remains non skippable", err: stdErrors.New("transport read failed")},
		{name: "ffmpeg error remains non skippable", err: stdErrors.New("ffmpeg transcode failed")},
		{name: "packet parse error remains non skippable", err: stdErrors.New("packet parse failed")},
		{name: "discord playback error remains non skippable", err: stdErrors.New("discord voice send failed")},
		{name: "context cancellation remains non skippable", err: context.Canceled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isTTSJobScopedTextModelRejection(tt.err); got != tt.want {
				t.Fatalf("isTTSJobScopedTextModelRejection() = %t, want %t", got, tt.want)
			}
		})
	}
}
