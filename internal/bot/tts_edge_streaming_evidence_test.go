package bot

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"poolbot/internal/tts"
)

type ttsEdgeStreamingEvidenceReport struct {
	SchemaVersion                   int64 `json:"schema_version"`
	EdgeFirstPacketBeforeCompletion bool  `json:"edge_first_packet_before_completion"`
	PreFirstPacketFallbackOnce      bool  `json:"pre_first_packet_fallback_once"`
	MidstreamFailureIsTerminal      bool  `json:"midstream_failure_is_terminal"`
	StreamBodyClosedOnCancel        bool  `json:"stream_body_closed_on_cancel"`
}

func TestTTSEdgeStreamingEvidenceJSON(t *testing.T) {
	outputPath := *ttsLatencyHarnessOutput
	if strings.TrimSpace(outputPath) == "" {
		t.Skip("edge streaming evidence output path not provided")
	}

	report := ttsEdgeStreamingEvidenceReport{
		SchemaVersion:                   1,
		EdgeFirstPacketBeforeCompletion: buildTTSEdgeFirstPacketEvidence(t),
		PreFirstPacketFallbackOnce:      buildTTSEdgePreFirstPacketFallbackEvidence(t),
		MidstreamFailureIsTerminal:      buildTTSEdgeMidstreamFailureEvidence(t),
		StreamBodyClosedOnCancel:        buildTTSEdgeCancelClosureEvidence(t),
	}

	writeTTSEdgeStreamingEvidenceReport(t, outputPath, report)
	decoded := readTTSEdgeStreamingEvidenceReport(t, outputPath)
	if decoded != report {
		t.Fatalf("unexpected edge streaming evidence roundtrip: got %#v want %#v", decoded, report)
	}
	if !decoded.EdgeFirstPacketBeforeCompletion || !decoded.PreFirstPacketFallbackOnce || !decoded.MidstreamFailureIsTerminal || !decoded.StreamBodyClosedOnCancel {
		t.Fatalf("edge streaming evidence booleans must all be true: %#v", decoded)
	}
}

func buildTTSEdgeFirstPacketEvidence(t *testing.T) bool {
	t.Helper()
	b, _, adapter, conn, currentConfig := newPlaybackTestBot(t)
	firstHeaders := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{8}, []byte("OpusTags"))...)
	firstAudioPage := buildTestOggPage(1, 2, 0, []byte{3}, []byte{0x01, 0x02, 0x03})
	lastAudioPage := buildTestOggPage(1, 3, 0, []byte{2}, []byte{0x04, 0x05})
	streamCompletedAt := make(chan time.Time, 1)
	firstFrameAt := make(chan time.Time, 1)

	b.newTTSSynthClientFn = func() ttsSynthClient {
		synth := &stubTTSSynthClient{}
		synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
			body := newScriptedStreamBody(
				streamChunk{data: firstHeaders},
				streamChunk{data: firstAudioPage},
				streamChunk{delay: 40 * time.Millisecond, data: lastAudioPage},
			)
			body.onEOF = func() { streamCompletedAt <- time.Now() }
			return &tts.SynthesizeStreamResponse{Body: body, ContentType: "audio/ogg"}, nil
		}
		return synth
	}
	conn.sendFrameFn = func(ctx context.Context, frame []byte) error {
		select {
		case firstFrameAt <- time.Now():
		default:
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	defer manager.Shutdown()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-edge-evidence-first-packet", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue edge first-packet evidence job: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)

	var firstAt time.Time
	select {
	case firstAt = <-firstFrameAt:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first edge evidence frame")
	}
	var completedAt time.Time
	select {
	case completedAt = <-streamCompletedAt:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for edge evidence stream completion")
	}
	if adapter.joinCallCount() != 1 {
		t.Fatalf("expected one voice join for edge first-packet evidence, got %d", adapter.joinCallCount())
	}
	return firstAt.Before(completedAt)
}

func buildTTSEdgePreFirstPacketFallbackEvidence(t *testing.T) bool {
	t.Helper()
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		return &tts.SynthesizeStreamResponse{Body: io.NopCloser(strings.NewReader("broken-stream")), ContentType: "audio/ogg"}, nil
	}
	b.encodeTTSAudioFn = func(ctx context.Context, wav []byte) ([]byte, error) {
		if !bytes.Equal(wav, []byte("RIFF....WAVE")) {
			t.Fatalf("expected fallback wav bytes, got %q", string(wav))
		}
		return buildTestOggPage(1, 0, 0, []byte{3}, []byte{0x01, 0x02, 0x03}), nil
	}
	synth.responses = []tts.SynthesizeResponse{{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"}}

	manager := b.getTTSSessionManager()
	defer manager.Shutdown()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-edge-evidence-fallback", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue edge fallback evidence job: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)

	streamCalls, _ := synth.streamSnapshot()
	_, _, synthCalls, requests := synth.snapshot()
	frames, _, _ := conn.snapshot()
	return streamCalls == 1 && synthCalls == 1 && len(requests) == 1 && !requests[0].AcceptOgg && len(frames) == 1
}

func buildTTSEdgeMidstreamFailureEvidence(t *testing.T) bool {
	t.Helper()
	b, synth, _, conn, currentConfig := newPlaybackTestBot(t)
	b.config.TTSSynthTimeout = 20 * time.Millisecond
	closed := make(chan struct{}, 1)
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		return &tts.SynthesizeStreamResponse{Body: &failingAfterFirstPacketStreamBody{closed: closed}, ContentType: "audio/ogg"}, nil
	}
	synth.responses = []tts.SynthesizeResponse{{Audio: []byte("RIFF....WAVE"), ContentType: "audio/wav"}}

	manager := b.getTTSSessionManager()
	defer manager.Shutdown()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-edge-evidence-terminal", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue edge terminal evidence job: %v", err)
	}
	awaitPlaybackSessionClear(t, manager, "guild-1")

	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("expected failing edge stream body to close after terminal failure")
	}
	streamCalls, _ := synth.streamSnapshot()
	_, _, synthCalls, _ := synth.snapshot()
	frames, _, _ := conn.snapshot()
	return streamCalls == 1 && synthCalls == 0 && len(frames) == 1
}

func buildTTSEdgeCancelClosureEvidence(t *testing.T) bool {
	t.Helper()
	b, synth, _, _, currentConfig := newPlaybackTestBot(t)
	closed := make(chan struct{}, 1)
	blocking := &blockingStreamBody{closed: closed}
	synth.streamResponseFn = func(ctx context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
		return &tts.SynthesizeStreamResponse{Body: blocking, ContentType: "audio/ogg"}, nil
	}

	manager := b.getTTSSessionManager()
	if err := manager.Enqueue(&ttsIngressJob{GuildID: "guild-1", MessageID: "job-edge-evidence-cancel", AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: tts.VoiceKeyEdgeFemale, ConfigGeneration: currentConfig.ConfigGeneration, NormalizedText: "안녕하세요"}); err != nil {
		t.Fatalf("enqueue edge cancel evidence job: %v", err)
	}
	awaitPlaybackState(t, manager, "guild-1", ttsSessionStateConnected)
	manager.Shutdown()
	awaitPlaybackSessionClear(t, manager, "guild-1")

	select {
	case <-closed:
		return true
	case <-time.After(time.Second):
		t.Fatal("expected edge stream body to close on cancellation")
		return false
	}
}

func writeTTSEdgeStreamingEvidenceReport(t *testing.T, outputPath string, report ttsEdgeStreamingEvidenceReport) {
	t.Helper()
	outputPath = resolveTTSLatencyHarnessOutputPath(t, outputPath)
	if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
		t.Fatalf("create edge streaming evidence dir: %v", err)
	}
	payload, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatalf("marshal edge streaming evidence report: %v", err)
	}
	payload = append(payload, '\n')
	if err := os.WriteFile(outputPath, payload, 0o644); err != nil {
		t.Fatalf("write edge streaming evidence report: %v", err)
	}
}

func readTTSEdgeStreamingEvidenceReport(t *testing.T, outputPath string) ttsEdgeStreamingEvidenceReport {
	t.Helper()
	outputPath = resolveTTSLatencyHarnessOutputPath(t, outputPath)
	payload, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("read edge streaming evidence report: %v", err)
	}
	var report ttsEdgeStreamingEvidenceReport
	if err := json.Unmarshal(payload, &report); err != nil {
		t.Fatalf("unmarshal edge streaming evidence report: %v", err)
	}
	return report
}
