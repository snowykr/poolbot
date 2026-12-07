package bot

import (
	"bytes"
	"context"
	stdErrors "errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"poolbot/internal/tts"
)

type ttsOverloadScriptedSynthClient struct {
	mu           sync.Mutex
	synthCalls   map[string]int
	streamCalls  map[string]int
	answer       func(messageID string, call int) error
	streamAnswer func(messageID string, call int) error
}

func (c *ttsOverloadScriptedSynthClient) WaitReady(context.Context, string) error { return nil }

func (c *ttsOverloadScriptedSynthClient) countCall(calls *map[string]int, messageID string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if *calls == nil {
		*calls = map[string]int{}
	}
	(*calls)[messageID]++
	return (*calls)[messageID]
}

func (c *ttsOverloadScriptedSynthClient) Synthesize(_ context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeResponse, error) {
	if err := c.answer(req.MessageID, c.countCall(&c.synthCalls, req.MessageID)); err != nil {
		return nil, err
	}
	return &tts.SynthesizeResponse{Audio: []byte(req.MessageID), ContentType: "audio/wav"}, nil
}

func (c *ttsOverloadScriptedSynthClient) SynthesizeStream(_ context.Context, req tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
	answer := c.answer
	if c.streamAnswer != nil {
		answer = c.streamAnswer
	}
	if err := answer(req.MessageID, c.countCall(&c.streamCalls, req.MessageID)); err != nil {
		return nil, err
	}
	body := append(buildTestOggPage(1, 0, 0, []byte{8}, []byte("OpusHead")), buildTestOggPage(1, 1, 0, []byte{byte(len(req.MessageID))}, []byte(req.MessageID))...)
	return &tts.SynthesizeStreamResponse{Body: io.NopCloser(bytes.NewReader(body)), ContentType: "audio/ogg"}, nil
}

func (c *ttsOverloadScriptedSynthClient) calls(messageID string) (synth int, stream int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.synthCalls[messageID], c.streamCalls[messageID]
}

func ttsSynthCapacityExhaustedErrorForTest(operation string) error {
	return &tts.HTTPStatusError{
		Operation:  operation,
		StatusCode: http.StatusServiceUnavailable,
		Body:       `{"code": "synth_capacity_exhausted", "error": "synthesis capacity exhausted"}`,
		Code:       "synth_capacity_exhausted",
		Retryable:  true,
		RetryAfter: time.Second,
	}
}

func setTTSSynthOverloadRetryWaitForTest(t *testing.T, waitFn func(context.Context, time.Duration) error) {
	t.Helper()
	ttsSynthOverloadRetryWaitMu.Lock()
	previous := ttsSynthOverloadRetryWait
	ttsSynthOverloadRetryWait = waitFn
	ttsSynthOverloadRetryWaitMu.Unlock()
	t.Cleanup(func() {
		ttsSynthOverloadRetryWaitMu.Lock()
		ttsSynthOverloadRetryWait = previous
		ttsSynthOverloadRetryWaitMu.Unlock()
	})
}

type ttsOverloadTestJobResult struct {
	messageID string
	err       error
}

type ttsOverloadTestPlayback struct {
	bot        *Bot
	manager    *ttsSessionManager
	synth      *ttsOverloadScriptedSynthClient
	adapter    *stubVoiceAdapter
	conn       *playbackVoiceConnection
	generation int64
	voiceKey   string
	results    chan ttsOverloadTestJobResult
	retryWaits chan time.Duration
	endWait    chan struct{}
}

func newTTSOverloadTestPlayback(t *testing.T, voiceKey string, answer func(messageID string, call int) error) *ttsOverloadTestPlayback {
	t.Helper()
	b, _, adapter, conn, currentConfig := newPlaybackTestBot(t)
	setTTSPlaybackFrameWaitForTest(t, func(context.Context, time.Duration) error { return nil })
	playback := &ttsOverloadTestPlayback{
		bot:        b,
		synth:      &ttsOverloadScriptedSynthClient{answer: answer},
		adapter:    adapter,
		conn:       conn,
		generation: currentConfig.ConfigGeneration,
		voiceKey:   voiceKey,
		results:    make(chan ttsOverloadTestJobResult, 4),
		retryWaits: make(chan time.Duration, 4),
		endWait:    make(chan struct{}),
	}
	setTTSSynthOverloadRetryWaitForTest(t, func(ctx context.Context, delay time.Duration) error {
		playback.retryWaits <- delay
		select {
		case <-playback.endWait:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	b.newTTSSynthClientFn = func() ttsSynthClient {
		return newCachedTTSSynthClient(playback.synth, b.config.TTSSynthBaseURL, b.ttsReadinessCache)
	}
	b.encodeTTSAudioFn = func(_ context.Context, audio []byte) ([]byte, error) {
		return buildTestOggPage(1, 0, 0, []byte{byte(len(audio))}, audio), nil
	}
	b.runTTSPlaybackJobFn = func(ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		err := b.runTTSPlaybackJob(ctx, control, job)
		playback.results <- ttsOverloadTestJobResult{messageID: job.MessageID, err: err}
		return err
	}
	playback.manager = b.getTTSSessionManager()
	t.Cleanup(playback.manager.Shutdown)
	return playback
}

func (p *ttsOverloadTestPlayback) enqueue(t *testing.T, messageID string) {
	t.Helper()
	job := &ttsIngressJob{GuildID: "guild-1", MessageID: messageID, AuthorID: "author-1", TargetVoiceChannelID: "voice-1", VoiceKey: p.voiceKey, ConfigGeneration: p.generation, NormalizedText: "안녕하세요"}
	if err := p.manager.Enqueue(job); err != nil {
		t.Fatalf("enqueue %s returned error: %v", messageID, err)
	}
}

func (p *ttsOverloadTestPlayback) awaitRetryWait(t *testing.T) time.Duration {
	t.Helper()
	select {
	case delay := <-p.retryWaits:
		return delay
	case result := <-p.results:
		t.Fatalf("expected a retry wait after the overload response, but %s finished with %v", result.messageID, result.err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the overload retry wait")
	}
	return 0
}

func (p *ttsOverloadTestPlayback) awaitResult(t *testing.T, messageID string) error {
	t.Helper()
	select {
	case result := <-p.results:
		if result.messageID != messageID {
			t.Fatalf("expected %s to finish next, got %s (%v)", messageID, result.messageID, result.err)
		}
		return result.err
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s to finish", messageID)
		return nil
	}
}

func (p *ttsOverloadTestPlayback) assertPlayed(t *testing.T, messageID string) {
	t.Helper()
	frames, _, _ := p.conn.snapshot()
	if !slices.ContainsFunc(frames, func(frame []byte) bool { return bytes.Equal(frame, []byte(messageID)) }) {
		t.Fatalf("expected the audio of %s to be sent, got frames %q", messageID, frames)
	}
}

func (p *ttsOverloadTestPlayback) assertVoiceConnectionKept(t *testing.T) {
	t.Helper()
	if got := p.adapter.joinCallCount(); got != 1 {
		t.Fatalf("expected a single voice join, got %d", got)
	}
	if got := p.conn.disconnectCount(); got != 0 {
		t.Fatalf("expected the voice connection to stay up, got %d disconnects", got)
	}
}

type ttsOverloadTestPath struct {
	name      string
	voiceKey  string
	operation string
	requests  func(synth, stream int) int
}

var ttsOverloadTestPaths = []ttsOverloadTestPath{
	{name: "buffered", voiceKey: tts.VoiceKeyEdgeFemale, operation: "synthesize", requests: func(synth, _ int) int { return synth }},
	{name: "stream", voiceKey: tts.VoiceKeyGTTSKo, operation: "synthesize-stream", requests: func(_, stream int) int { return stream }},
}

func TestTTSPlaybackRetriesTheSameJobAfterSynthOverload(t *testing.T) {
	for _, path := range ttsOverloadTestPaths {
		t.Run(path.name, func(t *testing.T) {
			playback := newTTSOverloadTestPlayback(t, path.voiceKey, func(messageID string, call int) error {
				if messageID == "job-overloaded" && call == 1 {
					return ttsSynthCapacityExhaustedErrorForTest(path.operation)
				}
				return nil
			})

			playback.enqueue(t, "job-overloaded")
			if delay := playback.awaitRetryWait(t); delay != time.Second {
				t.Fatalf("expected the retry to wait the reported retry-after, got %s", delay)
			}
			playback.enqueue(t, "job-queued")
			close(playback.endWait)

			if err := playback.awaitResult(t, "job-overloaded"); err != nil {
				t.Fatalf("expected the overloaded job to play after one retry, got %v", err)
			}
			if err := playback.awaitResult(t, "job-queued"); err != nil {
				t.Fatalf("expected the queued job to play after the retried job, got %v", err)
			}
			playback.assertPlayed(t, "job-overloaded")
			playback.assertPlayed(t, "job-queued")
			playback.assertVoiceConnectionKept(t)
			synthCalls, streamCalls := playback.synth.calls("job-overloaded")
			if got := path.requests(synthCalls, streamCalls); got != 2 || synthCalls+streamCalls != 2 {
				t.Fatalf("expected exactly two %s requests for the retried job, got synth=%d stream=%d", path.operation, synthCalls, streamCalls)
			}
		})
	}
}

func TestTTSPlaybackDropsOnlyTheJobWhenSynthOverloadOutlastsItsRetries(t *testing.T) {
	for _, path := range ttsOverloadTestPaths {
		t.Run(path.name, func(t *testing.T) {
			playback := newTTSOverloadTestPlayback(t, path.voiceKey, func(messageID string, _ int) error {
				if messageID == "job-overloaded" {
					return ttsSynthCapacityExhaustedErrorForTest(path.operation)
				}
				return nil
			})

			playback.enqueue(t, "job-overloaded")
			playback.awaitRetryWait(t)
			playback.enqueue(t, "job-queued")
			close(playback.endWait)

			err := playback.awaitResult(t, "job-overloaded")
			if !stdErrors.Is(err, tts.ErrSynthCapacityExhausted) || !stdErrors.Is(err, errTTSPlaybackSynthFailed) {
				t.Fatalf("expected the exhausted retries to surface the synth overload, got %v", err)
			}
			if got := classifyTTSPlaybackFailure(err); got != ttsPlaybackFailureActionJobScoped {
				t.Fatalf("expected the exhausted overload to be job-scoped, got %s", got)
			}
			if err := playback.awaitResult(t, "job-queued"); err != nil {
				t.Fatalf("expected the queued job to survive the dropped job, got %v", err)
			}
			playback.assertPlayed(t, "job-queued")
			playback.assertVoiceConnectionKept(t)
			synthCalls, streamCalls := playback.synth.calls("job-overloaded")
			wantRequests := 1 + ttsSynthOverloadMaxRetries
			if got := path.requests(synthCalls, streamCalls); got != wantRequests || synthCalls+streamCalls != wantRequests {
				t.Fatalf("expected %d %s requests and no other synth request for the dropped job, got synth=%d stream=%d", wantRequests, path.operation, synthCalls, streamCalls)
			}
			if len(playback.retryWaits) != 0 {
				t.Fatalf("expected no retry wait beyond the bound, got %d more", len(playback.retryWaits))
			}
		})
	}
}

func TestTTSPlaybackSharesOneOverloadRetryAcrossStreamAndBufferedFallback(t *testing.T) {
	streamUnavailable := &tts.HTTPStatusError{Operation: "synthesize-stream", StatusCode: http.StatusInternalServerError, Body: `{"error": "stream failed"}`}
	tests := []struct {
		name            string
		streamAnswer    func(call int) error
		bufferedAnswer  func(call int) error
		wantPlayed      bool
		wantStreamCalls int
		wantSynthCalls  int
	}{
		{
			name:         "overload on the buffered fallback is retried there",
			streamAnswer: func(int) error { return streamUnavailable },
			bufferedAnswer: func(call int) error {
				if call == 1 {
					return ttsSynthCapacityExhaustedErrorForTest("synthesize")
				}
				return nil
			},
			wantPlayed:      true,
			wantStreamCalls: 1,
			wantSynthCalls:  2,
		},
		{
			name: "retry spent on the stream is not granted again to the fallback",
			streamAnswer: func(call int) error {
				if call == 1 {
					return ttsSynthCapacityExhaustedErrorForTest("synthesize-stream")
				}
				return streamUnavailable
			},
			bufferedAnswer:  func(int) error { return ttsSynthCapacityExhaustedErrorForTest("synthesize") },
			wantStreamCalls: 2,
			wantSynthCalls:  1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			playback := newTTSOverloadTestPlayback(t, tts.VoiceKeyGTTSKo, func(_ string, call int) error { return tt.bufferedAnswer(call) })
			playback.synth.streamAnswer = func(_ string, call int) error { return tt.streamAnswer(call) }
			close(playback.endWait)

			playback.enqueue(t, "job-overloaded")
			err := playback.awaitResult(t, "job-overloaded")

			if tt.wantPlayed {
				if err != nil {
					t.Fatalf("expected the job to play after the buffered retry, got %v", err)
				}
				playback.assertPlayed(t, "job-overloaded")
			} else if !stdErrors.Is(err, tts.ErrSynthCapacityExhausted) || classifyTTSPlaybackFailure(err) != ttsPlaybackFailureActionJobScoped {
				t.Fatalf("expected a job-scoped synth overload, got %v", err)
			}
			if got := len(playback.retryWaits); got != ttsSynthOverloadMaxRetries {
				t.Fatalf("expected %d retry wait across both synth paths, got %d", ttsSynthOverloadMaxRetries, got)
			}
			synthCalls, streamCalls := playback.synth.calls("job-overloaded")
			if synthCalls != tt.wantSynthCalls || streamCalls != tt.wantStreamCalls {
				t.Fatalf("expected synth=%d stream=%d requests, got synth=%d stream=%d", tt.wantSynthCalls, tt.wantStreamCalls, synthCalls, streamCalls)
			}
			playback.assertVoiceConnectionKept(t)
		})
	}
}

func TestTTSPlaybackSynthOverloadRetryWaitYieldsToCancelAndRevalidation(t *testing.T) {
	tests := []struct {
		name       string
		interrupt  func(t *testing.T, playback *ttsOverloadTestPlayback)
		wantErr    error
		wantClears bool
	}{
		{
			name: "session cancel ends an hour-long wait",
			interrupt: func(t *testing.T, playback *ttsOverloadTestPlayback) {
				setTTSSynthOverloadRetryWaitForTest(t, func(ctx context.Context, delay time.Duration) error {
					playback.retryWaits <- delay
					return waitForTTSPlaybackFrame(ctx, time.Hour)
				})
				playback.enqueue(t, "job-overloaded")
				playback.awaitRetryWait(t)
				playback.manager.CancelGuild("guild-1")
			},
			wantErr:    context.Canceled,
			wantClears: true,
		},
		{
			name: "author who left during the wait is not retried",
			interrupt: func(t *testing.T, playback *ttsOverloadTestPlayback) {
				playback.enqueue(t, "job-overloaded")
				playback.awaitRetryWait(t)
				setSessionGuildVoiceStates(t, testRuntimeSession(playback.bot.runtime), "guild-1",
					&discordVoiceState{GuildID: "guild-1", UserID: "poolbot", ChannelID: "voice-1"},
					&discordVoiceState{GuildID: "guild-1", UserID: "listener-1", ChannelID: "voice-1"},
				)
				close(playback.endWait)
			},
			wantErr: errTTSPlaybackAuthorLeft,
		},
	}

	for _, path := range ttsOverloadTestPaths {
		for _, tt := range tests {
			t.Run(path.name+"/"+tt.name, func(t *testing.T) {
				playback := newTTSOverloadTestPlayback(t, path.voiceKey, func(string, int) error {
					return ttsSynthCapacityExhaustedErrorForTest(path.operation)
				})

				tt.interrupt(t, playback)

				if err := playback.awaitResult(t, "job-overloaded"); !stdErrors.Is(err, tt.wantErr) {
					t.Fatalf("expected %v, got %v", tt.wantErr, err)
				}
				if tt.wantClears {
					awaitTTSSessionClear(t, playback.manager, "guild-1")
				}
				synthCalls, streamCalls := playback.synth.calls("job-overloaded")
				if synthCalls+streamCalls != 1 {
					t.Fatalf("expected no synth request after the interrupted wait, got synth=%d stream=%d", synthCalls, streamCalls)
				}
			})
		}
	}
}

func TestTTSPlaybackFailureScopeForSidecarOverload(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want ttsPlaybackFailureAction
	}{
		{name: "capacity exhausted", err: ttsSynthCapacityExhaustedErrorForTest("synthesize"), want: ttsPlaybackFailureActionJobScoped},
		{name: "capacity exhausted wrapped as synth failure", err: fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, ttsSynthCapacityExhaustedErrorForTest("synthesize-stream")), want: ttsPlaybackFailureActionJobScoped},
		{name: "cartesia capacity envelope", err: fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, ttsCartesiaCapacityExhaustedErrorForTest(t)), want: ttsPlaybackFailureActionJobScoped},
		{name: "cartesia provider unavailable envelope", err: fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, &tts.HTTPStatusError{Operation: "synthesize", StatusCode: http.StatusServiceUnavailable, Code: "provider_unavailable", Provider: "cartesia", Retryable: true, UpstreamStatusClass: "transport"}), want: ttsPlaybackFailureActionJobScoped},
		{name: "plain 503 synth failure stays terminal", err: fmt.Errorf("%w: %w", errTTSPlaybackSynthFailed, &tts.HTTPStatusError{Operation: "synthesize", StatusCode: http.StatusServiceUnavailable, Body: `{"error": "boom"}`}), want: ttsPlaybackFailureActionTerminalSession},
		{name: "cancel during the retry wait stays terminal", err: fmt.Errorf("%w: %w", context.Canceled, ttsSynthCapacityExhaustedErrorForTest("synthesize")), want: ttsPlaybackFailureActionTerminalSession},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := classifyTTSPlaybackFailure(tt.err); got != tt.want {
				t.Fatalf("expected %s, got %s", tt.want, got)
			}
		})
	}
}
