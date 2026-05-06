package bot

import (
	"context"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"poolbot/internal/models"
	"poolbot/internal/tts"
)

var ttsOneOffBenchmarkOutput = flag.String("oneoff-tts-benchmark-output", "", "path to write one-off TTS improvement benchmark JSON")

type ttsOneOffSummary struct {
	N      int     `json:"n"`
	MeanMS float64 `json:"mean_ms"`
	P50MS  float64 `json:"p50_ms"`
	P95MS  float64 `json:"p95_ms"`
	MinMS  float64 `json:"min_ms"`
	MaxMS  float64 `json:"max_ms"`
}

type ttsOneOffComparison struct {
	BaselineOld    ttsOneOffSummary `json:"baseline_old"`
	CurrentNew     ttsOneOffSummary `json:"current_new"`
	OldCalls       int64            `json:"old_calls"`
	NewCalls       int64            `json:"new_calls"`
	P50MSSaved     float64          `json:"p50_ms_saved"`
	P50ImprovePct  float64          `json:"p50_improvement_pct"`
	P95MSSaved     float64          `json:"p95_ms_saved"`
	P95ImprovePct  float64          `json:"p95_improvement_pct"`
	Interpretation string           `json:"interpretation"`
}

type ttsOneOffBenchmarkReport struct {
	SchemaVersion int64                          `json:"schema_version"`
	Iterations    int                            `json:"iterations"`
	Warmup        int                            `json:"warmup_iterations"`
	Comparisons   map[string]ttsOneOffComparison `json:"comparisons"`
	Notes         []string                       `json:"notes"`
}

func TestTTSCacheOptimizationMicrobenchmarkComparison(t *testing.T) {
	if *ttsOneOffBenchmarkOutput == "" {
		t.Skip("one-off benchmark output flag not provided")
	}
	const iterations = 20
	const warmup = 3
	const artificialLookupDelay = 5 * time.Millisecond
	const artificialReadyDelay = 12 * time.Millisecond

	selectedBotUserID := "poolbot"
	channelConfig := &models.TTSChannel{GuildID: "guild-1", ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 7, Enabled: true}
	userVoice := &models.TTSUserVoice{GuildID: "guild-1", UserID: "user-1", VoiceKey: tts.VoiceKeyGTTSKo}

	var channelLoadCallsOld int64
	channelOldBot := newTestBot()
	channelOldBot.loadTTSChannelConfigUncachedFn = func(guildID string) (*models.TTSChannel, error) {
		atomic.AddInt64(&channelLoadCallsOld, 1)
		time.Sleep(artificialLookupDelay)
		return cloneTTSChannel(channelConfig), nil
	}
	oldChannelSamples := measureTTSDurations(warmup, iterations, func() error {
		_, err := channelOldBot.loadTTSChannelConfigUncached("guild-1")
		return err
	})

	var channelLoadCallsNew int64
	channelNewBot := newTestBot()
	channelNewBot.loadTTSChannelConfigUncachedFn = func(guildID string) (*models.TTSChannel, error) {
		atomic.AddInt64(&channelLoadCallsNew, 1)
		time.Sleep(artificialLookupDelay)
		return cloneTTSChannel(channelConfig), nil
	}
	if _, err := channelNewBot.getTTSChannelConfig("guild-1"); err != nil {
		t.Fatalf("prime channel config cache: %v", err)
	}
	newChannelSamples := measureTTSDurations(warmup, iterations, func() error {
		_, err := channelNewBot.getTTSChannelConfig("guild-1")
		return err
	})

	var voiceLoadCallsOld int64
	voiceOldBot := newTestBot()
	voiceOldBot.loadTTSUserVoiceUncachedFn = func(guildID, userID string) (*models.TTSUserVoice, error) {
		atomic.AddInt64(&voiceLoadCallsOld, 1)
		time.Sleep(artificialLookupDelay)
		return cloneTTSUserVoice(userVoice), nil
	}
	oldVoiceSamples := measureTTSDurations(warmup, iterations, func() error {
		_, err := voiceOldBot.loadTTSUserVoiceUncachedFn("guild-1", "user-1")
		return err
	})

	var voiceLoadCallsNew int64
	voiceNewBot := newTestBot()
	voiceNewBot.loadTTSUserVoiceUncachedFn = func(guildID, userID string) (*models.TTSUserVoice, error) {
		atomic.AddInt64(&voiceLoadCallsNew, 1)
		time.Sleep(artificialLookupDelay)
		return cloneTTSUserVoice(userVoice), nil
	}
	if _, err := voiceNewBot.getTTSUserVoice("guild-1", "user-1"); err != nil {
		t.Fatalf("prime user voice cache: %v", err)
	}
	newVoiceSamples := measureTTSDurations(warmup, iterations, func() error {
		_, err := voiceNewBot.getTTSUserVoice("guild-1", "user-1")
		return err
	})

	var readyCallsOld int64
	baseReadyClient := &oneOffTTSSynthClient{waitReadyFn: func(_ context.Context, _ string) error {
		atomic.AddInt64(&readyCallsOld, 1)
		time.Sleep(artificialReadyDelay)
		return nil
	}}
	oldReadySamples := measureTTSDurations(warmup, iterations, func() error {
		return baseReadyClient.WaitReady(context.Background(), tts.VoiceKeyGTTSKo)
	})

	var readyCallsNew int64
	wrappedReadyClient := newCachedTTSSynthClient(&oneOffTTSSynthClient{waitReadyFn: func(_ context.Context, _ string) error {
		atomic.AddInt64(&readyCallsNew, 1)
		time.Sleep(artificialReadyDelay)
		return nil
	}}, "http://tts-server.local", newTTSReadinessCache())
	if err := wrappedReadyClient.WaitReady(context.Background(), tts.VoiceKeyGTTSKo); err != nil {
		t.Fatalf("prime readiness cache: %v", err)
	}
	newReadySamples := measureTTSDurations(warmup, iterations, func() error {
		return wrappedReadyClient.WaitReady(context.Background(), tts.VoiceKeyGTTSKo)
	})

	var revalidateOldCalls int64
	revalidateOldBot := newTestBot()
	revalidateOldBot.loadTTSChannelConfigUncachedFn = func(guildID string) (*models.TTSChannel, error) {
		atomic.AddInt64(&revalidateOldCalls, 1)
		time.Sleep(artificialLookupDelay)
		return cloneTTSChannel(channelConfig), nil
	}
	oldRevalidateSamples := measureTTSDurations(warmup, iterations, func() error {
		_, _, err := revalidateOldBot.getTTSChannelConfigForRevalidation("guild-1", 8)
		return err
	})

	var revalidateNewCalls int64
	revalidateNewBot := newTestBot()
	revalidateNewBot.loadTTSChannelConfigUncachedFn = func(guildID string) (*models.TTSChannel, error) {
		atomic.AddInt64(&revalidateNewCalls, 1)
		time.Sleep(artificialLookupDelay)
		return cloneTTSChannel(&models.TTSChannel{GuildID: "guild-1", ExternalBotUserID: &selectedBotUserID, ConfigGeneration: 8, Enabled: true}), nil
	}
	if _, err := revalidateNewBot.getFreshTTSChannelConfig("guild-1"); err != nil {
		t.Fatalf("prime revalidation cache: %v", err)
	}
	oldRevalidateCallsPrimed := atomic.LoadInt64(&revalidateNewCalls)
	newRevalidateSamples := measureTTSDurations(warmup, iterations, func() error {
		_, _, err := revalidateNewBot.getTTSChannelConfigForRevalidation("guild-1", 8)
		return err
	})

	report := ttsOneOffBenchmarkReport{
		SchemaVersion: 1,
		Iterations:    iterations,
		Warmup:        warmup,
		Comparisons: map[string]ttsOneOffComparison{
			"config_cache_channel_lookup":    makeTTSOneOffComparison(oldChannelSamples, newChannelSamples, atomic.LoadInt64(&channelLoadCallsOld), maxInt64(0, atomic.LoadInt64(&channelLoadCallsNew)-1), "Old path = DB-backed channel config lookup on every access; new path = one warm load then cache hits"),
			"config_cache_user_voice_lookup": makeTTSOneOffComparison(oldVoiceSamples, newVoiceSamples, atomic.LoadInt64(&voiceLoadCallsOld), maxInt64(0, atomic.LoadInt64(&voiceLoadCallsNew)-1), "Old path = DB-backed user voice lookup on every access; new path = one warm load then cache hits"),
			"readiness_cache_warm_probe":     makeTTSOneOffComparison(oldReadySamples, newReadySamples, atomic.LoadInt64(&readyCallsOld), maxInt64(0, atomic.LoadInt64(&readyCallsNew)-1), "Old path = WaitReady probe every playback; new path = one warm probe then shared readiness cache hits"),
			"revalidation_cache_hit":         makeTTSOneOffComparison(oldRevalidateSamples, newRevalidateSamples, atomic.LoadInt64(&revalidateOldCalls), maxInt64(0, atomic.LoadInt64(&revalidateNewCalls)-oldRevalidateCallsPrimed), "Old path proxy = repeated uncached config load for revalidation; new path = cache_hit revalidation after one warm refresh"),
		},
		Notes: []string{
			"One-off microbenchmark for this TTS latency task only.",
			"Artificial delays are intentionally injected to model DB lookup and readiness probe cost under identical conditions.",
			"New-call counts exclude the one-time warmup/prime call so the report reflects steady-state hot-path behavior.",
		},
	}
	outputPath := resolveTTSLatencyHarnessOutputPath(t, *ttsOneOffBenchmarkOutput)
	if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
		t.Fatalf("create one-off benchmark output dir: %v", err)
	}
	payload, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatalf("marshal one-off benchmark report: %v", err)
	}
	payload = append(payload, '\n')
	if err := os.WriteFile(outputPath, payload, 0o644); err != nil {
		t.Fatalf("write one-off benchmark report: %v", err)
	}
}

type oneOffTTSSynthClient struct {
	waitReadyFn func(context.Context, string) error
}

func (c *oneOffTTSSynthClient) WaitReady(ctx context.Context, voiceKey string) error {
	if c != nil && c.waitReadyFn != nil {
		return c.waitReadyFn(ctx, voiceKey)
	}
	return nil
}

func (c *oneOffTTSSynthClient) Synthesize(context.Context, tts.SynthesizeRequest) (*tts.SynthesizeResponse, error) {
	return nil, nil
}

func (c *oneOffTTSSynthClient) SynthesizeStream(context.Context, tts.SynthesizeRequest) (*tts.SynthesizeStreamResponse, error) {
	return nil, nil
}

func measureTTSDurations(warmup, iterations int, fn func() error) []float64 {
	for i := 0; i < warmup; i++ {
		if err := fn(); err != nil {
			panic(err)
		}
	}
	samples := make([]float64, 0, iterations)
	for i := 0; i < iterations; i++ {
		startedAt := time.Now()
		if err := fn(); err != nil {
			panic(err)
		}
		samples = append(samples, float64(time.Since(startedAt).Microseconds())/1000.0)
	}
	return samples
}

func summarizeTTSOneOffSamples(samples []float64) ttsOneOffSummary {
	sorted := append([]float64(nil), samples...)
	sort.Float64s(sorted)
	return ttsOneOffSummary{
		N:      len(samples),
		MeanMS: roundTTSOneOff(statMean(samples)),
		P50MS:  roundTTSOneOff(percentileTTSOneOff(sorted, 50)),
		P95MS:  roundTTSOneOff(percentileTTSOneOff(sorted, 95)),
		MinMS:  roundTTSOneOff(sorted[0]),
		MaxMS:  roundTTSOneOff(sorted[len(sorted)-1]),
	}
}

func makeTTSOneOffComparison(oldSamples, newSamples []float64, oldCalls, newCalls int64, interpretation string) ttsOneOffComparison {
	oldSummary := summarizeTTSOneOffSamples(oldSamples)
	newSummary := summarizeTTSOneOffSamples(newSamples)
	p50Saved, p50Improve := ttsOneOffImprovement(oldSummary.P50MS, newSummary.P50MS)
	p95Saved, p95Improve := ttsOneOffImprovement(oldSummary.P95MS, newSummary.P95MS)
	return ttsOneOffComparison{
		BaselineOld:    oldSummary,
		CurrentNew:     newSummary,
		OldCalls:       oldCalls,
		NewCalls:       newCalls,
		P50MSSaved:     p50Saved,
		P50ImprovePct:  p50Improve,
		P95MSSaved:     p95Saved,
		P95ImprovePct:  p95Improve,
		Interpretation: interpretation,
	}
}

func ttsOneOffImprovement(before, after float64) (float64, float64) {
	delta := roundTTSOneOff(before - after)
	if before == 0 {
		return delta, 0
	}
	return delta, roundTTSOneOff(((before - after) / before) * 100)
}

func percentileTTSOneOff(sorted []float64, percentile int) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if percentile <= 0 {
		return sorted[0]
	}
	if percentile >= 100 {
		return sorted[len(sorted)-1]
	}
	rank := (float64(percentile) / 100.0) * float64(len(sorted))
	index := int(rank)
	if rank != float64(index) {
		index++
	}
	index--
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func statMean(samples []float64) float64 {
	if len(samples) == 0 {
		return 0
	}
	total := 0.0
	for _, sample := range samples {
		total += sample
	}
	return total / float64(len(samples))
}

func roundTTSOneOff(value float64) float64 {
	return float64(int(value*100+0.5)) / 100
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
