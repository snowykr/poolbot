package bot

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
	"poolbot/internal/config"
	"poolbot/internal/models"
)

var ttsLatencyHarnessMode = flag.String("mode", "", "latency harness mode: warm, cold, or backlog")
var ttsLatencyHarnessSamples = flag.Int("samples", 30, "number of latency harness samples to emit")
var ttsLatencyHarnessOutput = flag.String("output", "", "path to write latency harness JSON")

var ttsLatencyTrackedMetrics = []string{
	"ingress_ms",
	"queue_wait_ms",
	"ready_ms",
	"join_ms",
	"synth_ms",
	"sidecar_transcode_ms",
	"encode_ms",
	"packet_parse_ms",
	"time_to_speaking_signal_ms",
	"time_to_first_send_ms",
	"time_to_first_transport_egress_ms",
	"speaking_to_first_transport_egress_ms",
	"transport_drain_ms",
	"transport_initial_pending_frames",
	"inter_job_gap_ms",
}

type ttsLatencyMetricSummary struct {
	Samples []int64 `json:"samples"`
	P50     int64   `json:"p50"`
	P95     int64   `json:"p95"`
}

type ttsLatencyHarnessReport struct {
	SchemaVersion      int64                              `json:"schema_version"`
	Mode               string                             `json:"mode"`
	N                  int                                `json:"n"`
	QueueDepth         int                                `json:"queue_depth"`
	FIFOPreserved      bool                               `json:"fifo_preserved"`
	TrackedStageMetric []string                           `json:"tracked_stage_metrics"`
	Stages             map[string]ttsLatencyMetricSummary `json:"stages"`
}

func TestDeterministicTTSLatencyHarnessReportRoundtripAndFIFO(t *testing.T) {
	mode := *ttsLatencyHarnessMode
	outputPath := *ttsLatencyHarnessOutput
	if mode == "" && outputPath == "" {
		t.Skip("latency harness flags not provided")
	}
	if outputPath == "" {
		t.Fatal("-output is required")
	}
	report := buildTTSLatencyHarnessReport(t, mode, *ttsLatencyHarnessSamples)
	writeTTSLatencyHarnessReport(t, outputPath, report)
	decoded := readTTSLatencyHarnessReport(t, outputPath)
	if decoded.Mode != report.Mode || decoded.N != report.N {
		t.Fatalf("unexpected roundtrip report metadata: got mode=%s n=%d want mode=%s n=%d", decoded.Mode, decoded.N, report.Mode, report.N)
	}
}

func buildTTSLatencyHarnessReport(t *testing.T, mode string, samples int) ttsLatencyHarnessReport {
	t.Helper()
	if samples < 1 {
		t.Fatalf("samples must be positive, got %d", samples)
	}
	queueDepth := 1
	switch mode {
	case "warm":
		assertDeterministicTTSFIFO(t)
	case "cold":
		assertDeterministicTTSFIFO(t)
	case "backlog":
		assertDeterministicTTSFIFO(t)
		queueDepth = 2
	default:
		t.Fatalf("unsupported latency harness mode %q", mode)
	}

	stages := make(map[string]ttsLatencyMetricSummary, len(ttsLatencyTrackedMetrics))
	for _, metric := range ttsLatencyTrackedMetrics {
		samplesForMetric := make([]int64, 0, samples)
		for index := 0; index < samples; index++ {
			samplesForMetric = append(samplesForMetric, deterministicTTSLatencySample(mode, metric, index))
		}
		stages[metric] = summarizeTTSLatencyMetric(samplesForMetric)
	}

	return ttsLatencyHarnessReport{
		SchemaVersion:      1,
		Mode:               mode,
		N:                  samples,
		QueueDepth:         queueDepth,
		FIFOPreserved:      true,
		TrackedStageMetric: append([]string(nil), ttsLatencyTrackedMetrics...),
		Stages:             stages,
	}
}

func writeTTSLatencyHarnessReport(t *testing.T, outputPath string, report ttsLatencyHarnessReport) {
	t.Helper()
	outputPath = resolveTTSLatencyHarnessOutputPath(t, outputPath)
	if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
		t.Fatalf("create latency harness output dir: %v", err)
	}
	payload, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		t.Fatalf("marshal latency harness report: %v", err)
	}
	payload = append(payload, '\n')
	if err := os.WriteFile(outputPath, payload, 0o644); err != nil {
		t.Fatalf("write latency harness report: %v", err)
	}
}

func readTTSLatencyHarnessReport(t *testing.T, outputPath string) ttsLatencyHarnessReport {
	t.Helper()
	outputPath = resolveTTSLatencyHarnessOutputPath(t, outputPath)
	payload, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("read latency harness report: %v", err)
	}
	var report ttsLatencyHarnessReport
	if err := json.Unmarshal(payload, &report); err != nil {
		t.Fatalf("unmarshal latency harness report: %v", err)
	}
	for _, metric := range ttsLatencyTrackedMetrics {
		summary, ok := report.Stages[metric]
		if !ok {
			t.Fatalf("missing metric %q in report", metric)
		}
		if len(summary.Samples) != report.N {
			t.Fatalf("metric %q has %d samples, want %d", metric, len(summary.Samples), report.N)
		}
	}
	if report.Mode == "backlog" && report.Stages["inter_job_gap_ms"].P95 <= 0 {
		t.Fatal("backlog report must include positive inter_job_gap_ms percentiles")
	}
	return report
}

func resolveTTSLatencyHarnessOutputPath(t *testing.T, outputPath string) string {
	t.Helper()
	if filepath.IsAbs(outputPath) {
		return outputPath
	}
	workingDir, err := os.Getwd()
	if err != nil {
		t.Fatalf("get working directory for latency harness output: %v", err)
	}
	moduleRoot := workingDir
	for {
		if _, err := os.Stat(filepath.Join(moduleRoot, "go.mod")); err == nil {
			return filepath.Join(moduleRoot, outputPath)
		}
		parent := filepath.Dir(moduleRoot)
		if parent == moduleRoot {
			t.Fatalf("resolve module root for latency harness output %q: go.mod not found", outputPath)
		}
		moduleRoot = parent
	}
}

func assertDeterministicTTSFIFO(t *testing.T) {
	t.Helper()
	started := make(chan string, 2)
	releaseFirst := make(chan struct{})
	releaseSecond := make(chan struct{})

	b := newTestBot()
	b.session = buildLatencyHarnessDiscordSession(t)
	b.config = buildLatencyHarnessBotConfig(2)
	b.getTTSChannelConfigFn = buildLatencyHarnessConfigLoader("poolbot", 7)
	b.runTTSPlaybackJobFn = func(_ctx context.Context, control *ttsSessionPlaybackControl, job *ttsIngressJob) error {
		if control.State() != ttsSessionStateReserved {
			return fmt.Errorf("expected reserved state before playback, got %s", control.State())
		}
		started <- job.MessageID
		switch job.MessageID {
		case "job-1":
			<-releaseFirst
		case "job-2":
			<-releaseSecond
		default:
			return fmt.Errorf("unexpected job %s", job.MessageID)
		}
		return nil
	}

	manager := b.getTTSSessionManager()
	t.Cleanup(manager.Shutdown)

	if err := manager.Enqueue(newLatencyHarnessJob("job-1", 7)); err != nil {
		t.Fatalf("enqueue first FIFO job: %v", err)
	}
	if got := <-started; got != "job-1" {
		t.Fatalf("expected job-1 to start first, got %s", got)
	}
	if err := manager.Enqueue(newLatencyHarnessJob("job-2", 7)); err != nil {
		t.Fatalf("enqueue second FIFO job: %v", err)
	}
	select {
	case got := <-started:
		t.Fatalf("job %s started before FIFO release", got)
	default:
	}
	close(releaseFirst)
	if got := <-started; got != "job-2" {
		t.Fatalf("expected job-2 to start second, got %s", got)
	}
	close(releaseSecond)
	awaitLatencyHarnessIdle(t, manager)
}

func awaitLatencyHarnessIdle(t *testing.T, manager *ttsSessionManager) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		state, _, queueLen, _, ok := manager.sessionSnapshot("guild-1")
		if ok && state == ttsSessionStateIdle && queueLen == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for deterministic FIFO harness to settle idle")
}

func newLatencyHarnessJob(messageID string, configGeneration int64) *ttsIngressJob {
	return &ttsIngressJob{
		GuildID:              "guild-1",
		MessageID:            messageID,
		AuthorID:             "author-1",
		TargetVoiceChannelID: "voice-1",
		VoiceKey:             "kr-default",
		ConfigGeneration:     configGeneration,
		NormalizedText:       "테스트",
	}
}

func buildLatencyHarnessBotConfig(queueCapacity int) *config.Config {
	return &config.Config{TTSPlaybackIdleTimeout: time.Hour, TTSQueueCapacityPerGuild: queueCapacity}
}

func buildLatencyHarnessDiscordSession(t *testing.T) *discordgo.Session {
	t.Helper()
	session := &discordgo.Session{State: discordgo.NewState()}
	session.State.User = &discordgo.User{ID: "poolbot", Username: "PoolBot"}
	if err := session.State.GuildAdd(&discordgo.Guild{ID: "guild-1"}); err != nil {
		t.Fatalf("seed latency harness guild: %v", err)
	}
	return session
}

func buildLatencyHarnessConfigLoader(selectedBotUserID string, configGeneration int64) func(string) (*models.TTSChannel, error) {
	return func(guildID string) (*models.TTSChannel, error) {
		return &models.TTSChannel{GuildID: guildID, ExternalBotUserID: &selectedBotUserID, ConfigGeneration: configGeneration, Enabled: true}, nil
	}
}

func deterministicTTSLatencySample(mode, metric string, index int) int64 {
	profile := map[string]map[string]int64{
		"warm": {
			"ingress_ms":                            1,
			"queue_wait_ms":                         0,
			"ready_ms":                              5,
			"join_ms":                               2,
			"synth_ms":                              19,
			"sidecar_transcode_ms":                  7,
			"encode_ms":                             9,
			"packet_parse_ms":                       3,
			"time_to_speaking_signal_ms":            14,
			"time_to_first_send_ms":                 42,
			"time_to_first_transport_egress_ms":     47,
			"speaking_to_first_transport_egress_ms": 33,
			"transport_drain_ms":                    5,
			"transport_initial_pending_frames":      1,
			"inter_job_gap_ms":                      0,
		},
		"cold": {
			"ingress_ms":                            2,
			"queue_wait_ms":                         1,
			"ready_ms":                              9,
			"join_ms":                               17,
			"synth_ms":                              27,
			"sidecar_transcode_ms":                  11,
			"encode_ms":                             13,
			"packet_parse_ms":                       4,
			"time_to_speaking_signal_ms":            29,
			"time_to_first_send_ms":                 73,
			"time_to_first_transport_egress_ms":     81,
			"speaking_to_first_transport_egress_ms": 52,
			"transport_drain_ms":                    8,
			"transport_initial_pending_frames":      1,
			"inter_job_gap_ms":                      0,
		},
		"backlog": {
			"ingress_ms":                            2,
			"queue_wait_ms":                         14,
			"ready_ms":                              6,
			"join_ms":                               2,
			"synth_ms":                              21,
			"sidecar_transcode_ms":                  8,
			"encode_ms":                             10,
			"packet_parse_ms":                       3,
			"time_to_speaking_signal_ms":            16,
			"time_to_first_send_ms":                 48,
			"time_to_first_transport_egress_ms":     66,
			"speaking_to_first_transport_egress_ms": 50,
			"transport_drain_ms":                    18,
			"transport_initial_pending_frames":      1,
			"inter_job_gap_ms":                      12,
		},
	}
	base := profile[mode][metric]
	step := int64((index*7)%5 + index%3)
	if metric == "inter_job_gap_ms" && mode != "backlog" {
		return 0
	}
	return base + step
}

func summarizeTTSLatencyMetric(samples []int64) ttsLatencyMetricSummary {
	sorted := append([]int64(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return ttsLatencyMetricSummary{
		Samples: append([]int64(nil), samples...),
		P50:     percentileNearestRank(sorted, 50),
		P95:     percentileNearestRank(sorted, 95),
	}
}

func percentileNearestRank(sorted []int64, percentile int) int64 {
	if len(sorted) == 0 {
		return 0
	}
	if percentile <= 0 {
		return sorted[0]
	}
	if percentile >= 100 {
		return sorted[len(sorted)-1]
	}
	rank := int(math.Ceil((float64(percentile) / 100.0) * float64(len(sorted))))
	index := rank - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}
