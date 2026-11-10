package bot

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

func TestFlowMatrixMarkdownTableStructure(t *testing.T) {
	t.Run("rejects leading empty column regression", func(t *testing.T) {
		content := strings.Join([]string{
			"| Phase | Area | Scenario | Expected Outcome |",
			"| --- | --- | --- | --- |",
			"|| 1A | Interaction response | initial embed response | responds correctly |",
		}, "\n")

		err := validateMarkdownTableStructure(content)
		if err == nil {
			t.Fatal("expected malformed table row to fail validation")
		}
		if !strings.Contains(err.Error(), "expected 4 columns, got 5") {
			t.Fatalf("expected column mismatch error, got %v", err)
		}
	})
}

func TestFlowMatrixCoversCurrentBehavior(t *testing.T) {
	matrix := readFlowMatrix(t)
	if err := validateMarkdownTableStructure(matrix); err != nil {
		t.Fatalf("validate flow matrix: %v", err)
	}
	for _, discord := range []string{"외부봇", "male1", "male2", "female1", "female2"} {
		if strings.Contains(matrix, discord) {
			t.Fatalf("expected flow matrix to omit discord token %q", discord)
		}
	}
	for _, expected := range []string{
		"Edge TTS 여성",
		"Edge TTS 남성",
		"gTTS 한국어(보조)",
		"/풀봇 tts 봇",
		"/풀봇 tts 목소리",
		"external-mode explanatory copy",
		"queue_full",
		"author_left",
		"author_moved",
		"config_generation_mismatch",
		"selected_bot_not_self",
		"sidecar_not_ready",
		"ffmpeg_failure",
		"stale in-memory interest or role state cannot suppress an active role grant",
		"active voice joins and moves queue a Discord REST member refresh for the per-guild reconcile worker",
		"departures discard pending refreshes and schedule tracked-grant cleanup without fetching the departed member",
		"a failed member refresh defers only that member while unrelated grants and cleanup continue",
		"coalescing repeated events for the same guild/user",
		"structured `tts_access` logs record the event, candidate snapshot, manual-role skip, and Discord role-add outcome",
		"idle_disconnect",
		"queued canonical-voice lookahead",
		"rapid queued TTS burst",
		"max_inter_packet_gap_ms",
		"/풀봇 음악 채널",
		"channel-only slash command surface",
		"MUSIC_DISCORD_TOKEN",
		"YTDLP_PROXY",
		"MUSIC_ACTIVE_SPOOL_MAX_BYTES_PER_GUILD",
		"MUSIC_PLAYBACK_TIMEOUT_GRACE",
		"pending queue entries do not spool temp files",
		"yt-dlp -> ffmpeg -> voice",
		"loading ephemeral before replacement search",
		"unplayable URL notices",
		"send requester-visible same-channel notices before deleting it",
		"먼저 음성 채널에 입장해 주세요.",
		"대기열이 가득 찼습니다.",
		"풀봇 서버가 위치한 국가에서 재생 불가능한 영상입니다.",
		"raw provider details stay hidden",
		"dedicated TTL deletion independent of cleanup channel config",
		"already-deleted notices as successful cleanup",
		"queue-item-scoped playback failure ephemerals",
		"Deno JavaScript runtime",
		"separate Discord bot account",
		"Bot.Stop",
		"voice_gateway_diagnostics",
		"close_error_class",
		"matching TTS gateway closes emit `tts_session` diagnostics with `gateway_disconnect` reason",
		"matching non-reconnectable gateway closes",
		"gateway READY storm",
		"three consecutive READY events without RESUMED",
		"10-minute window",
		"10-second watchdog",
		"fatal bot error",
		"repeated calls are idempotent",
		"clear matching TTS sessions",
		"request music stop",
		"discard music playback failure notifiers",
		"sanitized non-close disgo dependency messages",
		"with unsafe string attrs redacted",
		"panic_present",
		"bounded error class",
		"error_detail",
		"error_status",
		"error_fingerprint",
		"raw provider text, user text, URL, path, or token fragments",
		"raw query, title, URL, path, and token details stay out of logs",
	} {
		if !strings.Contains(matrix, expected) {
			t.Fatalf("expected flow matrix to include %q", expected)
		}
	}
	for _, removed := range []string{"/풀봇 음악 재생", "/풀봇 음악 정지", "/풀봇 음악 건너뛰기", "/풀봇 음악 대기열", "/풀봇 음악 현재곡", "active TTS sessions also emit `tts_session` diagnostics with `gateway_disconnect` reason"} {
		if strings.Contains(matrix, removed) {
			t.Fatalf("expected flow matrix to omit removed or stale contract %q", removed)
		}
	}
}

func TestFlowMatrixDocumentsURLIngressUnplayableURLNotices(t *testing.T) {
	matrix := readFlowMatrix(t)

	stalePhrases := []string{
		"without public or DM fallback",
		"without public fallback",
		"no public fallback",
	}

	for _, stale := range stalePhrases {
		if strings.Contains(matrix, stale) {
			t.Fatalf("expected issue #40 URL ingress context to reject stale fallback phrase %q", stale)
		}
	}
	for _, expected := range []string{
		"send requester-visible same-channel notices before deleting it",
		"풀봇 서버가 위치한 국가에서 재생 불가능한 영상입니다.",
		"플레이리스트 링크는 아직 지원하지 않습니다.",
		"라이브 음악은 재생할 수 없습니다.",
		"YouTube에서 자동화된 요청으로 판단해 노래 정보를 차단했습니다. 다른 영상이나 검색어를 시도해 주세요.",
		"dedicated TTL deletion independent of cleanup channel config",
		"raw provider details stay hidden",
	} {
		if !strings.Contains(matrix, expected) {
			t.Fatalf("expected flow matrix to include issue #40 URL ingress notice context %q", expected)
		}
	}
}

func TestFlowMatrixRejectsClassOnlyLogPrivacyWording(t *testing.T) {
	matrix := readFlowMatrix(t)
	stalePatterns := []*regexp.Regexp{
		regexp.MustCompile("bounded classes such as .*`tts_send_failure`"),
		regexp.MustCompile("bounded classes such as .*`youtube_metadata_failure`"),
		regexp.MustCompile("bounded classes such as .*`music_stream_failure`"),
	}

	for _, pattern := range stalePatterns {
		if pattern.MatchString(matrix) {
			t.Fatalf("expected flow matrix to require privacy-safe details beyond class-only wording matching %q", pattern.String())
		}
	}
}

func TestFlowMatrixDocumentsDeleteGroupDisable(t *testing.T) {
	matrix := readFlowMatrix(t)

	for _, expected := range []string{
		"/풀봇 삭제 상태 [채널]",
		"/풀봇 삭제 끄기",
		"legacy `시간:끄기` rejected",
	} {
		if !strings.Contains(matrix, expected) {
			t.Fatalf("expected flow matrix to include %q", expected)
		}
	}
	if strings.Contains(matrix, "/풀봇 삭제 설정 옵션:상태") {
		t.Fatal("expected flow matrix to omit old setup status path")
	}
}

func readFlowMatrix(t *testing.T) string {
	t.Helper()

	content, err := os.ReadFile(flowMatrixPath(t))
	if err != nil {
		t.Fatalf("read flow matrix: %v", err)
	}
	return string(content)
}
func flowMatrixPath(t *testing.T) string {
	t.Helper()

	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve test file path")
	}

	return filepath.Join(filepath.Dir(file), "..", "..", "test-flow-matrix.md")
}

func validateMarkdownTableStructure(content string) error {
	lines := nonEmptyLines(content)
	if len(lines) < 3 {
		return fmt.Errorf("expected markdown table with header, separator, and at least one row")
	}

	headerCells, err := parseMarkdownTableRow(lines[0])
	if err != nil {
		return fmt.Errorf("header: %w", err)
	}
	if len(headerCells) == 0 {
		return fmt.Errorf("header: expected at least one column")
	}

	separatorCells, err := parseMarkdownTableRow(lines[1])
	if err != nil {
		return fmt.Errorf("separator: %w", err)
	}
	if len(separatorCells) != len(headerCells) {
		return fmt.Errorf("separator: expected %d columns, got %d", len(headerCells), len(separatorCells))
	}

	separatorPattern := regexp.MustCompile(`^:?-{3,}:?$`)
	for i, cell := range separatorCells {
		if !separatorPattern.MatchString(strings.TrimSpace(cell)) {
			return fmt.Errorf("separator: column %d is not a markdown separator: %q", i+1, cell)
		}
	}

	for i, line := range lines[2:] {
		cells, err := parseMarkdownTableRow(line)
		if err != nil {
			return fmt.Errorf("row %d: %w", i+3, err)
		}
		if len(cells) != len(headerCells) {
			return fmt.Errorf("row %d: expected %d columns, got %d: %q", i+3, len(headerCells), len(cells), line)
		}
	}

	return nil
}

func nonEmptyLines(content string) []string {
	lines := strings.Split(content, "\n")
	result := make([]string, 0, len(lines))
	for _, line := range lines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		result = append(result, line)
	}
	return result
}

func parseMarkdownTableRow(line string) ([]string, error) {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "|") || !strings.HasSuffix(trimmed, "|") {
		return nil, fmt.Errorf("expected row to start and end with '|': %q", line)
	}

	parts := strings.Split(trimmed, "|")
	if len(parts) < 3 {
		return nil, fmt.Errorf("expected at least one table column: %q", line)
	}

	parts = parts[1 : len(parts)-1]
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}

	return parts, nil
}
