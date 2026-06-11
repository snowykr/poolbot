package youtube

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"testing"
)

func TestResolveMetadataRejectsNonYouTubeURLs(t *testing.T) {
	_, err := ResolveMetadata(context.Background(), "https://example.com/watch?v=1", MetadataCommand{
		CommandContext: metadataCommandOutput(`{"webpage_url":"https://www.youtube.com/watch?v=ok","title":"ok"}`),
	})
	if !errors.Is(err, ErrUnsupportedURL) {
		t.Fatalf("ResolveMetadata error = %v, want ErrUnsupportedURL", err)
	}
}

func TestResolveMetadataRejectsPrivateOrLocalURLHosts(t *testing.T) {
	tests := []string{
		"http://127.0.0.1/watch?v=1",
		"http://localhost/watch?v=1",
		"http://169.254.169.254/latest/meta-data",
	}
	for _, query := range tests {
		t.Run(query, func(t *testing.T) {
			_, err := ResolveMetadata(context.Background(), query, MetadataCommand{
				CommandContext: metadataCommandOutput(`{"webpage_url":"https://www.youtube.com/watch?v=ok","title":"ok"}`),
			})
			if !errors.Is(err, ErrUnsupportedURL) {
				t.Fatalf("ResolveMetadata error = %v, want ErrUnsupportedURL", err)
			}
		})
	}
}

func TestResolveMetadataRejectsResolvedNonYouTubeURL(t *testing.T) {
	_, err := ResolveMetadata(context.Background(), "lofi", MetadataCommand{
		CommandContext: metadataCommandOutput(`{"webpage_url":"https://example.com/watch?v=bad","title":"bad"}`),
	})
	if !errors.Is(err, ErrUnsupportedURL) {
		t.Fatalf("ResolveMetadata error = %v, want ErrUnsupportedURL", err)
	}
}

func TestResolveMetadataRejectsPlaylistURLBeforeYtDlp(t *testing.T) {
	called := false
	_, err := ResolveMetadata(context.Background(), "https://music.youtube.com/playlist?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI", MetadataCommand{
		CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
			called = true
			return metadataCommandOutput(`{"webpage_url":"https://www.youtube.com/watch?v=unexpected","title":"unexpected"}`)(ctx, name, args...)
		},
	})
	if !errors.Is(err, ErrPlaylistURLUnsupported) {
		t.Fatalf("ResolveMetadata error = %v, want ErrPlaylistURLUnsupported", err)
	}
	if called {
		t.Fatal("playlist URL should be rejected before running yt-dlp")
	}
}

func TestResolveMetadataAcceptsYoutuBeVideoWithPlaylistContext(t *testing.T) {
	called := false
	metadata, err := ResolveMetadata(context.Background(), "https://youtu.be/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI", MetadataCommand{
		CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
			called = true
			return metadataCommandOutput(`{"webpage_url":"https://youtu.be/dQw4w9WgXcQ","title":"ok"}`)(ctx, name, args...)
		},
	})
	if err != nil {
		t.Fatalf("ResolveMetadata returned error: %v", err)
	}
	if !called {
		t.Fatal("youtu.be video URL with playlist context should still resolve through yt-dlp")
	}
	if metadata.URL != "https://youtu.be/dQw4w9WgXcQ" {
		t.Fatalf("metadata URL = %q", metadata.URL)
	}
}

func TestResolveMetadataAcceptsSingleVideoPathsWithPlaylistContext(t *testing.T) {
	tests := []string{
		"https://www.youtube.com/shorts/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI",
		"https://www.youtube.com/live/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI",
		"https://www.youtube.com/embed/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI",
		"https://www.youtube.com/v/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI",
	}

	for _, query := range tests {
		t.Run(query, func(t *testing.T) {
			called := false
			_, err := ResolveMetadata(context.Background(), query, MetadataCommand{
				CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
					called = true
					return metadataCommandOutput(`{"webpage_url":"https://www.youtube.com/watch?v=dQw4w9WgXcQ","title":"ok"}`)(ctx, name, args...)
				},
			})
			if err != nil {
				t.Fatalf("ResolveMetadata returned error: %v", err)
			}
			if !called {
				t.Fatal("single-video URL with playlist context should still resolve through yt-dlp")
			}
		})
	}
}

func TestResolveMetadataRejectsNonVideoPathWithPlaylistContext(t *testing.T) {
	tests := []string{
		"https://www.youtube.com/@channel?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI",
		"https://www.youtube.com/embed/videoseries?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI",
	}

	for _, query := range tests {
		t.Run(query, func(t *testing.T) {
			called := false
			_, err := ResolveMetadata(context.Background(), query, MetadataCommand{
				CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
					called = true
					return metadataCommandOutput(`{"webpage_url":"https://www.youtube.com/watch?v=unexpected","title":"unexpected"}`)(ctx, name, args...)
				},
			})
			if !errors.Is(err, ErrPlaylistURLUnsupported) {
				t.Fatalf("ResolveMetadata error = %v, want ErrPlaylistURLUnsupported", err)
			}
			if called {
				t.Fatal("non-video URL with playlist context should be rejected before running yt-dlp")
			}
		})
	}
}

func TestResolveMetadataClassifiesBotVerificationFailure(t *testing.T) {
	_, err := ResolveMetadata(context.Background(), "https://www.youtube.com/watch?v=lHPqA88uJaw", MetadataCommand{
		CommandContext: metadataCommandFailure("ERROR: [youtube] lHPqA88uJaw: Sign in to confirm you’re not a bot. Use --cookies-from-browser or --cookies for the authentication."),
	})
	if !errors.Is(err, ErrBotVerificationRequired) {
		t.Fatalf("ResolveMetadata error = %v, want ErrBotVerificationRequired", err)
	}
	if !strings.Contains(err.Error(), "yt-dlp metadata") {
		t.Fatalf("ResolveMetadata error = %v, want yt-dlp context", err)
	}
}

func TestResolveMetadataAcceptsYouTubeHostsAndSearchTargets(t *testing.T) {
	var gotArgs []string
	metadata, err := ResolveMetadata(context.Background(), "lofi", MetadataCommand{
		CommandContext: func(_ context.Context, name string, args ...string) *exec.Cmd {
			gotArgs = append([]string{name}, args...)
			return metadataCommandOutput(`{"webpage_url":"https://youtu.be/dQw4w9WgXcQ","title":"ok"}`)(context.Background(), name, args...)
		},
	})
	if err != nil {
		t.Fatalf("ResolveMetadata returned error: %v", err)
	}
	if metadata.URL != "https://youtu.be/dQw4w9WgXcQ" {
		t.Fatalf("metadata URL = %q", metadata.URL)
	}
	if !strings.Contains(strings.Join(gotArgs, " "), "ytsearch1:lofi") {
		t.Fatalf("expected search target in args, got %v", gotArgs)
	}
}

func TestResolveMetadataPassesProxyArgsToYtDlpCommand(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "socks5h://127.0.0.1:18081")

	var gotArgs []string
	_, err := ResolveMetadata(context.Background(), "https://www.youtube.com/watch?v=dQw4w9WgXcQ", MetadataCommand{
		CommandContext: func(_ context.Context, name string, args ...string) *exec.Cmd {
			gotArgs = append([]string{name}, args...)
			return metadataCommandOutput(`{"webpage_url":"https://www.youtube.com/watch?v=dQw4w9WgXcQ","title":"ok"}`)(context.Background(), name, args...)
		},
	})
	if err != nil {
		t.Fatalf("ResolveMetadata returned error: %v", err)
	}
	wantPrefix := []string{"yt-dlp", "--proxy", "socks5h://127.0.0.1:18081"}
	if len(gotArgs) < len(wantPrefix) {
		t.Fatalf("metadata command args = %v, want proxy prefix", gotArgs)
	}
	for i, want := range wantPrefix {
		if gotArgs[i] != want {
			t.Fatalf("metadata command args[%d] = %q, want %q; all args=%v", i, gotArgs[i], want, gotArgs)
		}
	}
}

func TestSearchMetadataReturnsValidatedCandidatesAndUsesSearchLimit(t *testing.T) {
	var gotArgs []string
	results, err := SearchMetadata(context.Background(), "lofi", 5, MetadataCommand{
		CommandContext: func(_ context.Context, name string, args ...string) *exec.Cmd {
			gotArgs = append([]string{name}, args...)
			return metadataCommandOutput(`{"entries":[
{"webpage_url":"https://www.youtube.com/watch?v=one","title":"one","duration_string":"3:00","uploader":"uploader 1"},
{"webpage_url":"https://example.com/watch?v=bad","title":"bad"},
{"webpage_url":"https://youtu.be/two","title":"two","duration":245}
]}`)(context.Background(), name, args...)
		},
	})
	if err != nil {
		t.Fatalf("SearchMetadata returned error: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("SearchMetadata result count = %d, want 2", len(results))
	}
	if results[0].Title != "one" || results[1].Title != "two" || results[1].Duration != "245" {
		t.Fatalf("unexpected search results: %+v", results)
	}
	if !strings.Contains(strings.Join(gotArgs, " "), "ytsearch5:lofi") {
		t.Fatalf("expected search target in args, got %v", gotArgs)
	}
}

func TestSearchMetadataWithStatsPassesProxyArgsToYtDlpSearchCommand(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "socks5h://host.docker.internal:18081")

	var gotArgs []string
	_, err := SearchMetadataWithStats(context.Background(), "lofi hip hop", 5, MetadataCommand{
		CommandContext: func(_ context.Context, name string, args ...string) *exec.Cmd {
			gotArgs = append([]string{name}, args...)
			return metadataCommandOutput(`{"entries":[]}`)(context.Background(), name, args...)
		},
	})
	if err != nil {
		t.Fatalf("SearchMetadataWithStats returned error: %v", err)
	}
	wantPrefix := []string{"yt-dlp", "--proxy", "socks5h://host.docker.internal:18081"}
	if len(gotArgs) < len(wantPrefix) {
		t.Fatalf("metadata search command args = %v, want proxy prefix", gotArgs)
	}
	for i, want := range wantPrefix {
		if gotArgs[i] != want {
			t.Fatalf("metadata search command args[%d] = %q, want %q; all args=%v", i, gotArgs[i], want, gotArgs)
		}
	}
	if !strings.Contains(strings.Join(gotArgs, " "), "ytsearch5:lofi hip hop") {
		t.Fatalf("expected ytsearch target in args, got %v", gotArgs)
	}
	if !strings.Contains(strings.Join(gotArgs, " "), "--flat-playlist") {
		t.Fatalf("expected flat playlist search args, got %v", gotArgs)
	}
}

func TestSearchMetadataParsesYTDLPJSONLines(t *testing.T) {
	results, err := SearchMetadata(context.Background(), "lofi", 5, MetadataCommand{
		CommandContext: metadataCommandOutput(`{"webpage_url":"https://www.youtube.com/watch?v=one","title":"one","thumbnails":[{"url":"https://i.ytimg.com/vi/one/hqdefault.jpg"}]}
{"webpage_url":"https://www.youtube.com/watch?v=two","title":"two"}`),
	})
	if err != nil {
		t.Fatalf("SearchMetadata returned error: %v", err)
	}
	if len(results) != 2 || results[0].Title != "one" || results[1].Title != "two" {
		t.Fatalf("SearchMetadata JSON-lines results = %+v, want two entries", results)
	}
	if results[0].Thumbnail != "https://i.ytimg.com/vi/one/hqdefault.jpg" {
		t.Fatalf("SearchMetadata thumbnail = %q", results[0].Thumbnail)
	}
}
func TestSearchMetadataParsesFlatPlaylistLiveStatus(t *testing.T) {
	results, err := SearchMetadata(context.Background(), "lofi", 5, MetadataCommand{
		CommandContext: metadataCommandOutput(`{"webpage_url":"https://www.youtube.com/watch?v=live","title":"live","live_status":"is_live"}
{"webpage_url":"https://www.youtube.com/watch?v=upcoming","title":"upcoming","live_status":"is_upcoming"}
{"webpage_url":"https://www.youtube.com/watch?v=processing","title":"processing","live_status":"post_live"}
{"webpage_url":"https://www.youtube.com/watch?v=vod","title":"vod","live_status":"was_live"}`),
	})
	if err != nil {
		t.Fatalf("SearchMetadata returned error: %v", err)
	}
	if len(results) != 4 {
		t.Fatalf("SearchMetadata result count = %d, want 4", len(results))
	}
	if !results[0].IsLive {
		t.Fatalf("live_status is_live result was not marked live: %+v", results[0])
	}
	if !results[1].IsLive {
		t.Fatalf("live_status is_upcoming result was not marked live: %+v", results[1])
	}
	if !results[2].IsLive {
		t.Fatalf("live_status post_live result was not marked live: %+v", results[2])
	}
	if results[3].IsLive {
		t.Fatalf("live_status was_live result was incorrectly marked live: %+v", results[3])
	}
}

func TestSearchMetadataRejectsURLQueriesBeforeYtDlp(t *testing.T) {
	called := false
	_, err := SearchMetadata(context.Background(), "https://www.youtube.com/watch?v=dQw4w9WgXcQ", 5, MetadataCommand{
		CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
			called = true
			return metadataCommandOutput(`{"entries":[]}`)(ctx, name, args...)
		},
	})
	if err == nil {
		t.Fatal("expected SearchMetadata URL query error")
	}
	if called {
		t.Fatal("URL search query should be rejected before running yt-dlp")
	}
}

func TestSearchMetadataRejectsEmptyQueryAndClassifiesFailures(t *testing.T) {
	_, err := SearchMetadata(context.Background(), "   ", 5, MetadataCommand{})
	if err == nil {
		t.Fatal("expected empty query error")
	}

	_, err = SearchMetadata(context.Background(), "lofi", 5, MetadataCommand{
		CommandContext: metadataCommandFailure("ERROR: [youtube] abc: Sign in to confirm you’re not a bot. Use --cookies."),
	})
	if !errors.Is(err, ErrBotVerificationRequired) {
		t.Fatalf("SearchMetadata error = %v, want ErrBotVerificationRequired", err)
	}
}

func TestSearchMetadataWithStatsCountsInvalidAndEmptyEntries(t *testing.T) {
	result, err := SearchMetadataWithStats(context.Background(), "lofi", 5, MetadataCommand{
		CommandContext: metadataCommandOutput(`{"entries":[
{"webpage_url":"https://www.youtube.com/watch?v=one","title":"one"},
{"webpage_url":"https://example.com/watch?v=bad","title":"bad"},
{"title":"missing url"}
]}`),
	})
	if err != nil {
		t.Fatalf("SearchMetadataWithStats returned error: %v", err)
	}
	if len(result.Results) != 1 || result.Results[0].Title != "one" {
		t.Fatalf("SearchMetadataWithStats results = %+v, want one valid result", result.Results)
	}
	if result.Stats.RawEntryCount != 3 || result.Stats.ValidMetadataCount != 1 || result.Stats.InvalidPayloadDropCount != 2 {
		t.Fatalf("SearchMetadataWithStats stats = %+v, want raw=3 valid=1 invalid=2", result.Stats)
	}
}

func TestSearchMetadataWithStatsCountsEntriesBeyondResultLimit(t *testing.T) {
	result, err := SearchMetadataWithStats(context.Background(), "lofi", 1, MetadataCommand{
		CommandContext: metadataCommandOutput(`{"entries":[
{"webpage_url":"https://www.youtube.com/watch?v=one","title":"one"},
{"webpage_url":"https://www.youtube.com/watch?v=two","title":"two"},
{"webpage_url":"https://example.com/watch?v=bad","title":"bad"}
]}`),
	})
	if err != nil {
		t.Fatalf("SearchMetadataWithStats returned error: %v", err)
	}
	if len(result.Results) != 1 || result.Results[0].Title != "one" {
		t.Fatalf("SearchMetadataWithStats capped results = %+v, want only first valid result", result.Results)
	}
	if result.Stats.RawEntryCount != 3 || result.Stats.ValidMetadataCount != 2 || result.Stats.InvalidPayloadDropCount != 1 {
		t.Fatalf("SearchMetadataWithStats stats = %+v, want raw=3 valid=2 invalid=1", result.Stats)
	}
}

func TestSearchMetadataWithStatsDistinguishesEmptyDecodeAndCommandFailures(t *testing.T) {
	empty, err := SearchMetadataWithStats(context.Background(), "missing", 5, MetadataCommand{
		CommandContext: metadataCommandOutput(`{"entries":[]}`),
	})
	if err != nil {
		t.Fatalf("empty SearchMetadataWithStats returned error: %v", err)
	}
	if len(empty.Results) != 0 || empty.Stats.RawEntryCount != 0 || empty.Stats.InvalidPayloadDropCount != 0 {
		t.Fatalf("empty SearchMetadataWithStats = %+v", empty)
	}

	_, err = SearchMetadataWithStats(context.Background(), "broken", 5, MetadataCommand{
		CommandContext: metadataCommandOutput(`{"entries":[`),
	})
	if err == nil || !strings.Contains(err.Error(), "decode yt-dlp metadata search") {
		t.Fatalf("decode error = %v, want decode yt-dlp metadata search", err)
	}

	_, err = SearchMetadataWithStats(context.Background(), "broken", 5, MetadataCommand{
		CommandContext: metadataCommandFailure("ERROR: yt-dlp exploded"),
	})
	if err == nil || !strings.Contains(err.Error(), "yt-dlp metadata") {
		t.Fatalf("command error = %v, want yt-dlp metadata context", err)
	}
}

func TestSearchMetadataWithStatsReturnsValidStdoutOnCommandFailure(t *testing.T) {
	result, err := SearchMetadataWithStats(context.Background(), "f1 playlist", 5, MetadataCommand{
		CommandContext: metadataCommandFailureWithOutput(
			`{"webpage_url":"https://www.youtube.com/watch?v=one","title":"one"}
{"webpage_url":"https://www.youtube.com/watch?v=two","title":"two"}`,
			"ERROR: [youtube] unavailable trailing candidate",
		),
	})
	if err != nil {
		t.Fatalf("SearchMetadataWithStats returned error despite valid stdout candidates: %v", err)
	}
	if len(result.Results) != 2 || result.Results[0].Title != "one" || result.Results[1].Title != "two" {
		t.Fatalf("salvaged results = %+v, want two valid stdout candidates", result.Results)
	}
	if result.Stats.RawEntryCount != 2 || result.Stats.ValidMetadataCount != 2 || result.Stats.InvalidPayloadDropCount != 0 {
		t.Fatalf("salvaged stats = %+v, want raw=2 valid=2 invalid=0", result.Stats)
	}
}

func TestSearchMetadataWithStatsReturnsDeadlineExceededWhenCommandTimesOut(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10)
	defer cancel()

	_, err := SearchMetadataWithStats(ctx, "lofi", 5, MetadataCommand{
		CommandContext: func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
			return exec.CommandContext(ctx, "/bin/sh", "-c", "sleep 1")
		},
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("SearchMetadataWithStats error = %v, want context deadline exceeded", err)
	}
}

func metadataCommandOutput(stdout string) func(context.Context, string, ...string) *exec.Cmd {
	return func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
		return exec.CommandContext(ctx, "/bin/sh", "-c", "cat <<'JSON'\n"+stdout+"\nJSON")
	}
}

func metadataCommandFailure(stderr string) func(context.Context, string, ...string) *exec.Cmd {
	return func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
		return exec.CommandContext(ctx, "/bin/sh", "-c", "cat >&2 <<'ERR'\n"+stderr+"\nERR\nexit 1")
	}
}

func metadataCommandFailureWithOutput(stdout, stderr string) func(context.Context, string, ...string) *exec.Cmd {
	return func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
		script := "cat <<'JSON'\n" + stdout + "\nJSON\ncat >&2 <<'ERR'\n" + stderr + "\nERR\nexit 1"
		return exec.CommandContext(ctx, "/bin/sh", "-c", script)
	}
}
