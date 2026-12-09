package youtube

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os/exec"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"poolbot/internal/ytdlp"
)

type fakeYtDlp struct {
	stdout   string
	stderr   string
	exitCode int
	calls    [][]string
}

func (f *fakeYtDlp) command() MetadataCommand {
	return MetadataCommand{CommandContext: func(ctx context.Context, name string, args ...string) *exec.Cmd {
		f.calls = append(f.calls, append([]string{name}, args...))
		script := `printf '%s' "$1"; printf '%s' "$2" >&2; exit "$3"`
		return exec.CommandContext(ctx, "/bin/sh", "-c", script, "sh", f.stdout, f.stderr, strconv.Itoa(f.exitCode))
	}}
}

func videoPayload(url, title string) string {
	return fmt.Sprintf(`{"webpage_url":%q,"title":%q}`, url, title)
}

func TestResolveMetadataRejectsURLsBeforeYtDlp(t *testing.T) {
	tests := []struct {
		url  string
		want error
	}{
		{url: "https://example.com/watch?v=1", want: ErrUnsupportedURL},
		{url: "https://youtube.com.evil.example/watch?v=1", want: ErrUnsupportedURL},
		{url: "http://127.0.0.1/watch?v=1", want: ErrUnsupportedURL},
		{url: "http://localhost/watch?v=1", want: ErrUnsupportedURL},
		{url: "http://169.254.169.254/latest/meta-data", want: ErrUnsupportedURL},
		{url: "https://www.youtube.com/@channel/videos", want: ErrUnsupportedURL},
		{url: "https://www.youtube.com/@channel", want: ErrUnsupportedURL},
		{url: "https://www.youtube.com/channel/UCuAXFkgsw1L7xaCfnd5JJOw", want: ErrUnsupportedURL},
		{url: "https://www.youtube.com/c/channel/streams", want: ErrUnsupportedURL},
		{url: "https://www.youtube.com/user/channel", want: ErrUnsupportedURL},
		{url: "https://www.youtube.com/results?search_query=lofi", want: ErrUnsupportedURL},
		{url: "https://www.youtube.com/feed/trending", want: ErrUnsupportedURL},
		{url: "https://www.youtube.com/hashtag/lofi", want: ErrUnsupportedURL},
		{url: "https://www.youtube.com/watch", want: ErrUnsupportedURL},
		{url: "https://www.youtube.com/watch?v=%20", want: ErrUnsupportedURL},
		{url: "https://www.youtube.com/shorts", want: ErrUnsupportedURL},
		{url: "https://www.youtube.com/shorts/a/b", want: ErrUnsupportedURL},
		{url: "https://www.youtube.com/", want: ErrUnsupportedURL},
		{url: "https://youtu.be/", want: ErrUnsupportedURL},
		{url: "https://youtu.be/a/b", want: ErrUnsupportedURL},
		{url: "https://music.youtube.com/playlist?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI", want: ErrPlaylistURLUnsupported},
		{url: "https://www.youtube.com/watch?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI", want: ErrPlaylistURLUnsupported},
		{url: "https://www.youtube.com/@channel?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI", want: ErrPlaylistURLUnsupported},
		{url: "https://www.youtube.com/embed/videoseries?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI", want: ErrPlaylistURLUnsupported},
	}

	for _, tt := range tests {
		t.Run(tt.url, func(t *testing.T) {
			fake := &fakeYtDlp{stdout: videoPayload(testVideoURL, "unexpected")}

			_, err := ResolveMetadata(context.Background(), tt.url, fake.command())

			if !errors.Is(err, tt.want) {
				t.Fatalf("ResolveMetadata error = %v, want %v", err, tt.want)
			}
			if len(fake.calls) != 0 {
				t.Fatalf("yt-dlp ran for a rejected URL: %q", fake.calls)
			}
		})
	}
}

func TestResolveMetadataPassesSingleVideoURLsAndSearchesToYtDlp(t *testing.T) {
	tests := []struct {
		query  string
		target string
	}{
		{query: testVideoURL},
		{query: "https://www.youtube.com/watch?v=dQw4w9WgXcQ&list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI"},
		{query: "https://m.youtube.com/watch?v=dQw4w9WgXcQ"},
		{query: "https://music.youtube.com/watch?v=dQw4w9WgXcQ"},
		{query: "https://WWW.YOUTUBE.COM./watch?v=dQw4w9WgXcQ"},
		{query: "https://youtu.be/dQw4w9WgXcQ"},
		{query: "https://youtu.be/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI"},
		{query: "https://www.youtube.com/shorts/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI"},
		{query: "https://www.youtube.com/live/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI"},
		{query: "https://www.youtube.com/embed/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI"},
		{query: "https://www.youtube-nocookie.com/embed/dQw4w9WgXcQ"},
		{query: "https://www.youtube.com/v/dQw4w9WgXcQ?list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI"},
		{query: "https://www.youtube.com/clip/UgkxU2HSeGL_NvmDJ-nQJrlLwllwMDBdGZFs"},
		{query: "https://youtube.com/clip/UgkxU2HSeGL_NvmDJ-nQJrlLwllwMDBdGZFs?si=share"},
		{query: "  lofi beats  ", target: "ytsearch1:lofi beats"},
		{query: "file:///etc/passwd", target: "ytsearch1:file:///etc/passwd"},
	}

	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			t.Setenv("YTDLP_PROXY", "")
			target := tt.target
			if target == "" {
				target = tt.query
			}
			wantArgs, err := BuildMetadataArgs(target)
			if err != nil {
				t.Fatalf("BuildMetadataArgs returned error: %v", err)
			}
			fake := &fakeYtDlp{stdout: videoPayload(testVideoURL, "ok")}

			if _, err := ResolveMetadata(context.Background(), tt.query, fake.command()); err != nil {
				t.Fatalf("ResolveMetadata returned error: %v", err)
			}

			want := [][]string{append([]string{"yt-dlp"}, wantArgs...)}
			if !reflect.DeepEqual(fake.calls, want) {
				t.Fatalf("yt-dlp calls = %q, want %q", fake.calls, want)
			}
		})
	}
}

func TestResolveMetadataMapsPayload(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		want    Metadata
	}{
		{
			name:    "preferred fields are trimmed",
			payload: `{"webpage_url":" https://www.youtube.com/watch?v=a ","original_url":"https://youtu.be/b","url":"https://youtu.be/c","title":" Song ","duration_string":"3:05","duration":185,"thumbnail":"https://i.ytimg.com/a.jpg","thumbnails":[{"url":"https://i.ytimg.com/other.jpg"}],"uploader":" Artist "}`,
			want:    Metadata{URL: "https://www.youtube.com/watch?v=a", Title: "Song", Duration: "3:05", Thumbnail: "https://i.ytimg.com/a.jpg", Uploader: "Artist"},
		},
		{
			name:    "original URL, fractional seconds and first non-empty thumbnail",
			payload: `{"original_url":"https://youtu.be/b","url":"https://youtu.be/c","title":"b","duration":245.9,"thumbnails":[{"url":" "},{"url":"https://i.ytimg.com/b.jpg"}]}`,
			want:    Metadata{URL: "https://youtu.be/b", Title: "b", Duration: "245", Thumbnail: "https://i.ytimg.com/b.jpg"},
		},
		{
			name:    "flat URL, string seconds and URL as missing title",
			payload: `{"url":"https://youtu.be/c","duration":" 300 "}`,
			want:    Metadata{URL: "https://youtu.be/c", Title: "https://youtu.be/c", Duration: "300"},
		},
		{
			name:    "zero duration is unknown",
			payload: `{"url":"https://youtu.be/c","title":"c","duration":0}`,
			want:    Metadata{URL: "https://youtu.be/c", Title: "c"},
		},
		{
			name:    "is_live flag",
			payload: `{"url":"https://youtu.be/c","title":"c","is_live":true}`,
			want:    Metadata{URL: "https://youtu.be/c", Title: "c", IsLive: true},
		},
		{
			name:    "live now",
			payload: `{"url":"https://youtu.be/c","title":"c","live_status":" IS_LIVE "}`,
			want:    Metadata{URL: "https://youtu.be/c", Title: "c", IsLive: true},
		},
		{
			name:    "upcoming",
			payload: `{"url":"https://youtu.be/c","title":"c","live_status":"is_upcoming"}`,
			want:    Metadata{URL: "https://youtu.be/c", Title: "c", IsLive: true},
		},
		{
			name:    "still processing after a live stream",
			payload: `{"url":"https://youtu.be/c","title":"c","live_status":"post_live"}`,
			want:    Metadata{URL: "https://youtu.be/c", Title: "c", IsLive: true},
		},
		{
			name:    "finished live stream is a normal video",
			payload: `{"url":"https://youtu.be/c","title":"c","live_status":"was_live"}`,
			want:    Metadata{URL: "https://youtu.be/c", Title: "c"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeYtDlp{stdout: tt.payload}

			got, err := ResolveMetadata(context.Background(), "lofi", fake.command())

			if err != nil || got != tt.want {
				t.Fatalf("ResolveMetadata = %+v, %v\nwant %+v", got, err, tt.want)
			}
		})
	}
}

func TestResolveMetadataRejectsUnusablePayloads(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		wantErr error
	}{
		{name: "not JSON", payload: "not json"},
		{name: "missing URL", payload: `{"title":"no url"}`},
		{name: "non-YouTube URL", payload: videoPayload("https://example.com/watch?v=bad", "bad"), wantErr: ErrUnsupportedURL},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := &fakeYtDlp{stdout: tt.payload}

			_, err := ResolveMetadata(context.Background(), "lofi", fake.command())

			if err == nil || tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("ResolveMetadata error = %v, want an error matching %v", err, tt.wantErr)
			}
		})
	}
}

func TestSearchMetadataWithStats(t *testing.T) {
	one := `{"webpage_url":"https://www.youtube.com/watch?v=one","title":"one","duration":185,"thumbnail":"https://i.ytimg.com/one.jpg","uploader":"Artist"}`
	two := `{"url":"https://youtu.be/two","title":"two","live_status":"is_live"}`
	bad := videoPayload("https://example.com/watch?v=bad", "bad")
	wantOne := Metadata{URL: "https://www.youtube.com/watch?v=one", Title: "one", Duration: "185", Thumbnail: "https://i.ytimg.com/one.jpg", Uploader: "Artist"}
	wantTwo := Metadata{URL: "https://youtu.be/two", Title: "two", IsLive: true}
	tests := []struct {
		name      string
		limit     int
		proxy     string
		fake      fakeYtDlp
		want      []Metadata
		wantStats MetadataSearchStats
		wantErr   bool
	}{
		{
			name:      "entries wrapper drops invalid payloads",
			limit:     5,
			fake:      fakeYtDlp{stdout: `{"entries":[` + one + `,` + bad + `,{"title":"missing url"},` + two + `]}`},
			want:      []Metadata{wantOne, wantTwo},
			wantStats: MetadataSearchStats{RawEntryCount: 4, ValidMetadataCount: 2, InvalidPayloadDropCount: 2},
		},
		{
			name:      "JSON lines skip empty objects",
			limit:     5,
			proxy:     "socks5h://127.0.0.1:18081",
			fake:      fakeYtDlp{stdout: one + "\n{}\n" + two + "\n"},
			want:      []Metadata{wantOne, wantTwo},
			wantStats: MetadataSearchStats{RawEntryCount: 2, ValidMetadataCount: 2},
		},
		{
			name:      "limit caps results but every entry is counted",
			limit:     1,
			fake:      fakeYtDlp{stdout: `{"entries":[` + one + `,` + two + `,` + bad + `]}`},
			want:      []Metadata{wantOne},
			wantStats: MetadataSearchStats{RawEntryCount: 3, ValidMetadataCount: 2, InvalidPayloadDropCount: 1},
		},
		{
			name:  "no entries",
			limit: 5,
			fake:  fakeYtDlp{stdout: `{"entries":[]}`},
		},
		{
			name:      "valid stdout survives a failing command",
			limit:     5,
			fake:      fakeYtDlp{stdout: one + "\n" + two, stderr: "ERROR: [youtube] unavailable trailing candidate", exitCode: 1},
			want:      []Metadata{wantOne, wantTwo},
			wantStats: MetadataSearchStats{RawEntryCount: 2, ValidMetadataCount: 2},
		},
		{
			name:    "failing command without valid stdout",
			limit:   5,
			fake:    fakeYtDlp{stdout: bad, stderr: "ERROR: boom", exitCode: 1},
			wantErr: true,
		},
		{
			name:    "undecodable output",
			limit:   5,
			fake:    fakeYtDlp{stdout: `{"entries":[`},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("YTDLP_PROXY", tt.proxy)
			fake := tt.fake

			result, err := SearchMetadataWithStats(context.Background(), " lofi hip hop ", tt.limit, fake.command())

			want := []string{"yt-dlp"}
			if tt.proxy != "" {
				want = append(want, "--proxy", tt.proxy)
			}
			want = append(want,
				"--ignore-config", "--no-cache-dir", "--remote-components", "ejs:github",
				"--flat-playlist", "--dump-json", "--no-playlist", "--skip-download",
				fmt.Sprintf("ytsearch%d:lofi hip hop", tt.limit),
			)
			if len(fake.calls) != 1 || !slices.Equal(fake.calls[0], want) {
				t.Fatalf("yt-dlp calls = %q, want one call with %q", fake.calls, want)
			}
			if tt.wantErr {
				if err == nil {
					t.Fatalf("SearchMetadataWithStats = %+v, want an error", result)
				}
				return
			}
			if err != nil {
				t.Fatalf("SearchMetadataWithStats returned error: %v", err)
			}
			if !slices.Equal(result.Results, tt.want) || result.Stats != tt.wantStats {
				t.Fatalf("SearchMetadataWithStats = %+v, want results %+v and stats %+v", result, tt.want, tt.wantStats)
			}
		})
	}
}

func TestSearchMetadataRejectsQueriesBeforeYtDlp(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "")
	tests := []struct {
		query string
		limit int
	}{
		{query: "", limit: 5},
		{query: "   ", limit: 5},
		{query: "https://www.youtube.com/watch?v=dQw4w9WgXcQ", limit: 5},
		{query: " http://example.com", limit: 5},
		{query: "lofi", limit: 0},
		{query: "lofi", limit: -1},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%q/%d", tt.query, tt.limit), func(t *testing.T) {
			fake := &fakeYtDlp{stdout: `{"entries":[]}`}

			_, err := SearchMetadataWithStats(context.Background(), tt.query, tt.limit, fake.command())

			if err == nil || len(fake.calls) != 0 {
				t.Fatalf("SearchMetadataWithStats error = %v, calls = %q; want an error before yt-dlp runs", err, fake.calls)
			}
		})
	}
}

var metadataOperations = []struct {
	name        string
	wantContext string
	run         func(context.Context, MetadataCommand) error
}{
	{
		name:        "resolve",
		wantContext: "yt-dlp metadata command failed",
		run: func(ctx context.Context, command MetadataCommand) error {
			_, err := ResolveMetadata(ctx, "https://www.youtube.com/watch?v=SECRET_VIDEO_ID", command)
			return err
		},
	},
	{
		name:        "search",
		wantContext: "yt-dlp metadata search command failed",
		run: func(ctx context.Context, command MetadataCommand) error {
			_, err := SearchMetadataWithStats(ctx, "private song title", 5, command)
			return err
		},
	},
}

func TestMetadataCommandRejectsInvalidProxyBeforeYtDlp(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "socks5h://user:pass@127.0.0.1:18081")
	for _, operation := range metadataOperations {
		t.Run(operation.name, func(t *testing.T) {
			fake := &fakeYtDlp{stdout: videoPayload(testVideoURL, "unexpected")}

			err := operation.run(context.Background(), fake.command())

			if !errors.Is(err, ytdlp.ErrInvalidProxyURL) || len(fake.calls) != 0 {
				t.Fatalf("error = %v, calls = %q; want ErrInvalidProxyURL before yt-dlp runs", err, fake.calls)
			}
		})
	}
}

func TestMetadataCommandFailuresAreClassifiedWithoutLeakingOutput(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "")
	tests := []struct {
		name       string
		fake       fakeYtDlp
		raw        string
		wantErr    error
		wantDetail string
		wantStatus string
	}{
		{
			name:       "bot verification",
			fake:       fakeYtDlp{stderr: "ERROR: [youtube] SECRET_VIDEO_ID: Sign in to confirm you’re not a bot. Use --cookies-from-browser or --cookies for the authentication.", exitCode: 1},
			wantErr:    ErrBotVerificationRequired,
			wantDetail: "bot verification required",
		},
		{
			name:       "country restriction",
			fake:       fakeYtDlp{stderr: "ERROR: [youtube] SECRET_VIDEO_ID: The uploader has not made this video available in your country", exitCode: 1},
			wantErr:    ErrCountryRestricted,
			wantDetail: "country restricted",
		},
		{
			name:       "private video sign-in is not bot verification",
			fake:       fakeYtDlp{stderr: "ERROR: [youtube] SECRET_VIDEO_ID: Private video. Sign in if you've been granted access to this video", exitCode: 1},
			wantDetail: "yt-dlp command failed",
		},
		{
			name:       "generic unavailability is not a country restriction",
			fake:       fakeYtDlp{stderr: "ERROR: [youtube] SECRET_VIDEO_ID: Video unavailable", exitCode: 1},
			wantDetail: "yt-dlp command failed",
		},
		{
			name:       "proxy failure with status",
			fake:       fakeYtDlp{stderr: "ERROR: [youtube] SECRET_VIDEO_ID: proxy route failed for https://music.youtube.com/watch?v=SECRET_VIDEO_ID&token=SECRET_TOKEN status 400 while resolving private song title at /tmp/poolbot/cookies.txt", exitCode: 1},
			wantDetail: "proxy route failed; status 400",
			wantStatus: "400",
		},
		{
			name:       "stdout carries the failure when stderr is empty",
			fake:       fakeYtDlp{stdout: "ERROR: [youtube] SECRET_VIDEO_ID: HTTP Error 429: Too Many Requests", exitCode: 1},
			wantDetail: "http error 429",
			wantStatus: "429",
		},
		{
			name:       "no output",
			fake:       fakeYtDlp{exitCode: 1},
			raw:        "exit status 1",
			wantDetail: "yt-dlp command failed",
		},
	}

	for _, tt := range tests {
		for _, operation := range metadataOperations {
			t.Run(tt.name+"/"+operation.name, func(t *testing.T) {
				fake := tt.fake

				err := operation.run(context.Background(), fake.command())

				var providerErr *ProviderCommandError
				if !errors.As(err, &providerErr) {
					t.Fatalf("error = %T %[1]v, want a ProviderCommandError", err)
				}
				for _, sentinel := range []error{ErrBotVerificationRequired, ErrCountryRestricted} {
					if got, want := errors.Is(err, sentinel), sentinel == tt.wantErr; got != want {
						t.Fatalf("errors.Is(%v, %v) = %t, want %t", err, sentinel, got, want)
					}
				}
				if !strings.Contains(err.Error(), operation.wantContext) {
					t.Fatalf("error = %q, want it to contain %q", err, operation.wantContext)
				}
				if providerErr.SafeDetail() != tt.wantDetail || providerErr.StatusCode() != tt.wantStatus {
					t.Fatalf("SafeDetail = %q, StatusCode = %q; want %q, %q", providerErr.SafeDetail(), providerErr.StatusCode(), tt.wantDetail, tt.wantStatus)
				}
				raw := tt.raw
				if raw == "" {
					raw = tt.fake.stderr + tt.fake.stdout
				}
				if sum := sha256.Sum256([]byte(raw)); providerErr.Fingerprint() != fmt.Sprintf("sha256:%x", sum[:8]) {
					t.Fatalf("Fingerprint = %q, want the hash of %q", providerErr.Fingerprint(), raw)
				}
				for _, secret := range []string{"SECRET", "private song title", "cookies", "music.youtube.com"} {
					if strings.Contains(err.Error(), secret) {
						t.Fatalf("error leaked %q: %q", secret, err)
					}
				}
			})
		}
	}
}

func TestMetadataCommandReportsContextCancellation(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "")
	for _, operation := range metadataOperations {
		t.Run(operation.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			fake := &fakeYtDlp{stderr: "ERROR: boom", exitCode: 1}

			err := operation.run(ctx, fake.command())

			if !errors.Is(err, context.Canceled) {
				t.Fatalf("error = %v, want context.Canceled", err)
			}
		})
	}
}
