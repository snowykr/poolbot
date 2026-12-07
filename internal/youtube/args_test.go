package youtube

import (
	"errors"
	"slices"
	"testing"
)

const testVideoURL = "https://www.youtube.com/watch?v=dQw4w9WgXcQ"

func TestBuildArgs(t *testing.T) {
	const proxy = "socks5h://127.0.0.1:18081"
	streamArgs := func(format string, tail ...string) []string {
		args := []string{"--ignore-config", "--no-cache-dir", "--remote-components", "ejs:github", "--no-warnings", "--no-playlist", "--format", format, "--output", "-"}
		return append(args, tail...)
	}
	tests := []struct {
		name  string
		proxy string
		build func() ([]string, error)
		want  []string
	}{
		{
			name:  "metadata",
			build: func() ([]string, error) { return BuildMetadataArgs(testVideoURL) },
			want:  []string{"--ignore-config", "--no-cache-dir", "--remote-components", "ejs:github", "--dump-json", "--no-playlist", "--playlist-items", "1", "--skip-download", testVideoURL},
		},
		{
			name:  "metadata through proxy",
			proxy: proxy,
			build: func() ([]string, error) { return BuildMetadataArgs(testVideoURL) },
			want:  []string{"--proxy", proxy, "--ignore-config", "--no-cache-dir", "--remote-components", "ejs:github", "--dump-json", "--no-playlist", "--playlist-items", "1", "--skip-download", testVideoURL},
		},
		{
			name:  "search through proxy",
			proxy: proxy,
			build: func() ([]string, error) { return BuildSearchMetadataArgs("ytsearch5:lofi") },
			want:  []string{"--proxy", proxy, "--ignore-config", "--no-cache-dir", "--remote-components", "ejs:github", "--flat-playlist", "--dump-json", "--no-playlist", "--skip-download", "ytsearch5:lofi"},
		},
		{
			name:  "stream prefers opus",
			build: func() ([]string, error) { return BuildStreamArgs(StreamRequest{URL: " " + testVideoURL + " "}) },
			want:  streamArgs("bestaudio[acodec=opus]/bestaudio", testVideoURL),
		},
		{
			name:  "stream through proxy with bitrate cap and seek",
			proxy: proxy,
			build: func() ([]string, error) {
				return BuildStreamArgs(StreamRequest{URL: testVideoURL, Bitrate: 128, SeekMS: 1500})
			},
			want: append([]string{"--proxy", proxy}, streamArgs(
				"bestaudio[acodec=opus][abr<=128]/bestaudio[abr<=128]/bestaudio[acodec=opus]/bestaudio",
				"--download-sections", "*1.5-inf", testVideoURL,
			)...),
		},
		{
			name:  "stream seek rounds to tenths of a second",
			build: func() ([]string, error) { return BuildStreamArgs(StreamRequest{URL: testVideoURL, SeekMS: 61_234}) },
			want:  streamArgs("bestaudio[acodec=opus]/bestaudio", "--download-sections", "*61.2-inf", testVideoURL),
		},
		{
			name: "stream ignores non-positive bitrate and seek",
			build: func() ([]string, error) {
				return BuildStreamArgs(StreamRequest{URL: testVideoURL, Bitrate: -1, SeekMS: -500})
			},
			want: streamArgs("bestaudio[acodec=opus]/bestaudio", testVideoURL),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("YTDLP_PROXY", tt.proxy)

			got, err := tt.build()

			if err != nil || !slices.Equal(got, tt.want) {
				t.Fatalf("args = %q, %v\nwant   %q", got, err, tt.want)
			}
		})
	}
}

func TestBuildArgsFailsOnInvalidProxy(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "ftp://127.0.0.1:21")
	builders := map[string]func() ([]string, error){
		"metadata": func() ([]string, error) { return BuildMetadataArgs(testVideoURL) },
		"search":   func() ([]string, error) { return BuildSearchMetadataArgs("ytsearch5:lofi") },
		"stream":   func() ([]string, error) { return BuildStreamArgs(StreamRequest{URL: testVideoURL}) },
	}
	for name, build := range builders {
		if _, err := build(); err == nil {
			t.Fatalf("%s args built with an invalid proxy", name)
		}
	}
}

func TestBuildStreamArgsRejectsUnsupportedURL(t *testing.T) {
	for _, url := range []string{
		"",
		"https://example.com/watch?v=dQw4w9WgXcQ",
		"http://localhost:8080/audio",
		"http://127.0.0.1/audio",
		"file:///tmp/audio",
		"ftp://www.youtube.com/watch?v=dQw4w9WgXcQ",
	} {
		t.Run(url, func(t *testing.T) {
			_, err := BuildStreamArgs(StreamRequest{URL: url})
			if !errors.Is(err, ErrUnsupportedURL) {
				t.Fatalf("BuildStreamArgs error = %v, want ErrUnsupportedURL", err)
			}
		})
	}
}
