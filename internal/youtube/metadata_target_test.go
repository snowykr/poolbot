package youtube

import (
	"context"
	"errors"
	"os/exec"
	"slices"
	"testing"
)

func TestResolveMetadataRejectsMultiVideoURLsBeforeYtDlp(t *testing.T) {
	tests := []string{
		"https://www.youtube.com/@channel/videos",
		"https://www.youtube.com/@channel",
		"https://www.youtube.com/channel/UCuAXFkgsw1L7xaCfnd5JJOw",
		"https://www.youtube.com/c/channel/streams",
		"https://www.youtube.com/user/channel",
		"https://www.youtube.com/results?search_query=lofi",
		"https://www.youtube.com/feed/trending",
		"https://www.youtube.com/hashtag/lofi",
		"https://www.youtube.com/watch",
		"https://www.youtube.com/shorts",
		"https://www.youtube.com/",
		"https://youtu.be/",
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
			if !errors.Is(err, ErrUnsupportedURL) {
				t.Fatalf("ResolveMetadata error = %v, want ErrUnsupportedURL", err)
			}
			if called {
				t.Fatal("multi-video URL should be rejected before running yt-dlp")
			}
		})
	}
}

func TestResolveMetadataAcceptsSingleVideoURLForms(t *testing.T) {
	tests := []string{
		"https://www.youtube.com/watch?v=dQw4w9WgXcQ",
		"https://www.youtube.com/watch?v=dQw4w9WgXcQ&list=PLFgquLnL59alCl_2TQvOiD5Vgm1hCaGSI",
		"https://m.youtube.com/watch?v=dQw4w9WgXcQ",
		"https://music.youtube.com/watch?v=dQw4w9WgXcQ",
		"https://youtu.be/dQw4w9WgXcQ",
		"https://www.youtube.com/shorts/dQw4w9WgXcQ",
		"https://www.youtube.com/live/dQw4w9WgXcQ",
		"https://www.youtube.com/embed/dQw4w9WgXcQ",
		"https://www.youtube-nocookie.com/embed/dQw4w9WgXcQ",
		"https://www.youtube.com/v/dQw4w9WgXcQ",
		"https://www.youtube.com/clip/UgkxU2HSeGL_NvmDJ-nQJrlLwllwMDBdGZFs",
		"https://youtube.com/clip/UgkxU2HSeGL_NvmDJ-nQJrlLwllwMDBdGZFs?si=share",
	}
	for _, query := range tests {
		t.Run(query, func(t *testing.T) {
			_, err := ResolveMetadata(context.Background(), query, MetadataCommand{
				CommandContext: metadataCommandOutput(`{"webpage_url":"https://www.youtube.com/watch?v=dQw4w9WgXcQ","title":"ok"}`),
			})
			if err != nil {
				t.Fatalf("ResolveMetadata returned error: %v", err)
			}
		})
	}
}

func TestBuildMetadataArgsResolvesAtMostOneEntry(t *testing.T) {
	args, err := BuildMetadataArgs("https://www.youtube.com/watch?v=dQw4w9WgXcQ")
	if err != nil {
		t.Fatalf("BuildMetadataArgs returned error: %v", err)
	}
	index := slices.Index(args, "--playlist-items")
	if index < 0 || index+1 >= len(args) || args[index+1] != "1" {
		t.Fatalf("BuildMetadataArgs = %v, want --playlist-items 1", args)
	}
}
