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

func metadataCommandOutput(stdout string) func(context.Context, string, ...string) *exec.Cmd {
	return func(ctx context.Context, _ string, _ ...string) *exec.Cmd {
		return exec.CommandContext(ctx, "/bin/sh", "-c", "cat <<'JSON'\n"+stdout+"\nJSON")
	}
}
