package bot

import (
	"strings"
	"testing"

	"poolbot/internal/music"
)

func TestRenderMusicPanelMessageShowsSanitizedPublicMetadata(t *testing.T) {
	snapshot := music.SessionSnapshot{
		Current: &music.Track{
			Title:         "Current https://example.com/watch?v=SECRET token=SECRET",
			Duration:      "3:21",
			Uploader:      "artist /tmp/poolbot/private.sock",
			RequestedByID: "user-1",
		},
		Queue: []music.Track{{
			Title:       "Next https://example.com/watch?v=SECRET",
			Duration:    "4:00",
			Uploader:    "artist 2 token=SECRET",
			RequestedBy: "tester",
		}},
		QueueGeneration: 7,
	}

	spec := renderMusicPanelMessage(snapshot)
	if len(spec.Embeds) != 1 {
		t.Fatalf("embeds = %d, want 1", len(spec.Embeds))
	}
	embed := spec.Embeds[0]
	if got := embed.Title; got != "Current http://<redacted_url> token=<redacted>" {
		t.Fatalf("embed title = %q, want sanitized current title", got)
	}
	if len(embed.Fields) < 2 {
		t.Fatalf("embed fields = %d, want at least 2", len(embed.Fields))
	}
	if got := embed.Fields[1].Name; got != "업로더" {
		t.Fatalf("uploader field name = %q, want 업로더", got)
	}
	if got := embed.Fields[1].Value; got != "artist <path>" {
		t.Fatalf("uploader field value = %q, want sanitized uploader", got)
	}
	if len(spec.Components) < 2 || spec.Components[1].StringSelect == nil || len(spec.Components[1].StringSelect.Options) != 1 {
		t.Fatalf("unexpected queue select: %+v", spec.Components)
	}
	option := spec.Components[1].StringSelect.Options[0]
	if got := option.Label; got != "1. Next http://<redacted_url>" {
		t.Fatalf("queue label = %q, want sanitized queue title", got)
	}
	if got := option.Description; got != "4:00 artist 2 token=<redacted> tester" {
		t.Fatalf("queue description = %q, want sanitized queue metadata", got)
	}
	publicText := strings.Join([]string{
		embed.Title,
		embed.Description,
		embed.Fields[0].Value,
		embed.Fields[1].Value,
		option.Label,
		option.Description,
	}, "\n")
	for _, unsafe := range []string{"SECRET", "https://example.com", "/tmp/poolbot/private.sock"} {
		if strings.Contains(publicText, unsafe) {
			t.Fatalf("panel public text leaked %q: %q", unsafe, publicText)
		}
	}
}

func TestRenderMusicPanelMessageOmitsUnsafeThumbnailURL(t *testing.T) {
	tests := []struct {
		name      string
		thumbnail string
	}{
		{name: "missing host", thumbnail: "https:///thumb.jpg"},
		{name: "unsupported scheme", thumbnail: "file:///tmp/poolbot/private.jpg"},
		{name: "credential-bearing url", thumbnail: "https://user:pass@example.com/thumb.jpg"},
		{name: "token query", thumbnail: "https://img.example.com/thumb.jpg?token=SECRET"},
		{name: "cookie query", thumbnail: "https://img.example.com/thumb.jpg?cookie=SECRET"},
		{name: "api key query", thumbnail: "https://img.example.com/thumb.jpg?api_key=SECRET"},
		{name: "signature query", thumbnail: "https://img.example.com/thumb.jpg?signature=SECRET"},
		{name: "short signature query", thumbnail: "https://img.example.com/thumb.jpg?sig=SECRET"},
		{name: "aws signature query", thumbnail: "https://img.example.com/thumb.jpg?X-Amz-Signature=SECRET"},
		{name: "fragment secret", thumbnail: "https://img.example.com/thumb.jpg#token=SECRET"},
		{name: "malformed semicolon query", thumbnail: "https://img.example.com/thumb.jpg?token=SECRET;foo=bar"},
		{name: "malformed percent escape query", thumbnail: "https://img.example.com/thumb.jpg?token=SECRET%ZZ"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			snapshot := music.SessionSnapshot{
				Current: &music.Track{
					Title:     "Song",
					Thumbnail: tt.thumbnail,
				},
			}

			spec := renderMusicPanelMessage(snapshot)

			if len(spec.Embeds) != 1 {
				t.Fatalf("embeds = %d, want 1", len(spec.Embeds))
			}
			if got := spec.Embeds[0].Thumbnail; got != "" {
				t.Fatalf("thumbnail = %q, want omitted unsafe thumbnail URL", got)
			}
		})
	}
}

func TestRenderMusicPanelMessageAllowsSafeThumbnailURLWithBenignQuery(t *testing.T) {
	const thumbnail = "https://img.example.com/thumb.jpg?width=480&height=360"
	snapshot := music.SessionSnapshot{
		Current: &music.Track{
			Title:     "Song",
			Thumbnail: thumbnail,
		},
	}

	spec := renderMusicPanelMessage(snapshot)

	if len(spec.Embeds) != 1 {
		t.Fatalf("embeds = %d, want 1", len(spec.Embeds))
	}
	if got := spec.Embeds[0].Thumbnail; got != thumbnail {
		t.Fatalf("thumbnail = %q, want safe thumbnail URL with benign query", got)
	}
}
