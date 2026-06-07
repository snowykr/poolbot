package youtube

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os/exec"
	"strconv"
	"strings"
)

// ErrUnsupportedURL reports a URL outside the supported YouTube host set.
var ErrUnsupportedURL = errors.New("unsupported youtube URL")

// Metadata contains the resolved YouTube track details used by music playback.
type Metadata struct {
	URL       string
	Title     string
	Duration  string
	Thumbnail string
	Uploader  string
	IsLive    bool
}

// MetadataCommand configures the yt-dlp metadata command invocation.
type MetadataCommand struct {
	Binary         string
	CommandContext func(context.Context, string, ...string) *exec.Cmd
}

type metadataPayload struct {
	WebpageURL     string          `json:"webpage_url"`
	OriginalURL    string          `json:"original_url"`
	URL            string          `json:"url"`
	Title          string          `json:"title"`
	DurationString string          `json:"duration_string"`
	Duration       json.RawMessage `json:"duration"`
	Thumbnail      string          `json:"thumbnail"`
	Uploader       string          `json:"uploader"`
	IsLive         bool            `json:"is_live"`
}

// ResolveMetadata resolves a query or YouTube URL into validated track metadata.
func ResolveMetadata(ctx context.Context, query string, command MetadataCommand) (Metadata, error) {
	if ctx == nil {
		return Metadata{}, fmt.Errorf("metadata context is nil")
	}
	target, err := metadataTarget(query)
	if err != nil {
		return Metadata{}, err
	}
	if target == "" {
		return Metadata{}, fmt.Errorf("metadata query is empty")
	}
	binary := strings.TrimSpace(command.Binary)
	if binary == "" {
		binary = "yt-dlp"
	}
	commandContext := command.CommandContext
	if commandContext == nil {
		commandContext = exec.CommandContext
	}
	args, err := BuildMetadataArgs(target)
	if err != nil {
		return Metadata{}, err
	}
	cmd := commandContext(ctx, binary, args...)
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		message := strings.TrimSpace(stderr.String())
		if message == "" {
			message = err.Error()
		}
		return Metadata{}, fmt.Errorf("yt-dlp metadata: %s", message)
	}

	var payload metadataPayload
	if err := json.Unmarshal(stdout.Bytes(), &payload); err != nil {
		return Metadata{}, fmt.Errorf("decode yt-dlp metadata: %w", err)
	}
	metadata := Metadata{
		URL:       firstNonEmpty(payload.WebpageURL, payload.OriginalURL, payload.URL),
		Title:     strings.TrimSpace(payload.Title),
		Duration:  firstNonEmpty(payload.DurationString, metadataDurationString(payload.Duration)),
		Thumbnail: strings.TrimSpace(payload.Thumbnail),
		Uploader:  strings.TrimSpace(payload.Uploader),
		IsLive:    payload.IsLive,
	}
	if metadata.URL == "" {
		return Metadata{}, fmt.Errorf("yt-dlp metadata URL is empty")
	}
	if err := validateYouTubeURL(metadata.URL); err != nil {
		return Metadata{}, err
	}
	if metadata.Title == "" {
		metadata.Title = metadata.URL
	}
	return metadata, nil
}

func metadataTarget(query string) (string, error) {
	trimmed := strings.TrimSpace(query)
	if trimmed == "" {
		return "", nil
	}
	if strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		if err := validateYouTubeURL(trimmed); err != nil {
			return "", err
		}
		return trimmed, nil
	}
	return "ytsearch1:" + trimmed, nil
}

func validateYouTubeURL(raw string) error {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrUnsupportedURL, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("%w: unsupported scheme %q", ErrUnsupportedURL, parsed.Scheme)
	}
	host := strings.TrimSuffix(strings.ToLower(parsed.Hostname()), ".")
	if host == "" || isPrivateOrLocalHost(host) || !isYouTubeHost(host) {
		return fmt.Errorf("%w: host %q is not allowed", ErrUnsupportedURL, host)
	}
	return nil
}

func isYouTubeHost(host string) bool {
	switch host {
	case "youtube.com", "www.youtube.com", "m.youtube.com", "music.youtube.com", "youtu.be", "www.youtu.be", "youtube-nocookie.com", "www.youtube-nocookie.com":
		return true
	default:
		return strings.HasSuffix(host, ".youtube.com") || strings.HasSuffix(host, ".youtube-nocookie.com")
	}
}

func isPrivateOrLocalHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified()
}

func metadataDurationString(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var secondsFloat float64
	if err := json.Unmarshal(raw, &secondsFloat); err == nil && secondsFloat > 0 {
		return strconv.Itoa(int(secondsFloat))
	}
	var secondsString string
	if err := json.Unmarshal(raw, &secondsString); err == nil {
		return strings.TrimSpace(secondsString)
	}
	return ""
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		trimmed := strings.TrimSpace(value)
		if trimmed != "" {
			return trimmed
		}
	}
	return ""
}
