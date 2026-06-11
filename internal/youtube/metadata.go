package youtube

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os/exec"
	"strconv"
	"strings"
)

// ErrUnsupportedURL reports a URL outside the supported YouTube host set.
var ErrUnsupportedURL = errors.New("unsupported youtube URL")

// ErrPlaylistURLUnsupported reports playlist URLs, which music playback does not
// support while it resolves only one track per command.
var ErrPlaylistURLUnsupported = errors.New("youtube playlist URL unsupported")

// ErrBotVerificationRequired reports YouTube rejecting yt-dlp as automated
// traffic and asking for sign-in or cookies.
var ErrBotVerificationRequired = errors.New("youtube bot verification required")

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
	WebpageURL     string            `json:"webpage_url"`
	OriginalURL    string            `json:"original_url"`
	URL            string            `json:"url"`
	Title          string            `json:"title"`
	DurationString string            `json:"duration_string"`
	Duration       json.RawMessage   `json:"duration"`
	Thumbnail      string            `json:"thumbnail"`
	Uploader       string            `json:"uploader"`
	IsLive         bool              `json:"is_live"`
	Entries        []metadataPayload `json:"entries"`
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
		return Metadata{}, classifyMetadataCommandError(message)
	}

	var payload metadataPayload
	if err := json.Unmarshal(stdout.Bytes(), &payload); err != nil {
		return Metadata{}, fmt.Errorf("decode yt-dlp metadata: %w", err)
	}
	metadata, err := metadataFromPayload(payload)
	if err != nil {
		return Metadata{}, err
	}
	return metadata, nil
}

// SearchMetadata resolves a keyword into up to limit validated YouTube metadata candidates.
func SearchMetadata(ctx context.Context, query string, limit int, command MetadataCommand) ([]Metadata, error) {
	if ctx == nil {
		return nil, fmt.Errorf("metadata context is nil")
	}
	query = strings.TrimSpace(query)
	if query == "" {
		return nil, fmt.Errorf("metadata query is empty")
	}
	if strings.HasPrefix(query, "http://") || strings.HasPrefix(query, "https://") {
		return nil, fmt.Errorf("metadata search query must be a keyword")
	}
	if limit <= 0 {
		return nil, fmt.Errorf("metadata search limit must be positive")
	}
	binary := strings.TrimSpace(command.Binary)
	if binary == "" {
		binary = "yt-dlp"
	}
	commandContext := command.CommandContext
	if commandContext == nil {
		commandContext = exec.CommandContext
	}
	args, err := BuildMetadataArgs(fmt.Sprintf("ytsearch%d:%s", limit, query))
	if err != nil {
		return nil, err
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
		return nil, classifyMetadataCommandError(message)
	}

	entries, err := decodeMetadataSearchPayloads(stdout.Bytes())
	if err != nil {
		return nil, err
	}
	results := make([]Metadata, 0, min(limit, len(entries)))
	for _, entry := range entries {
		metadata, err := metadataFromPayload(entry)
		if err != nil {
			continue
		}
		results = append(results, metadata)
		if len(results) >= limit {
			break
		}
	}
	return results, nil
}

func decodeMetadataSearchPayloads(raw []byte) ([]metadataPayload, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	entries := []metadataPayload{}
	for {
		var payload metadataPayload
		err := decoder.Decode(&payload)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("decode yt-dlp metadata search: %w", err)
		}
		if len(payload.Entries) > 0 {
			entries = append(entries, payload.Entries...)
			continue
		}
		entries = append(entries, payload)
	}
	return entries, nil
}

func metadataFromPayload(payload metadataPayload) (Metadata, error) {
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

func classifyMetadataCommandError(message string) error {
	metadataErr := fmt.Errorf("yt-dlp metadata: %s", message)
	if isBotVerificationMessage(message) {
		return fmt.Errorf("%w: %w", ErrBotVerificationRequired, metadataErr)
	}
	return metadataErr
}

func isBotVerificationMessage(message string) bool {
	normalized := strings.ToLower(message)
	return strings.Contains(normalized, "sign in to confirm") &&
		strings.Contains(normalized, "not a bot")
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
		if isPlaylistURL(trimmed) {
			return "", ErrPlaylistURLUnsupported
		}
		return trimmed, nil
	}
	return "ytsearch1:" + trimmed, nil
}

func isPlaylistURL(raw string) bool {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return false
	}
	path := strings.TrimRight(strings.ToLower(parsed.EscapedPath()), "/")
	if path == "/playlist" {
		return true
	}
	values := parsed.Query()
	if values.Get("list") == "" || values.Get("v") != "" || isYouTubeSingleVideoPath(parsed) {
		return false
	}
	return true
}

func isYouTubeSingleVideoPath(parsed *url.URL) bool {
	host := strings.TrimPrefix(strings.ToLower(parsed.Hostname()), "www.")
	path := strings.Trim(strings.ToLower(parsed.EscapedPath()), "/")
	if host == "youtu.be" {
		return path != "" && !strings.Contains(path, "/")
	}
	switch {
	case hasSingleVideoPathID(path, "shorts"):
		return true
	case hasSingleVideoPathID(path, "live"):
		return true
	case hasSingleVideoPathID(path, "embed"):
		id := singleVideoPathID(path, "embed")
		return id != "videoseries"
	case hasSingleVideoPathID(path, "v"):
		return true
	default:
		return false
	}
}

func hasSingleVideoPathID(path, prefix string) bool {
	return singleVideoPathID(path, prefix) != ""
}

func singleVideoPathID(path, prefix string) string {
	id, ok := strings.CutPrefix(path, prefix+"/")
	if !ok || id == "" || strings.Contains(id, "/") {
		return ""
	}
	return id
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
