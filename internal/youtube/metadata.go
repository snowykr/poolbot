package youtube

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
)

type Metadata struct {
	URL       string
	Title     string
	Duration  string
	Thumbnail string
	Uploader  string
	IsLive    bool
}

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

func ResolveMetadata(ctx context.Context, query string, command MetadataCommand) (Metadata, error) {
	if ctx == nil {
		return Metadata{}, fmt.Errorf("metadata context is nil")
	}
	target := metadataTarget(query)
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
	if metadata.Title == "" {
		metadata.Title = metadata.URL
	}
	return metadata, nil
}

func metadataTarget(query string) string {
	trimmed := strings.TrimSpace(query)
	if trimmed == "" {
		return ""
	}
	if strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		return trimmed
	}
	return "ytsearch1:" + trimmed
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
