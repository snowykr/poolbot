package youtube

import (
	"os"
	"strings"
	"testing"
)

func TestRuntimeImageInstallsYtDlp(t *testing.T) {
	data, err := os.ReadFile("../../Dockerfile")
	if err != nil {
		t.Fatalf("read Dockerfile: %v", err)
	}
	parts := strings.SplitN(string(data), "FROM debian:trixie-slim", 2)
	if len(parts) != 2 {
		t.Fatal("Dockerfile does not contain the runtime stage")
	}
	runtimeStage := parts[1]
	if !strings.Contains(runtimeStage, "yt-dlp") {
		t.Fatal("runtime image must install yt-dlp for music playback")
	}
}
