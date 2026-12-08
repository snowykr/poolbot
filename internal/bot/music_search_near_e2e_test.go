package bot

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	disgobot "github.com/disgoorg/disgo/bot"
	disgodiscord "github.com/disgoorg/disgo/discord"
	disgoevents "github.com/disgoorg/disgo/events"
	disgorest "github.com/disgoorg/disgo/rest"
	"github.com/joho/godotenv"
	"poolbot/internal/models"
)

func TestMusicPanelKeywordSearchActualEnvNearE2E(t *testing.T) {
	if os.Getenv("POOLBOT_MUSIC_ACTUAL_ENV_SEARCH_PROBE") != "true" {
		t.Skip("set POOLBOT_MUSIC_ACTUAL_ENV_SEARCH_PROBE=true to run the actual-env yt-dlp search probe")
	}
	loadActualEnvProbeDotEnv(t)
	if strings.TrimSpace(os.Getenv("YTDLP_PROXY")) == "" {
		t.Fatal("YTDLP_PROXY is required for the actual-env music search e2e probe")
	}

	channelID := "654"
	panelID := "777"
	query := strings.TrimSpace(os.Getenv("POOLBOT_MUSIC_SEARCH_PROBE_QUERY"))
	if query == "" {
		query = "lofi hip hop"
	}
	installActualEnvYtDlp(t)

	rawInteraction := strings.ReplaceAll(`{
		"id":"1",
		"type":5,
		"application_id":"999",
		"token":"token-1",
		"version":1,
		"guild_id":"321",
		"channel":{"id":"654","type":0,"name":"music"},
		"member":{"user":{"id":"111","username":"listener"},"roles":[],"permissions":"0"},
		"message":{"id":"777","channel_id":"654","content":"","author":{"id":"999","username":"poolbot","bot":true},"timestamp":"2026-06-11T00:00:00.000000+00:00","edited_timestamp":null,"tts":false,"mention_everyone":false,"mentions":[],"mention_roles":[],"attachments":[],"embeds":[],"pinned":false,"type":0},
		"data":{"custom_id":"music:add_modal","components":[{"type":1,"components":[{"type":4,"custom_id":"query","style":1,"label":"검색어 또는 URL","value":"QUERY_PLACEHOLDER","required":true}]}]}
	}`, "QUERY_PLACEHOLDER", query)
	var interaction disgodiscord.ModalSubmitInteraction
	if err := json.Unmarshal([]byte(rawInteraction), &interaction); err != nil {
		t.Fatalf("failed to decode disgo modal submit interaction: %v", err)
	}

	fakeClient := &stubDisgoRESTClient{}
	client := &disgobot.Client{Rest: disgorest.New(fakeClient)}
	event := &disgoevents.ModalSubmitInteractionCreate{
		GenericEvent:           disgoevents.NewGenericEvent(client, 0, 0),
		ModalSubmitInteraction: interaction,
		Respond: func(responseType disgodiscord.InteractionResponseType, data disgodiscord.InteractionResponseData, _ ...disgorest.RequestOpt) error {
			if responseType != disgodiscord.InteractionResponseTypeDeferredCreateMessage {
				t.Fatalf("expected deferred create response, got %v", responseType)
			}
			return nil
		},
	}

	logs := captureBotLogsAtLevel(t, "info", func() {
		b := newTestBot()
		b.getMusicPanelConfigFn = func(string) (*models.MusicChannel, error) {
			return &models.MusicChannel{GuildID: "321", ChannelID: &channelID, PanelMessageID: &panelID, ConfigGeneration: 1, Enabled: true}, nil
		}
		b.currentMusicUserVoiceChannelIDFn = func(string, string) string { return "voice-1" }

		b.handleMusicPanelModalSubmit(newDisgoModalSubmitInteractionHandle(event), musicPanelModalDataFromDisgo(event))
		waitForBackgroundWork(t, b)
	})
	t.Logf("captured logs:\n%s", logs)

	for _, want := range []string{`event="music_search"`, `action="search_tracks"`, `source="panel_initial_keyword"`, `duration_ms="`} {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected %q in logs %q", want, logs)
		}
	}
	if strings.Contains(logs, `executable file not found`) {
		t.Fatalf("actual-env probe did not run yt-dlp; logs %q", logs)
	}
	if !strings.Contains(logs, `outcome="search_success"`) && !strings.Contains(logs, `youtube bot verification required`) && !strings.Contains(logs, `context deadline exceeded`) {
		t.Fatalf("expected terminal music_search outcome in logs %q", logs)
	}
}

func TestMusicSearchActualEnvProbeLoadsProxyFromDotEnv(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "")
	// godotenv will not replace a variable that is set, even if it is empty.
	if err := os.Unsetenv("YTDLP_PROXY"); err != nil {
		t.Fatalf("unset YTDLP_PROXY: %v", err)
	}
	tempDir := t.TempDir()
	packageDir := filepath.Join(tempDir, "internal", "bot")
	if err := os.MkdirAll(packageDir, 0o755); err != nil {
		t.Fatalf("create package dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(tempDir, ".env"), []byte("YTDLP_PROXY=socks5h://host.docker.internal:18081\n"), 0o600); err != nil {
		t.Fatalf("write .env: %v", err)
	}
	t.Chdir(packageDir)

	loadActualEnvProbeDotEnv(t)

	if got := os.Getenv("YTDLP_PROXY"); got != "socks5h://host.docker.internal:18081" {
		t.Fatalf("YTDLP_PROXY = %q, want .env proxy", got)
	}
}

func TestMusicSearchActualEnvProbeDockerWrapperCarriesProxyEnvAndHostGateway(t *testing.T) {
	tempDir := t.TempDir()
	capturePath := filepath.Join(tempDir, "docker-calls")
	fakeDocker := `#!/bin/sh
printf '%s\000' "$YTDLP_PROXY" "$@" >> "$POOLBOT_TEST_DOCKER_CAPTURE"
`
	if err := os.WriteFile(filepath.Join(tempDir, "docker"), []byte(fakeDocker), 0o755); err != nil {
		t.Fatalf("write fake docker: %v", err)
	}
	const proxy = "socks5h://proxy.example.invalid:18081"
	t.Setenv("PATH", tempDir)
	t.Setenv("POOLBOT_TEST_DOCKER_CAPTURE", capturePath)
	t.Setenv("YTDLP_PROXY", proxy)

	installActualEnvYtDlp(t)
	args := []string{"--dump-json", "ytsearch1:lofi hip hop & jazz", ""}
	if output, err := exec.Command("yt-dlp", args...).CombinedOutput(); err != nil {
		t.Fatalf("run yt-dlp wrapper: %v output=%s", err, output)
	}

	recorded, err := os.ReadFile(capturePath)
	if err != nil {
		t.Fatalf("read fake docker calls: %v", err)
	}
	got := strings.Split(strings.TrimSuffix(string(recorded), "\x00"), "\x00")
	want := []string{
		proxy, "image", "inspect", "poolbot:music-runtime-qa",
		proxy, "run", "--rm", "--network", "host", "--add-host", "host.docker.internal:host-gateway",
		"-e", "YTDLP_PROXY", "--entrypoint", "yt-dlp", "poolbot:music-runtime-qa",
	}
	want = append(want, args...)
	if !slices.Equal(got, want) {
		t.Fatalf("fake docker captured %q, want %q (ambient proxy followed by argv for each call)", got, want)
	}
}

func loadActualEnvProbeDotEnv(t *testing.T) {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("get current directory: %v", err)
	}
	for {
		envPath := filepath.Join(dir, ".env")
		if _, statErr := os.Stat(envPath); statErr == nil {
			if loadErr := godotenv.Load(envPath); loadErr != nil {
				t.Fatalf("load %s: %v", envPath, loadErr)
			}
			return
		} else if !os.IsNotExist(statErr) {
			t.Fatalf("stat %s: %v", envPath, statErr)
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return
		}
		dir = parent
	}
}

func installActualEnvYtDlp(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("yt-dlp"); err == nil {
		return
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Fatalf("yt-dlp is required for actual-env music search probe, and docker fallback is unavailable: %v", err)
	}
	if output, err := exec.Command("docker", "image", "inspect", "poolbot:music-runtime-qa").CombinedOutput(); err != nil {
		t.Fatalf("yt-dlp is required for actual-env music search probe; build poolbot:music-runtime-qa first: %v output=%s", err, output)
	}
	tempDir := t.TempDir()
	wrapperPath := filepath.Join(tempDir, "yt-dlp")
	if err := os.WriteFile(wrapperPath, []byte(actualEnvYtDlpDockerWrapperScript()), 0o755); err != nil {
		t.Fatalf("write yt-dlp docker wrapper: %v", err)
	}
	t.Setenv("PATH", tempDir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func actualEnvYtDlpDockerWrapperScript() string {
	return "#!/bin/sh\nexec docker run --rm --network host --add-host host.docker.internal:host-gateway -e YTDLP_PROXY --entrypoint yt-dlp poolbot:music-runtime-qa \"$@\"\n"
}
