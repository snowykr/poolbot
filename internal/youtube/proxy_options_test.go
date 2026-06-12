package youtube

import (
	"testing"
)

func TestYtDlpFallbackAddsProxyArgs(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "socks5h://127.0.0.1:18081")

	args, err := BuildMetadataArgs("https://www.youtube.com/watch?v=dQw4w9WgXcQ")
	if err != nil {
		t.Fatalf("BuildMetadataArgs returned error: %v", err)
	}

	wantPrefix := []string{"--proxy", "socks5h://127.0.0.1:18081"}
	if len(args) < len(wantPrefix) {
		t.Fatalf("args = %v, want proxy prefix", args)
	}
	for i, want := range wantPrefix {
		if args[i] != want {
			t.Fatalf("args[%d] = %q, want %q; all args=%v", i, args[i], want, args)
		}
	}
}

func TestBuildMetadataArgsDisablesYtDlpCache(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "")

	args, err := BuildMetadataArgs("https://www.youtube.com/watch?v=dQw4w9WgXcQ")
	if err != nil {
		t.Fatalf("BuildMetadataArgs returned error: %v", err)
	}

	for _, arg := range args {
		if arg == "--no-cache-dir" {
			return
		}
	}
	t.Fatalf("BuildMetadataArgs = %v, want --no-cache-dir", args)
}

func TestBuildMetadataArgsEnablesRemoteEJSComponents(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "")

	args, err := BuildMetadataArgs("https://www.youtube.com/watch?v=dQw4w9WgXcQ")
	if err != nil {
		t.Fatalf("BuildMetadataArgs returned error: %v", err)
	}

	if !containsAdjacentArgs(args, "--remote-components", "ejs:github") {
		t.Fatalf("BuildMetadataArgs = %v, want --remote-components ejs:github", args)
	}
}

func TestBuildSearchMetadataArgsUsesFlatPlaylist(t *testing.T) {
	t.Setenv("YTDLP_PROXY", "socks5h://127.0.0.1:18081")

	args, err := BuildSearchMetadataArgs("ytsearch5:lofi")
	if err != nil {
		t.Fatalf("BuildSearchMetadataArgs returned error: %v", err)
	}

	if !containsAdjacentArgs(args, "--proxy", "socks5h://127.0.0.1:18081") {
		t.Fatalf("BuildSearchMetadataArgs = %v, want proxy args", args)
	}
	if !containsArg(args, "--flat-playlist") {
		t.Fatalf("BuildSearchMetadataArgs = %v, want --flat-playlist", args)
	}
	if !containsAdjacentArgs(args, "--remote-components", "ejs:github") {
		t.Fatalf("BuildSearchMetadataArgs = %v, want --remote-components ejs:github", args)
	}
}

func containsAdjacentArgs(args []string, key, value string) bool {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == key && args[i+1] == value {
			return true
		}
	}
	return false
}

func containsArg(args []string, value string) bool {
	for _, arg := range args {
		if arg == value {
			return true
		}
	}
	return false
}
