package youtube

import "poolbot/internal/ytdlp"

// BuildMetadataArgs builds yt-dlp arguments for metadata-only resolution.
func BuildMetadataArgs(url string) ([]string, error) {
	args := []string{
		"--ignore-config",
		"--no-cache-dir",
		"--remote-components", "ejs:github",
		"--dump-json",
		"--no-playlist",
		"--playlist-items", "1",
		"--skip-download",
		url,
	}
	return ytdlp.AppendProxyArgs(args)
}

// BuildSearchMetadataArgs builds yt-dlp arguments for search metadata resolution.
func BuildSearchMetadataArgs(url string) ([]string, error) {
	args := []string{
		"--ignore-config",
		"--no-cache-dir",
		"--remote-components", "ejs:github",
		"--flat-playlist",
		"--dump-json",
		"--no-playlist",
		"--skip-download",
		url,
	}
	return ytdlp.AppendProxyArgs(args)
}
