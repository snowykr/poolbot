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
		"--skip-download",
		url,
	}
	return ytdlp.AppendProxyArgs(args)
}
