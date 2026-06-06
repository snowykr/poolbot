package youtube

import "poolbot/internal/ytdlp"

func BuildMetadataArgs(url string) ([]string, error) {
	args := []string{
		"--ignore-config",
		"--dump-json",
		"--no-playlist",
		"--skip-download",
		url,
	}
	return ytdlp.AppendProxyArgs(args)
}
