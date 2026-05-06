package bot

type cleanupChannelTarget struct {
	raw     any
	GuildID string
	ID      string
	Name    string
}

func (t cleanupChannelTarget) taskKey() string {
	return t.GuildID + ":" + t.ID
}
