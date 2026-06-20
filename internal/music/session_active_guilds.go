package music

import (
	"sort"
	"strings"
)

// ActiveGuildIDs returns the guild IDs that currently have manager sessions.
func (m *SessionManager) ActiveGuildIDs() []string {
	if m == nil {
		return nil
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	guildIDs := make([]string, 0, len(m.sessions))
	for guildID := range m.sessions {
		if guildID = strings.TrimSpace(guildID); guildID != "" {
			guildIDs = append(guildIDs, guildID)
		}
	}
	sort.Strings(guildIDs)
	return guildIDs
}
