package music

import (
	"slices"
	"testing"
)

func TestSessionSnapshotActiveGuildIDsReturnsSessionGuilds(t *testing.T) {
	manager := NewSessionManager(nil)
	manager.sessions[" guild-2 "] = &guildSession{queue: NewQueue()}
	manager.sessions["guild-1"] = &guildSession{queue: NewQueue()}
	manager.sessions[" "] = &guildSession{queue: NewQueue()}

	guildIDs := manager.ActiveGuildIDs()

	if want := []string{"guild-1", "guild-2"}; !slices.Equal(guildIDs, want) {
		t.Fatalf("active guild IDs = %v, want %v", guildIDs, want)
	}
}

func TestSessionSnapshotActiveGuildIDsCopiesSessionGuilds(t *testing.T) {
	manager := NewSessionManager(nil)
	manager.sessions["guild-1"] = &guildSession{queue: NewQueue()}

	guildIDs := manager.ActiveGuildIDs()
	guildIDs[0] = "mutated"
	nextGuildIDs := manager.ActiveGuildIDs()

	if want := []string{"guild-1"}; !slices.Equal(nextGuildIDs, want) {
		t.Fatalf("active guild IDs after caller mutation = %v, want %v", nextGuildIDs, want)
	}
}
