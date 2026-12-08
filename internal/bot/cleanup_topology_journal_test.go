package bot

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func openTestCleanupTopologyJournal(t *testing.T, dir string) *cleanupTopologyJournal {
	t.Helper()
	journal, err := openCleanupTopologyJournal(dir)
	if err != nil {
		t.Fatalf("open journal: %v", err)
	}
	return journal
}

func recordTestCleanupTopologyJournal(t *testing.T, journal *cleanupTopologyJournal, scope cleanupTopologyScope) cleanupTopologyJournalEntry {
	t.Helper()
	entry, err := newCleanupTopologyJournalEntry(scope)
	if err != nil {
		t.Fatalf("prepare journal scope %+v: %v", scope, err)
	}
	if err := journal.record(entry); err != nil {
		t.Fatalf("record journal scope %+v: %v", scope, err)
	}
	return entry
}

func requireCleanupTopologyJournalPending(t *testing.T, journal *cleanupTopologyJournal, want ...cleanupTopologyJournalEntry) {
	t.Helper()
	entries, err := journal.pending()
	if err != nil {
		t.Fatalf("list pending journal markers: %v", err)
	}
	if len(entries) != len(want) {
		t.Fatalf("pending markers = %+v, want %+v", entries, want)
	}
	for _, entry := range want {
		if !slices.Contains(entries, entry) {
			t.Fatalf("pending markers = %+v, missing %+v", entries, entry)
		}
	}
}

func TestCleanupTopologyJournalRecordReopenAndExactAck(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "topology")
	journal := openTestCleanupTopologyJournal(t, dir)
	guild := recordTestCleanupTopologyJournal(t, journal, cleanupTopologyScope{guildID: "321"})
	channelScope := cleanupTopologyScope{guildID: "321", channelID: "18446744073709551615"}
	first := recordTestCleanupTopologyJournal(t, journal, channelScope)
	second := recordTestCleanupTopologyJournal(t, journal, channelScope)
	if first.name == second.name {
		t.Fatal("duplicate scopes share a receipt marker")
	}
	if err := journal.record(first); err != nil {
		t.Fatalf("retry the same marker: %v", err)
	}
	journal = openTestCleanupTopologyJournal(t, dir)
	requireCleanupTopologyJournalPending(t, journal, guild, first, second)
	wrongScope := cleanupTopologyJournalEntry{scope: guild.scope, name: first.name}
	if err := journal.ack(wrongScope); err == nil {
		t.Fatal("ack accepted a marker for a different scope")
	}
	traversal := cleanupTopologyJournalEntry{scope: first.scope, name: "../topology/" + first.name}
	if err := journal.ack(traversal); err == nil {
		t.Fatal("ack accepted a non-basename receipt marker")
	}
	requireCleanupTopologyJournalPending(t, journal, guild, first, second)
	if err := journal.ack(first); err != nil {
		t.Fatalf("ack first marker: %v", err)
	}
	if err := journal.ack(first); err != nil {
		t.Fatalf("retry ack of removed marker: %v", err)
	}
	journal = openTestCleanupTopologyJournal(t, dir)
	requireCleanupTopologyJournalPending(t, journal, guild, second)
	if err := journal.ack(first); err != nil {
		t.Fatalf("retry ack after reopen: %v", err)
	}
	requireCleanupTopologyJournalPending(t, journal, guild, second)
}

func TestCleanupTopologyJournalRejectsInvalidScopesWithoutRecording(t *testing.T) {
	journal := openTestCleanupTopologyJournal(t, filepath.Join(t.TempDir(), "topology"))
	for _, id := range []string{"", "0", "023", "+23", "-23", " 23", "23/1", "２３", "18446744073709551616"} {
		scope := cleanupTopologyScope{guildID: id}
		if _, err := newCleanupTopologyJournalEntry(scope); err == nil {
			t.Errorf("record accepted invalid guild ID %q", id)
		}
		if id == "" {
			continue // Empty is valid only for the channel field.
		}
		channel := cleanupTopologyScope{guildID: "321", channelID: id}
		if _, err := newCleanupTopologyJournalEntry(channel); err == nil {
			t.Errorf("record accepted invalid channel ID %q", id)
		}
	}
	requireCleanupTopologyJournalPending(t, journal)
}

func TestCleanupTopologyJournalRejectsCorruptMarkersWithoutDiscardingEvidence(t *testing.T) {
	const nonce = "00000000000000000000000000000001"
	const marker = "retire-321-400-" + nonce
	for _, tc := range []struct {
		name   string
		marker string
		make   func(string) error
	}{
		{name: "unrelated", marker: "unrelated", make: writeEmptyCleanupTopologyTestFile},
		{name: "invalid nonce", marker: "retire-321-400-x" + nonce[1:], make: writeEmptyCleanupTopologyTestFile},
		{name: "invalid guild", marker: "retire-0321--" + nonce, make: writeEmptyCleanupTopologyTestFile},
		{name: "invalid channel", marker: "retire-321-0-" + nonce, make: writeEmptyCleanupTopologyTestFile},
		{name: "directory", marker: marker, make: func(path string) error { return os.Mkdir(path, 0700) }},
		{name: "nonempty file", marker: marker, make: func(path string) error { return os.WriteFile(path, []byte("bad"), 0600) }},
		{name: "symlink", marker: marker, make: func(path string) error {
			target := filepath.Join(filepath.Dir(filepath.Dir(path)), "outside")
			if err := writeEmptyCleanupTopologyTestFile(target); err != nil {
				return err
			}
			return os.Symlink(target, path)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "topology")
			journal := openTestCleanupTopologyJournal(t, dir)
			valid := recordTestCleanupTopologyJournal(t, journal, cleanupTopologyScope{guildID: "1"})
			path := filepath.Join(dir, tc.marker)
			if err := tc.make(path); err != nil {
				t.Fatal(err)
			}
			if pending, err := journal.pending(); err == nil || len(pending) != 0 {
				t.Fatalf("pending = %+v, %v; want failure without a partial list", pending, err)
			}
			if err := journal.ack(cleanupTopologyJournalEntry{scope: cleanupTopologyScope{guildID: "321", channelID: "400"}, name: tc.marker}); err == nil {
				t.Fatal("ack accepted an invalid marker")
			}
			if _, err := os.Lstat(path); err != nil {
				t.Fatalf("invalid marker was not preserved: %v", err)
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			requireCleanupTopologyJournalPending(t, journal, valid)
		})
	}
}

func writeEmptyCleanupTopologyTestFile(path string) error {
	return os.WriteFile(path, nil, 0600)
}

func TestCleanupTopologyJournalRejectsNonwritableDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "topology")
	if err := os.Mkdir(dir, 0500); err != nil {
		t.Fatal(err)
	}
	journal, err := openCleanupTopologyJournal(dir)
	if journal != nil || err == nil {
		t.Fatalf("open mode 0500 journal = %v, %v; want startup rejection", journal, err)
	}
}

func TestCleanupTopologyJournalRequiresPreexistingParent(t *testing.T) {
	parent := filepath.Join(t.TempDir(), "missing")
	journal, err := openCleanupTopologyJournal(filepath.Join(parent, "topology"))
	if journal != nil || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("open with missing parent = %v, %v; want not exist", journal, err)
	}
	if _, err := os.Stat(parent); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("parent stat = %v; want not exist", err)
	}
}
