package bot

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"poolbot/internal/models"
)

func TestJournalReceiptConcurrentUpsertsAndDeletesPreserveRemainingEntries(t *testing.T) {
	tmpDir := t.TempDir()
	originalWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd returned error: %v", err)
	}
	defer func() { _ = os.Chdir(originalWD) }()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("Chdir returned error: %v", err)
	}

	b := newTestBot()
	b.listTTSRoleGrantJournalReceiptsFn = nil
	b.upsertTTSRoleGrantJournalReceiptFn = nil
	b.deleteTTSRoleGrantJournalReceiptFn = nil
	receiptA := &models.TTSRoleGrantReceipt{GuildID: "guild-1", UserID: "user-a", RoleID: "role-chat", State: models.TTSRoleGrantStatePending}
	receiptB := &models.TTSRoleGrantReceipt{GuildID: "guild-1", UserID: "user-b", RoleID: "role-chat", State: models.TTSRoleGrantStateAppliedUnconfirmed}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := b.upsertTTSRoleGrantJournalReceipt(receiptA); err != nil {
			t.Errorf("upsertTTSRoleGrantJournalReceipt(receiptA) returned error: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		if err := b.upsertTTSRoleGrantJournalReceipt(receiptB); err != nil {
			t.Errorf("upsertTTSRoleGrantJournalReceipt(receiptB) returned error: %v", err)
		}
	}()
	wg.Wait()

	receipts, err := b.listTTSRoleGrantJournalReceipts("guild-1")
	if err != nil {
		t.Fatalf("listTTSRoleGrantJournalReceipts returned error: %v", err)
	}
	if len(receipts) != 2 {
		t.Fatalf("expected two journal receipts after concurrent upserts, got %+v", receipts)
	}
	if err := b.deleteTTSRoleGrantJournalReceipt("guild-1", "user-a", "role-chat"); err != nil {
		t.Fatalf("deleteTTSRoleGrantJournalReceipt returned error: %v", err)
	}
	receipts, err = b.listTTSRoleGrantJournalReceipts("guild-1")
	if err != nil {
		t.Fatalf("listTTSRoleGrantJournalReceipts returned error after delete: %v", err)
	}
	if len(receipts) != 1 || receipts[0].UserID != "user-b" {
		t.Fatalf("expected journal delete to preserve remaining receipt, got %+v", receipts)
	}
}

func TestJournalReceiptUpsertNormalizesKeysBeforeReplacingExistingEntry(t *testing.T) {
	tmpDir := t.TempDir()
	originalWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd returned error: %v", err)
	}
	defer func() { _ = os.Chdir(originalWD) }()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("Chdir returned error: %v", err)
	}

	b := newTestBot()
	b.listTTSRoleGrantJournalReceiptsFn = nil
	b.upsertTTSRoleGrantJournalReceiptFn = nil
	b.deleteTTSRoleGrantJournalReceiptFn = nil

	if err := b.upsertTTSRoleGrantJournalReceipt(&models.TTSRoleGrantReceipt{GuildID: " guild-1 ", UserID: " user-1 ", RoleID: " role-chat ", State: models.TTSRoleGrantStatePending}); err != nil {
		t.Fatalf("first upsertTTSRoleGrantJournalReceipt returned error: %v", err)
	}
	if err := b.upsertTTSRoleGrantJournalReceipt(&models.TTSRoleGrantReceipt{GuildID: "guild-1", UserID: "user-1", RoleID: "role-chat", State: models.TTSRoleGrantStateAppliedUnconfirmed}); err != nil {
		t.Fatalf("second upsertTTSRoleGrantJournalReceipt returned error: %v", err)
	}

	receipts, err := b.listTTSRoleGrantJournalReceipts("guild-1")
	if err != nil {
		t.Fatalf("listTTSRoleGrantJournalReceipts returned error: %v", err)
	}
	if len(receipts) != 1 {
		t.Fatalf("expected one normalized journal receipt after logical overwrite, got %+v", receipts)
	}
	if receipts[0].GuildID != "guild-1" || receipts[0].UserID != "user-1" || receipts[0].RoleID != "role-chat" {
		t.Fatalf("expected normalized journal receipt identifiers, got %+v", receipts[0])
	}
	if receipts[0].State != models.TTSRoleGrantStateAppliedUnconfirmed {
		t.Fatalf("expected latest journal receipt state to win, got %+v", receipts[0])
	}
}

func TestJournalReceiptDeleteMatchesDiscordWhitespacePaddedStoredEntry(t *testing.T) {
	tmpDir := t.TempDir()
	originalWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("Getwd returned error: %v", err)
	}
	defer func() { _ = os.Chdir(originalWD) }()
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatalf("Chdir returned error: %v", err)
	}

	b := newTestBot()
	b.listTTSRoleGrantJournalReceiptsFn = nil
	b.upsertTTSRoleGrantJournalReceiptFn = nil
	b.deleteTTSRoleGrantJournalReceiptFn = nil
	if err := writeTTSRoleGrantJournal(ttsRoleGrantJournalPath(), []*models.TTSRoleGrantReceipt{{GuildID: " guild-1 ", UserID: " user-1 ", RoleID: " role-chat ", State: models.TTSRoleGrantStatePending}}); err != nil {
		t.Fatalf("writeTTSRoleGrantJournal returned error: %v", err)
	}

	if err := b.deleteTTSRoleGrantJournalReceipt("guild-1", "user-1", "role-chat"); err != nil {
		t.Fatalf("deleteTTSRoleGrantJournalReceipt returned error: %v", err)
	}

	receipts, err := readTTSRoleGrantJournal(ttsRoleGrantJournalPath())
	if err != nil {
		t.Fatalf("readTTSRoleGrantJournal returned error: %v", err)
	}
	if len(receipts) != 0 {
		t.Fatalf("expected delete to remove discord whitespace-padded journal entry, got %+v", receipts)
	}
}

func TestWriteTTSRoleGrantJournalRoundTripsReceipts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tts_role_grant_receipts.json")
	receipts := []*models.TTSRoleGrantReceipt{{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStatePending}}

	if err := writeTTSRoleGrantJournal(path, receipts); err != nil {
		t.Fatalf("writeTTSRoleGrantJournal returned error: %v", err)
	}
	stored, err := readTTSRoleGrantJournal(path)
	if err != nil {
		t.Fatalf("readTTSRoleGrantJournal returned error: %v", err)
	}
	if len(stored) != 1 || stored[0] == nil {
		t.Fatalf("expected one stored receipt after round trip, got %+v", stored)
	}
	if stored[0].GuildID != receipts[0].GuildID || stored[0].UserID != receipts[0].UserID || stored[0].RoleID != receipts[0].RoleID || stored[0].State != receipts[0].State {
		t.Fatalf("expected round-tripped receipt %+v, got %+v", receipts[0], stored[0])
	}
}

func TestWriteTTSRoleGrantJournalSyncFailureLeavesExistingFileUntouched(t *testing.T) {
	path := filepath.Join(t.TempDir(), "tts_role_grant_receipts.json")
	originalReceipts := []*models.TTSRoleGrantReceipt{{GuildID: "guild-1", UserID: "user-1", RoleID: "role-1", State: models.TTSRoleGrantStatePending}}
	if err := writeTTSRoleGrantJournal(path, originalReceipts); err != nil {
		t.Fatalf("initial writeTTSRoleGrantJournal returned error: %v", err)
	}

	originalSyncTempFile := syncTTSRoleGrantJournalTempFile
	syncTTSRoleGrantJournalTempFile = func(*os.File) error {
		return fmt.Errorf("sync failed")
	}
	t.Cleanup(func() {
		syncTTSRoleGrantJournalTempFile = originalSyncTempFile
	})

	replacementReceipts := []*models.TTSRoleGrantReceipt{{GuildID: "guild-1", UserID: "user-2", RoleID: "role-2", State: models.TTSRoleGrantStateAppliedUnconfirmed}}
	if err := writeTTSRoleGrantJournal(path, replacementReceipts); err == nil {
		t.Fatal("expected writeTTSRoleGrantJournal to fail when temp-file sync fails")
	}
	stored, err := readTTSRoleGrantJournal(path)
	if err != nil {
		t.Fatalf("readTTSRoleGrantJournal returned error after sync failure: %v", err)
	}
	if len(stored) != 1 || stored[0] == nil {
		t.Fatalf("expected original journal contents to remain after sync failure, got %+v", stored)
	}
	if stored[0].UserID != originalReceipts[0].UserID || stored[0].RoleID != originalReceipts[0].RoleID || stored[0].State != originalReceipts[0].State {
		t.Fatalf("expected sync failure to preserve original journal receipt %+v, got %+v", originalReceipts[0], stored[0])
	}
}
