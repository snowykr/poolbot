package bot

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

// cleanupTopologyJournal stores one empty marker per removal receipt. The
// marker name contains the entire receipt, so exclusive creation does not
// expose a partially written payload to recovery.
//
// The caller owns the private directory. The path must remain stable, and
// the filesystem must honor exclusive creation and file and directory Sync. A process crash is
// covered only after record succeeds; an unsuccessful or interrupted record
// can still leave a replayable marker. A crash before ack succeeds may replay
// an already applied retirement.
type cleanupTopologyJournal struct {
	dir        string
	mu         sync.Mutex // Serializes marker operations and write retries.
	unrecorded map[cleanupTopologyJournalEntry]struct{}
}

type cleanupTopologyJournalEntry struct {
	scope cleanupTopologyScope
	name  string
}

const cleanupTopologyMarkerPrefix = "retire-"

// openCleanupTopologyJournal creates only the journal directory. Its parent
// must already exist and be durably provisioned by the caller. Sync the
// parent even on reopen: a previous creation may have failed at that sync.
func openCleanupTopologyJournal(dir string) (*cleanupTopologyJournal, error) {
	if dir == "" {
		return nil, errors.New("missing cleanup topology journal directory")
	}
	dir = filepath.Clean(dir)
	parent, err := os.Open(filepath.Dir(dir))
	if err != nil {
		return nil, fmt.Errorf("open cleanup topology journal parent: %w", err)
	}
	defer func() { _ = parent.Close() }()

	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, fmt.Errorf("create cleanup topology journal directory: %w", err)
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, fmt.Errorf("inspect cleanup topology journal directory: %w", err)
	}
	if !info.IsDir() || info.Mode().Perm() != 0700 {
		return nil, errors.New("cleanup topology journal requires a private, writable directory (0700)")
	}
	if err := syncCleanupTopologyDirectory(dir); err != nil {
		return nil, fmt.Errorf("sync cleanup topology journal directory: %w", err)
	}
	if err := parent.Sync(); err != nil {
		return nil, fmt.Errorf("sync cleanup topology journal parent: %w", err)
	}
	return &cleanupTopologyJournal{dir: dir}, nil
}

func (j *cleanupTopologyJournal) pending() ([]cleanupTopologyJournalEntry, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	files, err := os.ReadDir(j.dir)
	if err != nil {
		return nil, fmt.Errorf("list cleanup topology journal: %w", err)
	}
	var entries []cleanupTopologyJournalEntry
	for _, file := range files {
		scope, err := parseCleanupTopologyMarker(file.Name())
		if err != nil {
			return nil, err
		}
		if err := checkCleanupTopologyMarker(filepath.Join(j.dir, file.Name())); err != nil {
			return nil, fmt.Errorf("inspect cleanup topology journal marker: %w", err)
		}
		entries = append(entries, cleanupTopologyJournalEntry{scope: scope, name: file.Name()})
	}
	return entries, nil
}

func newCleanupTopologyJournalEntry(scope cleanupTopologyScope) (cleanupTopologyJournalEntry, error) {
	if !validCleanupTopologyJournalScope(scope) {
		return cleanupTopologyJournalEntry{}, errors.New("invalid cleanup topology journal scope")
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return cleanupTopologyJournalEntry{}, fmt.Errorf("generate cleanup topology journal marker: %w", err)
	}
	name := cleanupTopologyMarkerPrefix + scope.guildID + "-" + scope.channelID + "-" + hex.EncodeToString(nonce[:])
	return cleanupTopologyJournalEntry{scope: scope, name: name}, nil
}

func (j *cleanupTopologyJournal) record(entry cleanupTopologyJournalEntry) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.recordLocked(entry)
}

func (j *cleanupTopologyJournal) recordLocked(entry cleanupTopologyJournalEntry) error {
	err := j.writeMarker(entry)
	if err == nil {
		delete(j.unrecorded, entry)
	} else {
		if j.unrecorded == nil {
			j.unrecorded = make(map[cleanupTopologyJournalEntry]struct{})
		}
		j.unrecorded[entry] = struct{}{}
	}
	return err
}

func (j *cleanupTopologyJournal) retryUnrecorded() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	var failures []error
	for entry := range j.unrecorded {
		if err := j.recordLocked(entry); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (j *cleanupTopologyJournal) writeMarker(entry cleanupTopologyJournalEntry) error {
	scope, err := parseCleanupTopologyMarker(entry.name)
	if err != nil {
		return err
	}
	if scope != entry.scope {
		return errors.New("cleanup topology journal marker does not match receipt scope")
	}
	path := filepath.Join(j.dir, entry.name)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if errors.Is(err, os.ErrExist) {
		// An earlier attempt may have created this exact marker but failed
		// before syncing. Retry it without leaving a second marker behind.
		if err := checkCleanupTopologyMarker(path); err != nil {
			return fmt.Errorf("inspect existing cleanup topology journal marker: %w", err)
		}
		file, err = os.OpenFile(path, os.O_WRONLY, 0)
	}
	if err != nil {
		return fmt.Errorf("open cleanup topology journal marker for record: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync cleanup topology journal marker: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close cleanup topology journal marker: %w", err)
	}
	if err := syncCleanupTopologyDirectory(j.dir); err != nil {
		return fmt.Errorf("sync cleanup topology journal after record: %w", err)
	}
	return nil
}

func (j *cleanupTopologyJournal) ack(entry cleanupTopologyJournalEntry) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	scope, err := parseCleanupTopologyMarker(entry.name)
	if err != nil {
		return err
	}
	if scope != entry.scope {
		return errors.New("cleanup topology journal marker does not match receipt scope")
	}
	path := filepath.Join(j.dir, entry.name)
	if err := checkCleanupTopologyMarker(path); err == nil {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove cleanup topology journal marker: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect cleanup topology journal marker before acknowledgment: %w", err)
	}
	// A retry after unlink but before a successful sync still has to sync.
	if err := syncCleanupTopologyDirectory(j.dir); err != nil {
		return fmt.Errorf("sync cleanup topology journal after acknowledgment: %w", err)
	}
	return nil
}

func syncCleanupTopologyDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	syncErr := dir.Sync()
	return errors.Join(syncErr, dir.Close())
}

func parseCleanupTopologyMarker(name string) (cleanupTopologyScope, error) {
	rest, hasPrefix := strings.CutPrefix(name, cleanupTopologyMarkerPrefix)
	guildID, rest, hasGuild := strings.Cut(rest, "-")
	channelID, nonce, hasChannel := strings.Cut(rest, "-")
	scope := cleanupTopologyScope{guildID: guildID, channelID: channelID}
	if !hasPrefix || !hasGuild || !hasChannel || len(nonce) != 32 || !validCleanupTopologyJournalScope(scope) {
		return cleanupTopologyScope{}, errors.New("invalid cleanup topology journal marker name")
	}
	for _, c := range nonce {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return cleanupTopologyScope{}, errors.New("invalid cleanup topology journal marker nonce")
		}
	}
	return scope, nil
}

func validCleanupTopologyJournalScope(scope cleanupTopologyScope) bool {
	return validCleanupTopologyJournalID(scope.guildID) &&
		(scope.channelID == "" || validCleanupTopologyJournalID(scope.channelID))
}

func validCleanupTopologyJournalID(id string) bool {
	value, err := strconv.ParseUint(id, 10, 64)
	return err == nil && value > 0 && strconv.FormatUint(value, 10) == id
}

func checkCleanupTopologyMarker(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != 0 {
		return errors.New("cleanup topology journal marker must be an empty regular file")
	}
	return nil
}
