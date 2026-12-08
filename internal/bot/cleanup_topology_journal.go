package bot

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

// cleanupTopologyJournal stores one empty marker per removal receipt. The
// marker name contains the entire receipt, so exclusive creation does not
// expose a partially written payload to recovery.
//
// The filesystem must honor exclusive creation and file and directory Sync.
// A crash is covered only after record succeeds; an unsuccessful or interrupted
// record can still leave a replayable marker. A crash before ack succeeds may
// replay an already applied retirement.
type cleanupTopologyJournal struct {
	dir        *os.File   // The validated directory, pinned until shutdown.
	mu         sync.Mutex // Serializes marker operations, retries and close.
	unrecorded map[cleanupTopologyJournalEntry]struct{}
}

type cleanupTopologyJournalEntry struct {
	scope cleanupTopologyScope
	name  string
}

const cleanupTopologyMarkerPrefix = "retire-"

func openCleanupTopologyJournal(dir string) (*cleanupTopologyJournal, error) {
	return openCleanupTopologyJournalWithSync(dir, (*os.File).Sync)
}

// The working directory exists before startup; the logger may have just
// created logs inside it. Sync the whole chain through the working directory
// on every open, including retries after an unsuccessful sync.
func openCleanupTopologyJournalWithSync(dir string, syncDir func(*os.File) error) (*cleanupTopologyJournal, error) {
	dir = filepath.Clean(dir)
	name := filepath.Base(dir)
	if name == "." || name == ".." || name == string(filepath.Separator) {
		return nil, errors.New("missing cleanup topology journal directory")
	}
	parentPath := filepath.Dir(dir)
	const directoryFlags = unix.O_RDONLY | unix.O_DIRECTORY
	containing, err := openCleanupTopologyFileAt(unix.AT_FDCWD, filepath.Dir(parentPath), directoryFlags, 0)
	if err != nil {
		return nil, fmt.Errorf("open directory containing cleanup topology journal parent: %w", err)
	}
	defer func() { _ = containing.Close() }()
	parent, err := openCleanupTopologyFileAt(int(containing.Fd()), filepath.Base(parentPath), directoryFlags, 0)
	if err != nil {
		return nil, fmt.Errorf("open cleanup topology journal parent: %w", err)
	}
	defer func() { _ = parent.Close() }()

	uid := uint32(os.Geteuid())
	var stat unix.Stat_t
	if err := unix.Fstat(int(parent.Fd()), &stat); err != nil {
		return nil, fmt.Errorf("inspect cleanup topology journal parent: %w", err)
	}
	if stat.Uid != uid || stat.Mode&0022 != 0 {
		return nil, errors.New("cleanup topology journal parent must be owned by the bot and not group- or world-writable")
	}
	if err := unix.Mkdirat(int(parent.Fd()), name, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, fmt.Errorf("create cleanup topology journal directory: %w", err)
	}
	root, err := openCleanupTopologyFileAt(int(parent.Fd()), name, directoryFlags, 0)
	if err != nil {
		return nil, fmt.Errorf("open cleanup topology journal directory: %w", err)
	}
	keepRoot := false
	defer func() {
		if !keepRoot {
			_ = root.Close()
		}
	}()
	if err := unix.Fstat(int(root.Fd()), &stat); err != nil {
		return nil, fmt.Errorf("inspect cleanup topology journal directory: %w", err)
	}
	if stat.Uid != uid || stat.Mode&0777 != 0700 {
		return nil, errors.New("cleanup topology journal requires a bot-owned private, writable directory (0700)")
	}
	if err := syncDir(root); err != nil {
		return nil, fmt.Errorf("sync cleanup topology journal directory: %w", err)
	}
	if err := syncDir(parent); err != nil {
		return nil, fmt.Errorf("sync cleanup topology journal parent: %w", err)
	}
	if err := syncDir(containing); err != nil {
		return nil, fmt.Errorf("sync directory containing cleanup topology journal parent: %w", err)
	}
	keepRoot = true
	return &cleanupTopologyJournal{dir: root}, nil
}

func openCleanupTopologyFileAt(dirfd int, name string, flags int, mode uint32) (*os.File, error) {
	fd, err := unix.Openat(dirfd, name, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC, mode)
	if err != nil {
		return nil, &os.PathError{Op: "openat", Path: name, Err: err}
	}
	return os.NewFile(uintptr(fd), name), nil
}

func (j *cleanupTopologyJournal) close() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.dir == nil {
		return nil
	}
	err := j.dir.Close()
	j.dir = nil
	return err
}

func (j *cleanupTopologyJournal) pending() ([]cleanupTopologyJournalEntry, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.dir == nil {
		return nil, os.ErrClosed
	}
	// Open a fresh scan of the same inode; enumeration advances its file offset.
	scan, err := openCleanupTopologyFileAt(int(j.dir.Fd()), ".", unix.O_RDONLY|unix.O_DIRECTORY, 0)
	runtime.KeepAlive(j.dir)
	if err != nil {
		return nil, fmt.Errorf("open cleanup topology journal scan: %w", err)
	}
	names, err := scan.Readdirnames(-1)
	if err := errors.Join(err, scan.Close()); err != nil {
		return nil, fmt.Errorf("list cleanup topology journal: %w", err)
	}
	slices.Sort(names)
	var entries []cleanupTopologyJournalEntry
	for _, name := range names {
		scope, err := parseCleanupTopologyMarker(name)
		if err != nil {
			return nil, err
		}
		if err := j.checkMarker(name); err != nil {
			return nil, fmt.Errorf("inspect cleanup topology journal marker: %w", err)
		}
		entries = append(entries, cleanupTopologyJournalEntry{scope: scope, name: name})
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
	if j.dir == nil {
		return os.ErrClosed
	}
	dirfd := int(j.dir.Fd())
	file, err := openCleanupTopologyFileAt(dirfd, entry.name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0600)
	if errors.Is(err, os.ErrExist) {
		// An earlier attempt may have created this exact marker but failed
		// before syncing. Retry it without leaving a second marker behind.
		if err := j.checkMarker(entry.name); err != nil {
			return fmt.Errorf("inspect existing cleanup topology journal marker: %w", err)
		}
		file, err = openCleanupTopologyFileAt(dirfd, entry.name, unix.O_WRONLY|unix.O_NONBLOCK, 0)
	}
	if err != nil {
		return fmt.Errorf("open cleanup topology journal marker for record: %w", err)
	}
	var stat unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &stat); err != nil {
		_ = file.Close()
		return fmt.Errorf("inspect opened cleanup topology journal marker: %w", err)
	}
	if err := validateCleanupTopologyMarker(&stat); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync cleanup topology journal marker: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close cleanup topology journal marker: %w", err)
	}
	if err := j.dir.Sync(); err != nil {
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
	if j.dir == nil {
		return os.ErrClosed
	}
	if err := j.checkMarker(entry.name); err == nil {
		err := unix.Unlinkat(int(j.dir.Fd()), entry.name, 0)
		runtime.KeepAlive(j.dir)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove cleanup topology journal marker: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect cleanup topology journal marker before acknowledgment: %w", err)
	}
	// A retry after unlink but before a successful sync still has to sync.
	if err := j.dir.Sync(); err != nil {
		return fmt.Errorf("sync cleanup topology journal after acknowledgment: %w", err)
	}
	return nil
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

func (j *cleanupTopologyJournal) checkMarker(name string) error {
	var stat unix.Stat_t
	err := unix.Fstatat(int(j.dir.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW)
	runtime.KeepAlive(j.dir)
	if err != nil {
		return err
	}
	return validateCleanupTopologyMarker(&stat)
}

func validateCleanupTopologyMarker(stat *unix.Stat_t) error {
	if stat.Mode&unix.S_IFMT != unix.S_IFREG || stat.Size != 0 || stat.Nlink != 1 || stat.Uid != uint32(os.Geteuid()) || stat.Mode&0077 != 0 {
		return errors.New("cleanup topology journal marker must be a bot-owned, private, empty regular file without other links")
	}
	return nil
}
