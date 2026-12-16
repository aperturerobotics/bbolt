package bbolt

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"runtime"
	"sync"
	"time"
	"unsafe"

	"github.com/aperturerobotics/fsnotify"

	berrors "github.com/aperturerobotics/bbolt/errors"
	"github.com/aperturerobotics/bbolt/internal/common"
	fl "github.com/aperturerobotics/bbolt/internal/freelist"
)

// The time elapsed between consecutive file locking attempts.
const flockRetryTimeout = 50 * time.Millisecond

// FreelistType is the type of the freelist backend
type FreelistType string

// TODO(ahrtr): eventually we should (step by step)
//  1. default to `FreelistMapType`;
//  2. remove the `FreelistArrayType`, do not export `FreelistMapType`
//     and remove field `FreelistType' from both `DB` and `Options`;
const (
	// FreelistArrayType indicates backend freelist type is array
	FreelistArrayType = FreelistType("array")
	// FreelistMapType indicates backend freelist type is hashmap
	FreelistMapType = FreelistType("hashmap")
)

// DB represents a collection of buckets persisted to a file on disk.
// All data access is performed through transactions which can be obtained through the DB.
// All the functions on DB will return a ErrDatabaseNotOpen if accessed before Open() is called.
type DB struct {
	// When enabled, the database will perform a Check() after every commit.
	// A panic is issued if the database is in an inconsistent state. This
	// flag has a large performance impact so it should only be used for
	// debugging purposes.
	StrictMode bool

	// Setting the NoSync flag will cause the database to skip fsync()
	// calls after each commit. This can be useful when bulk loading data
	// into a database and you can restart the bulk load in the event of
	// a system failure or database corruption. Do not set this flag for
	// normal use.
	//
	// If the package global IgnoreNoSync constant is true, this value is
	// ignored.  See the comment on that constant for more details.
	//
	// THIS IS UNSAFE. PLEASE USE WITH CAUTION.
	NoSync bool

	// When true, skips syncing freelist to disk. This improves the database
	// write performance under normal operation, but requires a full database
	// re-sync during recovery.
	NoFreelistSync bool

	// FreelistType sets the backend freelist type. There are two options. Array which is simple but endures
	// dramatic performance degradation if database is large and fragmentation in freelist is common.
	// The alternative one is using hashmap, it is faster in almost all circumstances
	// but it doesn't guarantee that it offers the smallest page id available. In normal case it is safe.
	// The default type is array
	FreelistType FreelistType

	// When true, skips the truncate call when growing the database.
	// Setting this to true is only safe on non-ext3/ext4 systems.
	// Skipping truncation avoids preallocation of hard drive space and
	// bypasses a truncate() and fsync() syscall on remapping.
	//
	// https://github.com/boltdb/bolt/issues/284
	NoGrowSync bool

	// When `true`, bbolt will always load the free pages when opening the DB.
	// When opening db in write mode, this flag will always automatically
	// set to `true`.
	PreLoadFreelist bool

	// If you want to read the entire database fast, you can set MmapFlag to
	// syscall.MAP_POPULATE on Linux 2.6.23+ for sequential read-ahead.
	MmapFlags int

	// MaxBatchSize is the maximum size of a batch. Default value is
	// copied from DefaultMaxBatchSize in Open.
	//
	// If <=0, disables batching.
	//
	// Do not change concurrently with calls to Batch.
	MaxBatchSize int

	// MaxBatchDelay is the maximum delay before a batch starts.
	// Default value is copied from DefaultMaxBatchDelay in Open.
	//
	// If <=0, effectively disables batching.
	//
	// Do not change concurrently with calls to Batch.
	MaxBatchDelay time.Duration

	// TailDrainPages is the most live pages at the end of the file that each
	// commit moves into free space below them, so the end of the file can be
	// returned to the file system. Default value is copied from
	// DefaultTailDrainPages in Open.
	//
	// If <=0, disables the drain.
	TailDrainPages int

	// AllocSize is the amount of space allocated when the database
	// needs to create new pages. This is done to amortize the cost
	// of truncate() and fsync() when growing the data file.
	AllocSize int

	// MaxSize is the maximum size (in bytes) allowed for the data file.
	// If a caller's attempt to add data results in the need to grow
	// the data file, an error will be returned and the data file will not grow.
	// <=0 means no limit.
	MaxSize int

	// Mlock locks database file in memory when set to true.
	// It prevents major page faults, however used memory can't be reclaimed.
	//
	// Supported only on Unix via mlock/munlock syscalls.
	Mlock bool

	logger Logger

	path     string
	openFile func(string, int, os.FileMode) (*os.File, error)
	// file is the OS file of a database opened by path, nil for OpenStorage.
	file *os.File
	// storage reads and writes the data file in both modes.
	storage Storage
	// `dataref` isn't used at all on Windows, and the golangci-lint
	// always fails on Windows platform.
	//nolint
	dataref  []byte // mmap'ed readonly, write throws SEGV
	data     *[common.MaxMapSize]byte
	datasz   int
	meta0    *common.Meta
	meta1    *common.Meta
	pageSize int
	opened   bool
	rwtx     *Tx
	stats    *Stats

	lockFile *LockFile
	// lockFileMu guards the lockFile pointer lifetime and singleProcess. Close
	// holds it across lock-file teardown; readers hold it for each access.
	lockFileMu    sync.Mutex
	readerSlot    int    // index of this DB instance's reader slot in the lock file
	lastKnownTxid uint64 // last meta txid seen by this process (for detecting external commits)
	singleProcess bool   // true when this is the sole writer-capable opener (fast path)
	// activeReadTxIDs counts active local read-only txids by snapshot txid.
	activeReadTxIDs map[common.Txid]uint64

	freelist     fl.Interface
	freelistLoad sync.Once
	// unorderedMeta is the txid of the last commit when CommitOrdered left its
	// meta page unordered, or zero. Until the next barrier orders that page, a
	// crash may recover the previous meta, so writers keep the pages the commit
	// freed. Guarded by rwlock.
	unorderedMeta common.Txid
	// adoptedFreelist reports that the freelist was read from disk, where an
	// unordered commit may have recorded as free the pages its previous meta
	// still references. The next writer orders the file first. Guarded by
	// rwlock.
	adoptedFreelist bool
	// orderWritesHook is Options.OrderWrites, or nil.
	orderWritesHook func(sync func() error) error

	pagePool sync.Pool

	batchMu sync.Mutex
	batch   *batch

	rwlock    sync.Mutex   // Allows only one writer at a time.
	metalock  sync.Mutex   // Protects meta page access.
	coordlock sync.Mutex   // Keeps the lock file open while a coordination lock acquire runs.
	mmaplock  sync.RWMutex // Protects mmap access during remapping.
	statlock  sync.RWMutex // Protects stats access.

	ops struct {
		writeAt           func(b []byte, off int64) (n int, err error)
		beforeCommitPhase func(phase string)
	}

	// Read only mode.
	// When true, Update() and Begin(true) return ErrDatabaseReadOnly immediately.
	readOnly bool
}

// Path returns the path to currently open database file.
func (db *DB) Path() string {
	return db.path
}

// ValidatePath returns an error if the database or lock file path no longer
// refers to the same open file descriptors.
func (db *DB) ValidatePath() error {
	if db == nil || db.file == nil {
		return nil
	}

	fdInfo, err := db.file.Stat()
	if err != nil {
		return fmt.Errorf("bbolt: stat open db file (%s): %w", db.path, err)
	}
	pathInfo, err := os.Stat(db.path)
	if err != nil {
		return fmt.Errorf("%w: stat db file path (%s): %v", berrors.ErrLockFileChanged, db.path, err)
	}
	if !os.SameFile(fdInfo, pathInfo) {
		return fmt.Errorf("%w: db file path (%s) no longer matches the open database file", berrors.ErrLockFileChanged, db.path)
	}

	return db.validateLockFile()
}

// CommitCounter returns the current commit counter from the mmap'd lock file
// header. The counter is incremented after each successful write transaction
// commit. Any process with the DB open can read this value via atomic load on
// shared memory (zero syscall cost). Returns 0 if no lock file is present
// (e.g. in-memory database).
func (db *DB) CommitCounter() uint64 {
	db.lockFileMu.Lock()
	defer db.lockFileMu.Unlock()
	if db.lockFile == nil {
		return 0
	}
	return db.lockFile.CommitCounter()
}

// WaitCommitCounter waits until the mmap'd commit counter exceeds lastSeen
// or ctx is cancelled. Uses fsnotify to watch the lock file for write events
// triggered by IncrementCommitCounter's pwrite, avoiding busy-polling.
// Falls back to 50ms polling if fsnotify setup fails or no lock file exists.
func (db *DB) WaitCommitCounter(ctx context.Context, lastSeen uint64) (uint64, error) {
	// Fast path: already changed.
	current := db.CommitCounter()
	if current > lastSeen {
		return current, nil
	}

	// Try fsnotify on the lock file. Snapshot the pointer under lockFileMu so a
	// concurrent close() cannot nil it between the check and the Path() read.
	db.lockFileMu.Lock()
	lf := db.lockFile
	db.lockFileMu.Unlock()
	if lf != nil {
		watcher, err := fsnotify.NewWatcher()
		if err == nil {
			defer watcher.Close()
			if err := watcher.Add(lf.Path()); err == nil {
				return db.waitCommitCounterFsnotify(ctx, lastSeen, watcher)
			}
		}
	}

	// Fallback: poll with 50ms interval.
	return db.waitCommitCounterPoll(ctx, lastSeen)
}

// waitCommitCounterFsnotify waits for commit counter changes using fsnotify.
func (db *DB) waitCommitCounterFsnotify(ctx context.Context, lastSeen uint64, watcher *fsnotify.Watcher) (uint64, error) {
	for {
		current := db.CommitCounter()
		if current > lastSeen {
			return current, nil
		}
		select {
		case <-ctx.Done():
			return current, ctx.Err()
		case _, ok := <-watcher.Events:
			if !ok {
				return db.CommitCounter(), nil
			}
		case err, ok := <-watcher.Errors:
			if !ok {
				return db.CommitCounter(), nil
			}
			// On error, fall back to polling.
			_ = err
			return db.waitCommitCounterPoll(ctx, lastSeen)
		}
	}
}

// waitCommitCounterPoll is the polling fallback for WaitCommitCounter.
func (db *DB) waitCommitCounterPoll(ctx context.Context, lastSeen uint64) (uint64, error) {
	for {
		current := db.CommitCounter()
		if current > lastSeen {
			return current, nil
		}
		select {
		case <-ctx.Done():
			return current, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// GoString returns the Go string representation of the database.
func (db *DB) GoString() string {
	return fmt.Sprintf("bolt.DB{path:%q}", db.path)
}

// String returns the string representation of the database.
func (db *DB) String() string {
	return fmt.Sprintf("DB<%q>", db.path)
}

// Open creates and opens a database at the given path with a given file mode.
// If the file does not exist then it will be created automatically with a given file mode.
// Passing in nil options will cause Bolt to open the database with the default options.
// Note: For read/write transactions, ensure the owner has write permission on the created/opened database file, e.g. 0600
func Open(path string, mode os.FileMode, options *Options) (db *DB, err error) {
	db, options = newDB(options)

	lg := db.Logger()
	if lg != discardLogger {
		lg.Infof("Opening db file (%s) with mode %s and with options: %s", path, mode, options)
		defer func() {
			if err != nil {
				lg.Errorf("Opening bbolt db (%s) failed: %v", path, err)
			} else {
				lg.Infof("Opening bbolt db (%s) successfully", path)
			}
		}()
	}

	flag := os.O_RDWR
	if options.ReadOnly {
		flag = os.O_RDONLY
	} else {
		flag |= os.O_CREATE
	}

	db.openFile = options.OpenFile
	if db.openFile == nil {
		db.openFile = os.OpenFile
	}

	// Open data file and separate sync handler for metadata writes.
	if db.file, err = db.openFile(path, flag, mode); err != nil {
		_ = db.close()
		lg.Errorf("failed to open db file (%s): %v", path, err)
		return nil, err
	}
	db.path = db.file.Name()
	db.storage = fileStorage{db.file}

	// Open the cross-process lock file for reader/writer coordination.
	if options.ReadOnly {
		db.lockFile, err = openReadOnlyLockFile(db.path+"-lock", 0)
	} else {
		db.lockFile, err = openLockFile(db.path+"-lock", 0)
	}
	if err != nil {
		_ = db.close()
		lg.Errorf("failed to open lock file (%s-lock): %v", path, err)
		return nil, err
	}

	// Acquire a reader slot in the lock file for this process.
	if db.lockFile != nil {
		db.readerSlot, err = db.lockFile.AcquireReaderSlot()
		if err != nil {
			_ = db.close()
			lg.Errorf("failed to acquire reader slot for (%s): %v", path, err)
			return nil, err
		}
	}

	// Register as a writer-capable opener (read-only skips this).
	// The adaptive access mode state machine determines whether this
	// process uses the single-process fast path or full multi-process
	// coordination.
	if !options.ReadOnly {
		if err := db.enterAccessMode(); err != nil {
			_ = db.close()
			lg.Errorf("failed to enter access mode for (%s): %v", path, err)
			return nil, err
		}
	}

	// Acquire a shared flock on the DB file. Previous versions used an exclusive
	// lock (LOCK_EX) for write-capable opens, blocking other processes entirely.
	// Now all opens use a shared lock; cross-process writer exclusion is enforced
	// via the lock file on a per-transaction basis. Exclusive opens still take
	// LOCK_EX for offline maintenance.
	if err = flock(db, options.Exclusive, options.Timeout); err != nil {
		_ = db.close()
		lg.Errorf("failed to lock db file (%s), error: %v", path, err)
		return nil, err
	}

	// Maintenance may have replaced the file by rename while this open waited
	// for its lock. Open the database now at path instead of the old file.
	if replaced, err := db.fileReplaced(path); err != nil || replaced {
		_ = db.close()
		if err != nil {
			return nil, err
		}
		return Open(path, mode, options)
	}

	if err := db.load(options); err != nil {
		return nil, err
	}
	return db, nil
}

// OpenStorage opens a database on s, initializing it when s is empty. The DB
// reads s into a heap buffer in place of a memory map, takes no file or
// cross-process locks, and must be the only opener of s. A read transaction
// pins the heap buffer it began on, so neither a commit that grows the buffer
// nor Close waits for open readers. Close closes s. The OpenFile, MmapFlags, Mlock, and Timeout options do not apply.
func OpenStorage(s Storage, options *Options) (*DB, error) {
	db, options := newDB(options)
	db.storage = s
	if err := db.load(options); err != nil {
		return nil, err
	}
	return db, nil
}

// newDB returns an unopened DB configured from options, and the options with
// nil replaced by the defaults.
func newDB(options *Options) (*DB, *Options) {
	db := &DB{
		opened: true,
	}

	// Set default options if no options are provided.
	if options == nil {
		options = DefaultOptions
	}
	db.NoSync = options.NoSync
	db.NoGrowSync = options.NoGrowSync
	db.MmapFlags = options.MmapFlags
	db.NoFreelistSync = options.NoFreelistSync
	db.PreLoadFreelist = options.PreLoadFreelist
	db.FreelistType = options.FreelistType
	db.Mlock = options.Mlock
	db.MaxSize = options.MaxSize
	db.readOnly = options.ReadOnly
	db.orderWritesHook = options.OrderWrites

	// Always load free pages in write mode.
	if !db.readOnly {
		db.PreLoadFreelist = true
	}

	// Set default values for later DB operations.
	db.MaxBatchSize = common.DefaultMaxBatchSize
	db.MaxBatchDelay = common.DefaultMaxBatchDelay
	db.AllocSize = common.DefaultAllocSize
	db.TailDrainPages = common.DefaultTailDrainPages

	if !options.NoStatistics {
		db.stats = new(Stats)
	}

	if options.Logger == nil {
		db.logger = getDiscardLogger()
	} else {
		db.logger = options.Logger
	}
	return db, options
}

// load reads or initializes the data file in db.storage, maps it, and loads
// the freelist. It closes the DB when it fails.
func (db *DB) load(options *Options) (err error) {
	lg := db.Logger()
	defer func() {
		if err != nil {
			_ = db.close()
		}
	}()

	// Default values for test hooks
	db.ops.writeAt = db.storage.WriteAt
	if db.file == nil {
		db.ops.writeAt = db.writeHeap
	}

	if db.pageSize = options.PageSize; db.pageSize == 0 {
		// Set the default page size to the OS page size.
		db.pageSize = common.DefaultPageSize
	}

	// Initialize the database if it doesn't exist.
	size, err := db.storage.Size()
	if err != nil {
		lg.Errorf("failed to get db file's size: %v", err)
		return err
	}
	if size == 0 {
		// Initialize new files with meta pages.
		if err = db.init(); err != nil {
			lg.Errorf("failed to initialize db file: %v", err)
			return err
		}
	} else {
		// try to get the page size from the metadata pages
		if db.pageSize, err = db.getPageSize(); err != nil {
			lg.Errorf("failed to get page size from db file: %v", err)
			return err
		}
	}

	// Initialize page pool.
	db.pagePool = sync.Pool{
		New: func() any {
			return make([]byte, db.pageSize)
		},
	}

	// Memory map the data file.
	if err = db.mmap(options.InitialMmapSize); err != nil {
		lg.Errorf("failed to map db file: %v", err)
		return err
	}

	// Capture the metadata txid before loading the freelist. A concurrent commit
	// during loading leaves this marker stale and forces a refresh.
	if db.lockFile != nil {
		db.lastKnownTxid = uint64(db.meta().Txid())
	}
	if beforeOpenFreelistTxidHook != nil {
		beforeOpenFreelistTxidHook(db)
	}
	if db.PreLoadFreelist {
		db.loadFreelist()
	}
	if db.readOnly {
		return nil
	}

	// Flush the freelist when transitioning from no sync to sync, or when the
	// file holds a freelist format this version does not read, so later opens
	// read it instead of scanning the tree.
	if !db.NoFreelistSync && !db.hasReadableFreelist() {
		tx, txErr := db.Begin(true)
		if tx != nil {
			txErr = tx.Commit()
		}
		if txErr != nil {
			lg.Errorf("starting readwrite transaction failed: %v", txErr)
			return txErr
		}
	}
	return nil
}

// getPageSize reads the pageSize from the meta pages. It tries
// to read the first meta page firstly. If the first page is invalid,
// then it tries to read the second page using the default page size.
func (db *DB) getPageSize() (int, error) {
	var (
		meta0CanRead, meta1CanRead bool
	)

	// Read the first meta page to determine the page size.
	if pgSize, canRead, err := db.getPageSizeFromFirstMeta(); err != nil {
		// We cannot read the page size from page 0, but can read page 0.
		meta0CanRead = canRead
	} else {
		return pgSize, nil
	}

	// Read the second meta page to determine the page size.
	if pgSize, canRead, err := db.getPageSizeFromSecondMeta(); err != nil {
		// We cannot read the page size from page 1, but can read page 1.
		meta1CanRead = canRead
	} else {
		return pgSize, nil
	}

	// If we can't read the page size from both pages, but can read
	// either page, then we assume it's the same as the OS or the one
	// given, since that's how the page size was chosen in the first place.
	//
	// If both pages are invalid, and (this OS uses a different page size
	// from what the database was created with or the given page size is
	// different from what the database was created with), then we are out
	// of luck and cannot access the database.
	if meta0CanRead || meta1CanRead {
		return db.pageSize, nil
	}

	return 0, berrors.ErrInvalid
}

// getPageSizeFromFirstMeta reads the pageSize from the first meta page
func (db *DB) getPageSizeFromFirstMeta() (int, bool, error) {
	var buf [0x1000]byte
	var metaCanRead bool
	if bw, err := db.storage.ReadAt(buf[:], 0); err == nil && bw == len(buf) {
		metaCanRead = true
		if m := db.pageInBuffer(buf[:], 0).Meta(); m.Validate() == nil {
			return int(m.PageSize()), metaCanRead, nil
		}
	}
	return 0, metaCanRead, berrors.ErrInvalid
}

// getPageSizeFromSecondMeta reads the pageSize from the second meta page
func (db *DB) getPageSizeFromSecondMeta() (int, bool, error) {
	var metaCanRead bool

	// get the db file size
	fileSize, err := db.storage.Size()
	if err != nil {
		return 0, metaCanRead, err
	}

	// We need to read the second meta page, so we should skip the first page;
	// but we don't know the exact page size yet, it's chicken & egg problem.
	// The solution is to try all the possible page sizes, which starts from 1KB
	// and until 16MB (1024<<14) or the end of the db file
	//
	// TODO: should we support larger page size?
	for i := 0; i <= 14; i++ {
		var buf [0x1000]byte
		var pos int64 = 1024 << uint(i)
		if pos >= fileSize-1024 {
			break
		}
		bw, err := db.storage.ReadAt(buf[:], pos)
		if (err == nil && bw == len(buf)) || (err == io.EOF && int64(bw) == (fileSize-pos)) {
			metaCanRead = true
			if m := db.pageInBuffer(buf[:], 0).Meta(); m.Validate() == nil {
				return int(m.PageSize()), metaCanRead, nil
			}
		}
	}

	return 0, metaCanRead, berrors.ErrInvalid
}

// loadFreelist reads the freelist if it is synced in the current format, or
// reconstructs it by scanning the DB otherwise. It assumes there are no
// concurrent accesses being made to the freelist.
func (db *DB) loadFreelist() {
	db.freelistLoad.Do(func() {
		db.freelist = newFreelist(db.FreelistType)
		if !db.hasReadableFreelist() {
			// Reconstruct free list by scanning the DB.
			freepages, err := db.freepages()
			if err != nil {
				panic(err)
			}
			db.freelist.Init(freepages)
		} else {
			// Read free list from freelist page.
			db.freelist.Read(db.page(db.meta().Freelist()))
		}
		db.adoptedFreelist = true
		if db.stats != nil {
			db.statlock.Lock()
			db.stats.FreePageN = db.freelist.FreeCount()
			db.statlock.Unlock()
		}
	})
}

func (db *DB) hasSyncedFreelist() bool {
	return db.meta().Freelist() != common.PgidNoFreelist
}

// hasReadableFreelist reports whether the meta references a freelist page in
// the span format. Pages written by older versions are rebuilt by a scan and
// replaced at the next commit.
func (db *DB) hasReadableFreelist() bool {
	return db.hasSyncedFreelist() && db.page(db.meta().Freelist()).IsFreelistPage()
}

// reloadFreelist replaces the in-memory freelist with the one committed at
// meta, deferring free pages that local or cross-process readers may still
// use.
func (db *DB) reloadFreelist(meta *common.Meta) error {
	p := db.page(meta.Freelist())
	if !p.IsFreelistPage() {
		return fmt.Errorf("bbolt: freelist page %d has type %s, written by an older bbolt", p.Id(), p.Typ())
	}
	db.freelist = newFreelist(db.FreelistType)
	db.freelist.Read(p)
	db.adoptedFreelist = true
	db.restoreReadonlyTxidsToFreelist()
	db.deferReloadedFreePagesForActiveReaders(meta.Txid())
	if db.stats != nil {
		db.statlock.Lock()
		db.stats.FreePageN = db.freelist.FreeCount()
		db.statlock.Unlock()
	}
	return nil
}

func (db *DB) fileSize() (int, error) {
	size, err := db.storage.Size()
	if err != nil {
		return 0, fmt.Errorf("file stat error: %w", err)
	}
	sz := int(size)
	if sz < db.pageSize*2 {
		return 0, fmt.Errorf("file size too small %d", sz)
	}
	return sz, nil
}

// mmap opens the underlying memory-mapped file and initializes the meta references.
// minsz is the minimum size that the new mmap can be.
func (db *DB) mmap(minsz int) (err error) {
	db.mmaplock.Lock()
	defer db.mmaplock.Unlock()

	lg := db.Logger()

	// Ensure the size is at least the minimum size.
	var fileSize int
	fileSize, err = db.fileSize()
	if err != nil {
		lg.Errorf("getting file size failed: %v", err)
		return err
	}
	var size = fileSize
	if size < minsz {
		size = minsz
	}
	size, err = db.mmapSize(size)
	if err != nil {
		lg.Errorf("getting map size failed: %v", err)
		return err
	}

	if db.Mlock {
		// Unlock db memory
		if err := db.munlock(fileSize); err != nil {
			return err
		}
	}

	// Dereference all mmap references before unmapping.
	if db.rwtx != nil {
		db.rwtx.root.dereference()
	}

	// Unmap existing data before continuing. A heap buffer carries its
	// contents into the next one.
	prev := db.dataref
	if err = db.munmap(); err != nil {
		return err
	}

	// Memory-map the data file as a byte slice.
	// gofail: var mapError string
	// return errors.New(mapError)
	if db.file == nil {
		err = db.mapHeap(size, prev)
	} else {
		err = mmap(db, size)
	}
	if err != nil {
		lg.Errorf("[GOOS: %s, GOARCH: %s] mmap failed, size: %d, error: %v", runtime.GOOS, runtime.GOARCH, size, err)
		return err
	}

	// Perform unmmap on any error to reset all data fields:
	// dataref, data, datasz, meta0 and meta1.
	defer func() {
		if err != nil {
			if unmapErr := db.munmap(); unmapErr != nil {
				err = fmt.Errorf("%w; rollback unmap also failed: %v", err, unmapErr)
			}
		}
	}()

	if db.Mlock {
		// Don't allow swapping of data file
		if err := db.mlock(fileSize); err != nil {
			return err
		}
	}

	// Save references to the meta pages.
	db.meta0 = db.page(0).Meta()
	db.meta1 = db.page(1).Meta()

	// Validate the meta pages. We only return an error if both meta pages fail
	// validation, since meta0 failing validation means that it wasn't saved
	// properly -- but we can recover using meta1. And vice-versa.
	err0 := db.meta0.Validate()
	err1 := db.meta1.Validate()
	if err0 != nil && err1 != nil {
		lg.Errorf("both meta pages are invalid, meta0: %v, meta1: %v", err0, err1)
		return err0
	}

	return nil
}

func (db *DB) invalidate() {
	db.dataref = nil
	db.data = nil
	db.datasz = 0

	db.meta0 = nil
	db.meta1 = nil
}

// munmap unmaps the data file from memory.
func (db *DB) munmap() error {
	defer db.invalidate()

	if db.file == nil {
		return nil
	}

	// gofail: var unmapError string
	// return errors.New(unmapError)
	if err := munmap(db); err != nil {
		db.Logger().Errorf("[GOOS: %s, GOARCH: %s] munmap failed, db.datasz: %d, error: %v", runtime.GOOS, runtime.GOARCH, db.datasz, err)
		return fmt.Errorf("unmap error: %w", err)
	}

	return nil
}

// mmapSize determines the appropriate size for the mmap given the current size
// of the database. The minimum size is 32KB and doubles until it reaches 1GB.
// Returns an error if the new mmap size is greater than the max allowed.
func (db *DB) mmapSize(size int) (int, error) {
	// Double the size from 32KB until 1GB.
	for i := uint(15); i <= 30; i++ {
		if size <= 1<<i {
			return 1 << i, nil
		}
	}

	// Verify the requested size is not above the maximum allowed.
	if size > common.MaxMapSize {
		return 0, errors.New("mmap too large")
	}

	// If larger than 1GB then grow by 1GB at a time.
	sz := int64(size)
	if remainder := sz % int64(common.MaxMmapStep); remainder > 0 {
		sz += int64(common.MaxMmapStep) - remainder
	}

	// Ensure that the mmap size is a multiple of the page size.
	// This should always be true since we're incrementing in MBs.
	pageSize := int64(db.pageSize)
	if (sz % pageSize) != 0 {
		sz = ((sz / pageSize) + 1) * pageSize
	}

	// If we've exceeded the max size then only grow up to the max size.
	if sz > common.MaxMapSize {
		sz = common.MaxMapSize
	}

	return int(sz), nil
}

func (db *DB) munlock(fileSize int) error {
	// gofail: var munlockError string
	// return errors.New(munlockError)
	if err := munlock(db, fileSize); err != nil {
		db.Logger().Errorf("[GOOS: %s, GOARCH: %s] munlock failed, fileSize: %d, db.datasz: %d, error: %v", runtime.GOOS, runtime.GOARCH, fileSize, db.datasz, err)
		return fmt.Errorf("munlock error: %w", err)
	}
	return nil
}

func (db *DB) mlock(fileSize int) error {
	// gofail: var mlockError string
	// return errors.New(mlockError)
	if err := mlock(db, fileSize); err != nil {
		db.Logger().Errorf("[GOOS: %s, GOARCH: %s] mlock failed, fileSize: %d, db.datasz: %d, error: %v", runtime.GOOS, runtime.GOARCH, fileSize, db.datasz, err)
		return fmt.Errorf("mlock error: %w", err)
	}
	return nil
}

func (db *DB) mrelock(fileSizeFrom, fileSizeTo int) error {
	if err := db.munlock(fileSizeFrom); err != nil {
		return err
	}
	if err := db.mlock(fileSizeTo); err != nil {
		return err
	}
	return nil
}

// init creates a new database file and initializes its meta pages.
func (db *DB) init() error {
	// Create two meta pages on a buffer.
	buf := make([]byte, db.pageSize*4)
	for i := range 2 {
		p := db.pageInBuffer(buf, common.Pgid(i))
		p.SetId(common.Pgid(i))
		p.SetFlags(common.MetaPageFlag)

		// Initialize the meta page.
		m := p.Meta()
		m.SetMagic(common.Magic)
		m.SetVersion(common.Version)
		m.SetPageSize(uint32(db.pageSize))
		m.SetFreelist(2)
		m.SetRootBucket(common.NewInBucket(3, 0))
		m.SetPgid(4)
		m.SetTxid(common.Txid(i))
		m.SetChecksum(m.Sum64())
	}

	// Write an empty freelist at page 3.
	p := db.pageInBuffer(buf, common.Pgid(2))
	p.SetId(2)
	p.WriteFreelistPage(nil)

	// Write an empty leaf page at page 4.
	p = db.pageInBuffer(buf, common.Pgid(3))
	p.SetId(3)
	p.SetFlags(common.LeafPageFlag)
	p.SetCount(0)

	// Write the buffer to our data file.
	if _, err := db.ops.writeAt(buf, 0); err != nil {
		db.Logger().Errorf("writeAt failed: %v", err)
		return err
	}
	if err := db.sync(); err != nil {
		db.Logger().Errorf("[GOOS: %s, GOARCH: %s] fdatasync failed: %v", runtime.GOOS, runtime.GOARCH, err)
		return err
	}

	return nil
}

// Close releases all database resources.
// It will block waiting for any open transactions to finish
// before closing the database and returning.
func (db *DB) Close() error {
	db.coordlock.Lock()
	defer db.coordlock.Unlock()

	db.rwlock.Lock()
	defer db.rwlock.Unlock()

	db.metalock.Lock()
	defer db.metalock.Unlock()

	db.mmaplock.Lock()
	defer db.mmaplock.Unlock()

	return db.close()
}

func (db *DB) close() error {
	if !db.opened {
		return nil
	}

	db.opened = false

	db.freelist = nil

	// Clear ops.
	db.ops.writeAt = nil

	var errs []error
	// Close the mmap.
	if err := db.munmap(); err != nil {
		errs = append(errs, err)
	}

	// Unregister as writer-capable opener (releases persistent lock if held).
	db.exitAccessMode()

	// Release reader slot and close the lock file. Hold lockFileMu across the
	// munmap and nil so an in-flight CommitCounter reader either completes its
	// atomic load on the live mapping or observes a nil lockFile, never a freed
	// mapping (was SIGSEGV in WaitCommitCounter during DB close).
	db.lockFileMu.Lock()
	if db.lockFile != nil {
		db.lockFile.ReleaseReaderSlot(db.readerSlot)
		if err := db.lockFile.Close(); err != nil {
			errs = append(errs, fmt.Errorf("bolt.Close(): lock file close error: %w", err))
		}
		db.lockFile = nil
	}
	db.lockFileMu.Unlock()

	// Unlock the file.
	if db.file != nil {
		if err := funlock(db); err != nil {
			errs = append(errs, fmt.Errorf("bolt.Close(): funlock error: %w", err))
		}
		db.file = nil
	}

	// Close the storage, which closes the file descriptor.
	if db.storage != nil {
		if err := db.storage.Close(); err != nil {
			errs = append(errs, fmt.Errorf("db file close: %w", err))
		}
		db.storage = nil
	}

	db.path = ""

	if len(errs) > 0 {
		return errs[0]
	}
	return nil
}

// Begin starts a new transaction.
// Multiple read-only transactions can be used concurrently but only one
// write transaction can be used at a time. Starting multiple write transactions
// will cause the calls to block and be serialized until the current write
// transaction finishes.
//
// Transactions should not be dependent on one another. Opening a read
// transaction and a write transaction in the same goroutine can cause the
// writer to deadlock because the database periodically needs to re-mmap itself
// as it grows and it cannot do that while a read transaction is open.
//
// If a long running read transaction (for example, a snapshot transaction) is
// needed, you might want to set DB.InitialMmapSize to a large enough value
// to avoid potential blocking of write transaction.
//
// IMPORTANT: You must close read-only transactions after you are finished or
// else the database will not reclaim old pages.
func (db *DB) Begin(writable bool) (t *Tx, err error) {
	if lg := db.Logger(); lg != discardLogger {
		lg.Debugf("Starting a new transaction [writable: %t]", writable)
		defer func() {
			if err != nil {
				lg.Errorf("Starting a new transaction [writable: %t] failed: %v", writable, err)
			} else {
				lg.Debugf("Starting a new transaction [writable: %t] successfully", writable)
			}
		}()
	}

	if writable {
		return db.beginRWTx()
	}
	return db.beginTx()
}

func (db *DB) Logger() Logger {
	if db == nil || db.logger == nil {
		return getDiscardLogger()
	}
	return db.logger
}

func (db *DB) validateLockFile() error {
	if db == nil || db.lockFile == nil {
		return nil
	}
	return db.lockFile.ValidatePath()
}

// TryAcquireCoordinationLock attempts to acquire an application-level
// cross-process lock tied to this database's lock file. The lock is independent
// from bbolt's per-transaction writer lock and must be released with
// ReleaseCoordinationLock.
func (db *DB) TryAcquireCoordinationLock() (bool, error) {
	return db.acquireCoordinationLock(false)
}

// AcquireCoordinationLock waits for the lock TryAcquireCoordinationLock
// attempts. The kernel ends the wait when the holder releases the lock or its
// process exits; nothing else interrupts it. Transactions proceed during the
// wait, but Close waits for it to end. It must be released with
// ReleaseCoordinationLock.
func (db *DB) AcquireCoordinationLock() error {
	_, err := db.acquireCoordinationLock(true)
	return err
}

// acquireCoordinationLock takes the coordination lock, waiting for it when
// wait is set, and checks that the lock file still names this database.
// coordlock keeps the lock file open across the attempt without holding
// metalock, which every transaction takes to begin.
func (db *DB) acquireCoordinationLock(wait bool) (bool, error) {
	if db == nil {
		return false, berrors.ErrDatabaseNotOpen
	}
	if db.readOnly {
		return false, berrors.ErrDatabaseReadOnly
	}

	db.coordlock.Lock()
	defer db.coordlock.Unlock()

	lockFile, err := db.coordinationLockFile()
	if err != nil || lockFile == nil {
		return err == nil, err
	}
	acquired := true
	if wait {
		err = lockFile.AcquireCoordinationLock()
	} else {
		acquired, err = lockFile.TryAcquireCoordinationLock()
	}
	if err != nil || !acquired {
		return false, err
	}
	if err := lockFile.ValidatePath(); err != nil {
		_ = lockFile.ReleaseCoordinationLock()
		return false, err
	}
	return true, nil
}

// coordinationLockFile returns the open lock file after checking that it still
// names this database. It returns nil without error when the database has no
// lock file. The caller holds coordlock, so Close cannot release the file.
func (db *DB) coordinationLockFile() (*LockFile, error) {
	db.metalock.Lock()
	defer db.metalock.Unlock()

	if !db.opened {
		return nil, berrors.ErrDatabaseNotOpen
	}
	if db.lockFile == nil {
		return nil, nil
	}
	if err := db.lockFile.ValidatePath(); err != nil {
		return nil, err
	}
	return db.lockFile, nil
}

// ReleaseCoordinationLock releases a lock acquired by TryAcquireCoordinationLock
// or AcquireCoordinationLock.
func (db *DB) ReleaseCoordinationLock() error {
	if db == nil {
		return berrors.ErrDatabaseNotOpen
	}

	db.metalock.Lock()
	defer db.metalock.Unlock()

	if !db.opened {
		return berrors.ErrDatabaseNotOpen
	}
	if db.lockFile == nil {
		return nil
	}
	return db.lockFile.ReleaseCoordinationLock()
}

// RefreshForCoordinationLock refreshes this handle after acquiring an external
// application-level coordination lock. Callers that build higher-level mutable
// state before opening bbolt write transactions need this boundary so their
// cursors start from the latest cross-process freelist and mmap view.
func (db *DB) RefreshForCoordinationLock() error {
	if db == nil {
		return berrors.ErrDatabaseNotOpen
	}
	if db.readOnly {
		return berrors.ErrDatabaseReadOnly
	}

	db.checkEscalation()
	db.rwlock.Lock()
	defer db.rwlock.Unlock()

	if err := db.acquireWriterLock(); err != nil {
		return err
	}
	db.checkEscalation()
	if db.lockFile != nil {
		defer func() {
			_ = db.lockFile.ReleaseWriterLock()
		}()
		if err := db.validateLockFile(); err != nil {
			return err
		}
	}
	db.metalock.Lock()
	defer db.metalock.Unlock()

	if !db.opened {
		return berrors.ErrDatabaseNotOpen
	}
	if db.data == nil {
		return berrors.ErrInvalidMapping
	}
	if db.lockFile != nil {
		if err := db.remapForCoordinationLock(); err != nil {
			return err
		}
	}
	return nil
}

// remapForCoordinationLock adopts the commits other processes made since this
// handle last observed the file, remapping only when the file grew past the
// mapping. Without an external commit the handle is already current. Reloading
// the freelist then would defer every free page behind any reader older than
// the newest commit, so each refresh would push the next allocations to the
// end of the file, and an unconditional remap would wait for every reader.
func (db *DB) remapForCoordinationLock() error {
	if err := db.refreshForWriter(); err != nil {
		return err
	}
	db.lastKnownTxid = uint64(db.meta().Txid())
	return nil
}

func (db *DB) closeIfPathChanged(err error) {
	if db == nil {
		return
	}
	if errors.Is(err, berrors.ErrLockFileChanged) {
		_ = db.Close()
	}
}

func (db *DB) addReadonlyTxid(txid common.Txid) {
	if db.activeReadTxIDs == nil {
		db.activeReadTxIDs = make(map[common.Txid]uint64)
	}
	db.activeReadTxIDs[txid]++

	if db.freelist != nil {
		db.freelist.AddReadonlyTXID(txid)
	}

	db.syncReaderSlotTxid()
}

func (db *DB) removeReadonlyTxid(txid common.Txid) {
	if db.freelist != nil {
		db.freelist.RemoveReadonlyTXID(txid)
	}

	count := db.activeReadTxIDs[txid]
	if count <= 1 {
		delete(db.activeReadTxIDs, txid)
		db.syncReaderSlotTxid()
		return
	}
	db.activeReadTxIDs[txid] = count - 1

	db.syncReaderSlotTxid()
}

func (db *DB) restoreReadonlyTxidsToFreelist() {
	if db.freelist == nil {
		return
	}

	for txid, count := range db.activeReadTxIDs {
		for range count {
			db.freelist.AddReadonlyTXID(txid)
		}
	}
}

func (db *DB) syncReaderSlotTxid() {
	if db.lockFile == nil {
		return
	}

	oldest, ok := db.oldestReadonlyTxid()
	if !ok {
		db.lockFile.ClearSlotTxid(db.readerSlot)
		return
	}

	db.lockFile.SetSlotTxid(db.readerSlot, uint64(oldest))
}

func (db *DB) oldestReadonlyTxid() (common.Txid, bool) {
	var oldest common.Txid
	var ok bool

	for txid := range db.activeReadTxIDs {
		if !ok || txid < oldest {
			oldest = txid
			ok = true
		}
	}

	return oldest, ok
}

func (db *DB) beginTx() (*Tx, error) {
	// Check if another process needs us to escalate from single to multi mode.
	db.checkEscalation()

	// Lock the meta pages while we initialize the transaction. We obtain
	// the meta lock before the mmap lock because that's the order that the
	// write transaction will obtain them.
	db.metalock.Lock()

	// Obtain a read-only lock on the mmap. When the mmap is remapped it will
	// obtain a write lock so all transactions must finish before it can be
	// remapped.
	db.mmaplock.RLock()
	db.checkEscalation()

	// Exit if the database is not open yet.
	if !db.opened {
		db.mmaplock.RUnlock()
		db.metalock.Unlock()
		return nil, berrors.ErrDatabaseNotOpen
	}

	// Exit if the database is not correctly mapped.
	if db.data == nil {
		db.mmaplock.RUnlock()
		db.metalock.Unlock()
		return nil, berrors.ErrInvalidMapping
	}

	// In multi-process mode, another process may have grown the DB file
	// beyond our current mmap. Skip in single-process mode (no external
	// writer to grow the file).
	if !db.singleProcessEnabled() && db.lockFile != nil {
		meta := db.meta()
		maxNeeded := int(meta.Pgid()) * db.pageSize
		if maxNeeded > db.datasz {
			db.mmaplock.RUnlock()
			if err := db.mmap(maxNeeded); err != nil {
				db.metalock.Unlock()
				return nil, fmt.Errorf("bbolt: remap for reader: %w", err)
			}
			db.mmaplock.RLock()
		}
	}

	// Create a transaction associated with the database. A transaction on a
	// Storage pins the heap buffer instead of holding the mmap lock, so a
	// commit that grows the buffer never waits for open readers.
	t := &Tx{}
	t.init(db)
	if db.file == nil {
		t.data = db.data
		db.mmaplock.RUnlock()
	}

	db.addReadonlyTxid(t.meta.Txid())

	// Unlock the meta pages.
	db.metalock.Unlock()

	// Update the transaction stats.
	if db.stats != nil {
		db.statlock.Lock()
		db.stats.TxN++
		db.stats.OpenTxN++
		db.statlock.Unlock()
	}

	return t, nil
}

func (db *DB) beginRWTx() (*Tx, error) {
	// If the database was opened with Options.ReadOnly, return an error.
	if db.readOnly {
		return nil, berrors.ErrDatabaseReadOnly
	}
	// Refuse to begin writing to a database or lock file that has been removed
	// or replaced. Readers skip this check: an open file still reads correctly.
	if err := db.ValidatePath(); err != nil {
		db.closeIfPathChanged(err)
		return nil, err
	}

	// Check if another process needs us to escalate from single to multi mode.
	db.checkEscalation()

	// Obtain writer lock. This is released by the transaction when it closes.
	// This enforces only one writer transaction at a time.
	db.rwlock.Lock()

	// Acquire the cross-process writer lock after the in-process rwlock.
	// This ordering ensures only one goroutine per process holds the fcntl
	// lock at a time, which is required because POSIX fcntl locks are
	// per-process (not per-fd or per-thread).
	if err := db.acquireWriterLock(); err != nil {
		db.rwlock.Unlock()
		return nil, err
	}
	db.checkEscalation()
	if db.lockFile != nil {
		if err := db.validateLockFile(); err != nil {
			_ = db.lockFile.ReleaseWriterLock()
			db.rwlock.Unlock()
			return nil, err
		}
	}
	// Once we have the writer lock then we can lock the meta pages so that
	// we can set up the transaction.
	db.metalock.Lock()
	defer db.metalock.Unlock()

	// Exit if the database is not open yet.
	if !db.opened {
		if db.lockFile != nil {
			_ = db.lockFile.ReleaseWriterLock()
		}
		db.rwlock.Unlock()
		return nil, berrors.ErrDatabaseNotOpen
	}

	// Exit if the database is not correctly mapped.
	if db.data == nil {
		if db.lockFile != nil {
			_ = db.lockFile.ReleaseWriterLock()
		}
		db.rwlock.Unlock()
		return nil, berrors.ErrInvalidMapping
	}

	// In multi-process mode, another process may have committed changes
	// since we last loaded the freelist. Skip in single-process mode
	// (no external commits possible).
	if !db.singleProcessEnabled() && db.lockFile != nil {
		if err := db.refreshForWriter(); err != nil {
			_ = db.lockFile.ReleaseWriterLock()
			db.rwlock.Unlock()
			return nil, err
		}
	}

	// Create a transaction associated with the database.
	t := &Tx{writable: true}
	t.init(db)
	db.rwtx = t

	// Order the file before reusing pages from a freelist read from disk.
	if db.adoptedFreelist {
		if err := db.orderWrites(); err != nil {
			db.rwtx = nil
			if db.lockFile != nil {
				_ = db.lockFile.ReleaseWriterLock()
			}
			db.rwlock.Unlock()
			return nil, err
		}
	}

	// Query the cross-process oldest reader txid from the lock file.
	// Add it as a synthetic readonly TXID so the freelist won't reclaim
	// pages still being read by readers in other processes.
	var crossProcessTxid common.Txid
	if db.lockFile != nil {
		crossProcessTxid = common.Txid(db.lockFile.OldestReaderTxid(uint64(t.meta.Txid())))
		db.freelist.AddReadonlyTXID(crossProcessTxid)
	}

	// A reader at the unordered commit's txid keeps the pages it freed, which
	// the previous meta, the crash recovery point, still references.
	unorderedMeta := db.unorderedMeta
	if unorderedMeta != 0 {
		db.freelist.AddReadonlyTXID(unorderedMeta)
	}

	db.freelist.ReleasePendingPages()

	// Remove the synthetic txids after release is done.
	if db.lockFile != nil {
		db.freelist.RemoveReadonlyTXID(crossProcessTxid)
	}
	if unorderedMeta != 0 {
		db.freelist.RemoveReadonlyTXID(unorderedMeta)
	}

	return t, nil
}

// orderWrites orders every earlier write to the file before later ones,
// making the newest meta page written the crash recovery point.
//
// The caller holds rwlock. With Options.OrderWrites set, the barrier runs
// inside that hook, which is called only when a barrier is due.
func (db *DB) orderWrites() error {
	if db.file != nil && (!db.NoSync || common.IgnoreNoSync) {
		// A failed barrier wraps ErrSyncFailed inside barrier, so a hook that
		// returns its error unchanged preserves the wrap. Track whether the
		// barrier actually succeeded so a hook that returns nil without
		// running sync or after swallowing a sync failure cannot clear
		// adoptedFreelist.
		var synced bool
		var syncErr error
		barrier := func() error {
			if err := barrierfsync(db); err != nil {
				syncErr = fmt.Errorf("%w: order writes: %w", berrors.ErrSyncFailed, err)
				return syncErr
			}
			synced = true
			return nil
		}
		if hook := db.orderWritesHook; hook != nil {
			if err := hook(barrier); err != nil {
				return err
			}
			if !synced {
				if syncErr != nil {
					return syncErr
				}
				// Fail closed: clearing adoptedFreelist without the barrier
				// would let this writer reuse pages an earlier meta needs.
				return errors.New("order writes: OrderWrites hook returned without calling sync")
			}
		} else if err := barrier(); err != nil {
			return err
		}
	}
	db.adoptedFreelist = false
	db.unorderedMeta = 0
	return nil
}

// beforeSingleProcessAccessHook is a test-only seam for aligning concurrent
// accesses to the local fast-path flag.
var beforeSingleProcessAccessHook func()

func (db *DB) singleProcessEnabled() bool {
	if beforeSingleProcessAccessHook != nil {
		beforeSingleProcessAccessHook()
	}
	db.lockFileMu.Lock()
	defer db.lockFileMu.Unlock()
	return db.singleProcess
}

func (db *DB) setSingleProcess(enabled bool) {
	if beforeSingleProcessAccessHook != nil {
		beforeSingleProcessAccessHook()
	}
	db.lockFileMu.Lock()
	db.singleProcess = enabled
	db.lockFileMu.Unlock()
}

// afterWriterCountIncrementHook is a test-only seam for scheduling another
// opener between the writer count increment and access mode transition.
var afterWriterCountIncrementHook func(*DB, uint32)

// enterAccessMode registers this process as a writer-capable opener and
// determines whether to use the single-process fast path or full
// multi-process coordination.
//
// Single-process mode skips refreshForWriter and the beginTx remap check
// because no external writer can grow the file or commit changes.
//
// Must be called during db.Open() before any transactions.
func (db *DB) enterAccessMode() error {
	newCount := db.lockFile.IncrementWriterCount()
	if afterWriterCountIncrementHook != nil {
		afterWriterCountIncrementHook(db, newCount)
	}
	db.setSingleProcess(db.lockFile.transitionAccessMode(newCount))
	return nil
}

// exitAccessMode unregisters this process as a writer-capable opener.
// If this was the last writer, resets accessMode to available.
// Must be called during db.close().
func (db *DB) exitAccessMode() {
	if db.lockFile == nil {
		return
	}
	db.setSingleProcess(false)
	if db.lockFile.DecrementWriterCount() == 0 {
		db.lockFile.SetAccessMode(accessModeAvailable)
	}
}

// beforeOpenFreelistTxidHook is a test-only seam for scheduling a commit
// between the txid marker read and the freelist load.
var beforeOpenFreelistTxidHook func(*DB)

// beforeWriterLockHook is a test-only seam for scheduling an opener between
// the escalation check and writer-lock acquisition.
var beforeWriterLockHook func(*DB)

func (db *DB) acquireWriterLock() error {
	if beforeWriterLockHook != nil {
		beforeWriterLockHook(db)
	}
	if db.lockFile == nil {
		return nil
	}
	return db.lockFile.AcquireWriterLock()
}

// checkEscalation checks whether another writer-capable process has opened the
// DB and needs this process to transition from single-process fast path to full
// multi-process coordination.
func (db *DB) checkEscalation() {
	db.lockFileMu.Lock()
	defer db.lockFileMu.Unlock()
	if !db.singleProcess || db.lockFile == nil {
		return
	}
	mode := db.lockFile.AccessMode()
	if mode < accessModeEscalating {
		return
	}
	// Another process has opened. Escalate to multi-process mode.
	db.lockFile.SetAccessMode(accessModeMulti)
	db.singleProcess = false
	// Keep lastKnownTxid unchanged: it names the txid represented by this
	// handle's in-memory freelist. If another process committed before this
	// handle reached the writer lock, refreshForWriter will see the newer
	// meta txid and reload; if not, forcing the value backward would reload
	// the current freelist as if it were external state.
}

// refreshForWriter refreshes the in-memory database state after
// acquiring the cross-process writer lock. Another process may have
// committed changes since this process last loaded its state.
//
// The meta pages are pointers into the MAP_SHARED mmap, so they
// already reflect writes by other processes. However, the in-memory
// freelist is a decoded copy that must be reloaded from disk when
// another process has committed.
//
// We detect external commits by comparing the current meta txid with
// the last txid we saw. If they differ, another process committed and
// we must reload.
//
// When the freelist page lies beyond the current mmap (another
// process grew the file), we remap first. The remap acquires
// mmaplock.Lock(), which waits for active readers to finish.
//
// Must be called with metalock and rwlock held and the cross-process
// writer lock acquired.
func (db *DB) refreshForWriter() error {
	if !db.hasSyncedFreelist() {
		// NoFreelistSync mode: the freelist is reconstructed from a
		// full page scan rather than persisted to disk. Each process
		// maintains an independent in-memory freelist that diverges
		// after writes, leading to silent page-level corruption.
		return errors.New("bbolt: NoFreelistSync is not compatible with multi-process concurrent access; disable NoFreelistSync or use single-process mode")
	}

	// Check if the meta txid has changed since our last observation.
	// The meta is a pointer into the MAP_SHARED mmap, so it reflects
	// the latest committed state on disk.
	currentTxid := uint64(db.meta().Txid())
	if currentTxid == db.lastKnownTxid {
		// No external commit since our last write. The in-memory
		// freelist is still accurate.
		return nil
	}

	// Another process committed. We need to reload the freelist.

	// Check if we need to remap: the freelist page or the HWM page
	// may lie beyond our current mmap.
	meta := db.meta()
	freelistPgid := meta.Freelist()
	hwm := meta.Pgid() // high water mark: first unallocated page

	maxNeeded := int(hwm) * db.pageSize
	if int(freelistPgid)*db.pageSize > maxNeeded {
		maxNeeded = int(freelistPgid+1) * db.pageSize
	}
	if maxNeeded > db.datasz {
		// Another process grew the file beyond our mmap. Remap.
		if err := db.mmap(maxNeeded); err != nil {
			return fmt.Errorf("bbolt: remap for writer refresh: %w", err)
		}
		// Re-read meta after remap (pointers changed).
		meta = db.meta()
	}

	// Reload the freelist from the current on-disk state.
	// The previous freelist holds only Go-managed memory (maps, slices)
	// with no external resources, so it is safe to let the GC reclaim it.
	return db.reloadFreelist(meta)
}

func (db *DB) deferReloadedFreePagesForActiveReaders(metaTxid common.Txid) {
	if db.freelist == nil {
		return
	}

	oldest := metaTxid
	if localOldest, ok := db.oldestReadonlyTxid(); ok && localOldest < oldest {
		oldest = localOldest
	}
	if db.lockFile != nil {
		crossProcessOldest := common.Txid(db.lockFile.OldestReaderTxid(uint64(metaTxid)))
		if crossProcessOldest < oldest {
			oldest = crossProcessOldest
		}
	}
	if oldest >= metaTxid {
		return
	}

	db.freelist.DeferFreePages(metaTxid)
}

// removeTx removes a transaction from the database.
func (db *DB) removeTx(tx *Tx) {
	// Release the read lock on the mmap unless the transaction pinned a
	// heap buffer instead.
	if tx.data == nil {
		db.mmaplock.RUnlock()
	}

	// Use the meta lock to restrict access to the DB object.
	db.metalock.Lock()

	db.removeReadonlyTxid(tx.meta.Txid())

	// Unlock the meta pages.
	db.metalock.Unlock()

	// Merge statistics.
	if db.stats != nil {
		db.statlock.Lock()
		db.stats.OpenTxN--
		db.stats.TxStats.add(&tx.stats)
		db.statlock.Unlock()
	}
}

// Update executes a function within the context of a read-write managed transaction.
// If no error is returned from the function then the transaction is committed.
// If an error is returned then the entire transaction is rolled back.
// Any error that is returned from the function or returned from the commit is
// returned from the Update() method.
//
// Attempting to manually commit or rollback within the function will cause a panic.
func (db *DB) Update(fn func(*Tx) error) error {
	t, err := db.Begin(true)
	if err != nil {
		return err
	}

	// Make sure the transaction rolls back in the event of a panic.
	defer func() {
		if t.db != nil {
			t.rollback()
		}
	}()

	// Mark as a managed tx so that the inner function cannot manually commit.
	t.managed = true

	// If an error is returned from the function then rollback and return error.
	err = fn(t)
	t.managed = false
	if err != nil {
		_ = t.Rollback()
		return err
	}

	return t.Commit()
}

// View executes a function within the context of a managed read-only transaction.
// Any error that is returned from the function is returned from the View() method.
//
// Attempting to manually rollback within the function will cause a panic.
func (db *DB) View(fn func(*Tx) error) error {
	t, err := db.Begin(false)
	if err != nil {
		return err
	}

	// Make sure the transaction rolls back in the event of a panic.
	defer func() {
		if t.db != nil {
			t.rollback()
		}
	}()

	// Mark as a managed tx so that the inner function cannot manually rollback.
	t.managed = true

	// If an error is returned from the function then pass it through.
	err = fn(t)
	t.managed = false
	if err != nil {
		_ = t.Rollback()
		return err
	}

	return t.Rollback()
}

// Batch calls fn as part of a batch. It behaves similar to Update,
// except:
//
// 1. concurrent Batch calls can be combined into a single Bolt
// transaction.
//
// 2. the function passed to Batch may be called multiple times,
// regardless of whether it returns error or not.
//
// This means that Batch function side effects must be idempotent and
// take permanent effect only after a successful return is seen in
// caller.
//
// The maximum batch size and delay can be adjusted with DB.MaxBatchSize
// and DB.MaxBatchDelay, respectively.
//
// Batch is only useful when there are multiple goroutines calling it.
func (db *DB) Batch(fn func(*Tx) error) error {
	errCh := make(chan error, 1)

	db.batchMu.Lock()
	if (db.batch == nil) || (db.batch != nil && len(db.batch.calls) >= db.MaxBatchSize) {
		// There is no existing batch, or the existing batch is full; start a new one.
		db.batch = &batch{
			db: db,
		}
		db.batch.timer = time.AfterFunc(db.MaxBatchDelay, db.batch.trigger)
	}
	db.batch.calls = append(db.batch.calls, call{fn: fn, err: errCh})
	if len(db.batch.calls) >= db.MaxBatchSize {
		// wake up batch, it's ready to run
		go db.batch.trigger()
	}
	db.batchMu.Unlock()

	err := <-errCh
	if err == trySolo {
		err = db.Update(fn)
	}
	return err
}

type call struct {
	fn  func(*Tx) error
	err chan<- error
}

type batch struct {
	db    *DB
	timer *time.Timer
	start sync.Once
	calls []call
}

// trigger runs the batch if it hasn't already been run.
func (b *batch) trigger() {
	b.start.Do(b.run)
}

// run performs the transactions in the batch and communicates results
// back to DB.Batch.
func (b *batch) run() {
	b.db.batchMu.Lock()
	b.timer.Stop()
	// Make sure no new work is added to this batch, but don't break
	// other batches.
	if b.db.batch == b {
		b.db.batch = nil
	}
	b.db.batchMu.Unlock()

retry:
	for len(b.calls) > 0 {
		var failIdx = -1
		err := b.db.Update(func(tx *Tx) error {
			for i, c := range b.calls {
				if err := safelyCall(c.fn, tx); err != nil {
					failIdx = i
					return err
				}
			}
			return nil
		})

		if failIdx >= 0 {
			// take the failing transaction out of the batch. it's
			// safe to shorten b.calls here because db.batch no longer
			// points to us, and we hold the mutex anyway.
			c := b.calls[failIdx]
			b.calls[failIdx], b.calls = b.calls[len(b.calls)-1], b.calls[:len(b.calls)-1]
			// tell the submitter re-run it solo, continue with the rest of the batch
			c.err <- trySolo
			continue retry
		}

		// pass success, or bolt internal errors, to all callers
		for _, c := range b.calls {
			c.err <- err
		}
		break retry
	}
}

// trySolo is a special sentinel error value used for signaling that a
// transaction function should be re-run. It should never be seen by
// callers.
var trySolo = errors.New("batch function returned an error and should be re-run solo")

type panicked struct {
	reason any
}

func (p panicked) Error() string {
	if err, ok := p.reason.(error); ok {
		return err.Error()
	}
	return fmt.Sprintf("panic: %v", p.reason)
}

func safelyCall(fn func(*Tx) error, tx *Tx) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = panicked{p}
		}
	}()
	return fn(tx)
}

// Sync executes fdatasync() against the database file handle, or Sync on the
// Storage. It returns ErrDatabaseNotOpen once the database has closed,
// including when it closed itself after its file paths changed.
//
// This is not necessary under normal operation, however, if you use NoSync
// then it allows you to force the database file to sync against the disk.
func (db *DB) Sync() (err error) {
	// Hold the mmap read lock as a reader does, so Close waits for the flush
	// and the file handle stays open through it.
	db.mmaplock.RLock()
	defer db.mmaplock.RUnlock()
	if !db.opened {
		return berrors.ErrDatabaseNotOpen
	}

	if lg := db.Logger(); lg != discardLogger {
		lg.Debugf("Syncing bbolt db (%s)", db.path)
		defer func() {
			if err != nil {
				lg.Errorf("[GOOS: %s, GOARCH: %s] syncing bbolt db (%s) failed: %v", runtime.GOOS, runtime.GOARCH, db.path, err)
			} else {
				lg.Debugf("Syncing bbolt db (%s) successfully", db.path)
			}
		}()
	}

	return db.sync()
}

// sync flushes written data: fdatasync on an OS file, Sync on a Storage.
func (db *DB) sync() error {
	if db.file == nil {
		return db.storage.Sync()
	}
	return fdatasync(db)
}

// Stats retrieves ongoing performance stats for the database.
// This is only updated when a transaction closes.
func (db *DB) Stats() Stats {
	var s Stats
	if db.stats != nil {
		db.statlock.RLock()
		s = *db.stats
		db.statlock.RUnlock()
	}
	return s
}

// This is for internal access to the raw data bytes from the C cursor, use
// carefully, or not at all.
func (db *DB) Info() *Info {
	common.Assert(db.data != nil, "database file isn't correctly mapped")
	return &Info{uintptr(unsafe.Pointer(&db.data[0])), db.pageSize}
}

// page retrieves a page reference from the mmap based on the current page size.
func (db *DB) page(id common.Pgid) *common.Page {
	pos := id * common.Pgid(db.pageSize)
	return (*common.Page)(unsafe.Pointer(&db.data[pos]))
}

// pageInBuffer retrieves a page reference from a given byte array based on the current page size.
func (db *DB) pageInBuffer(b []byte, id common.Pgid) *common.Page {
	return (*common.Page)(unsafe.Pointer(&b[id*common.Pgid(db.pageSize)]))
}

// meta retrieves the current meta page reference.
func (db *DB) meta() *common.Meta {
	// We have to return the meta with the highest txid which doesn't fail
	// validation. Otherwise, we can cause errors when in fact the database is
	// in a consistent state. metaA is the one with the higher txid.
	metaA := db.meta0
	metaB := db.meta1
	if db.meta1.Txid() > db.meta0.Txid() {
		metaA = db.meta1
		metaB = db.meta0
	}

	// Use higher meta page if valid. Otherwise, fallback to previous, if valid.
	if err := metaA.Validate(); err == nil {
		return metaA
	} else if err := metaB.Validate(); err == nil {
		return metaB
	}

	// This should never be reached, because both meta1 and meta0 were validated
	// on mmap() and we do fsync() on every write.
	panic("bolt.DB.meta(): invalid meta pages")
}

// allocate returns a contiguous block of memory starting at a given page.
func (db *DB) allocate(txid common.Txid, count int) (*common.Page, error) {
	// Allocate a temporary buffer for the page.
	var buf []byte
	if count == 1 {
		buf = db.pagePool.Get().([]byte)
	} else {
		buf = make([]byte, count*db.pageSize)
	}
	p := (*common.Page)(unsafe.Pointer(&buf[0]))
	p.SetOverflow(uint32(count - 1))

	// Use pages from the freelist if they are available.
	p.SetId(db.freelist.Allocate(txid, count))
	if p.Id() != 0 {
		return p, nil
	}

	// Resize mmap() if we're at the end.
	p.SetId(db.rwtx.meta.Pgid())
	var minsz = int((p.Id()+common.Pgid(count))+1) * db.pageSize
	if minsz >= db.datasz {
		if err := db.mmap(minsz); err != nil {
			if err == berrors.ErrMaxSizeReached {
				return nil, err
			} else {
				return nil, fmt.Errorf("mmap allocate error: %s", err)
			}
		}
	}

	// Move the page id high water mark.
	curPgid := db.rwtx.meta.Pgid()
	db.rwtx.meta.SetPgid(curPgid + common.Pgid(count))

	return p, nil
}

// grow grows the size of the database to the given sz.
func (db *DB) grow(sz int) error {
	// Ignore if the new size is less than available file size.
	lg := db.Logger()
	fileSize, err := db.fileSize()
	if err != nil {
		lg.Errorf("getting file size failed: %v", err)
		return err
	}
	if sz <= fileSize {
		return nil
	}

	// If the data is smaller than the alloc size then only allocate what's needed.
	// Once it goes over the allocation size then allocate in chunks.
	if db.datasz <= db.AllocSize {
		sz = db.datasz
	} else {
		sz += db.AllocSize
	}

	if !db.readOnly && db.MaxSize > 0 && sz > db.MaxSize {
		lg.Errorf("[GOOS: %s, GOARCH: %s] maximum db size reached, size: %d, db.MaxSize: %d", runtime.GOOS, runtime.GOARCH, sz, db.MaxSize)
		return berrors.ErrMaxSizeReached
	}

	// Truncate and fsync to ensure file size metadata is flushed.
	// https://github.com/boltdb/bolt/issues/284
	if !db.NoGrowSync && !db.readOnly {
		if runtime.GOOS != "windows" {
			// gofail: var resizeFileError string
			// return errors.New(resizeFileError)
			if err := db.storage.Truncate(int64(sz)); err != nil {
				lg.Errorf("[GOOS: %s, GOARCH: %s] truncating file failed, size: %d, db.datasz: %d, error: %v", runtime.GOOS, runtime.GOARCH, sz, db.datasz, err)
				return fmt.Errorf("file resize error: %s", err)
			}
		}
		if err := db.storage.Sync(); err != nil {
			lg.Errorf("[GOOS: %s, GOARCH: %s] syncing file failed, db.datasz: %d, error: %v", runtime.GOOS, runtime.GOARCH, db.datasz, err)
			return fmt.Errorf("file sync error: %s", err)
		}
		if db.Mlock {
			// unlock old file and lock new one
			if err := db.mrelock(fileSize, sz); err != nil {
				return fmt.Errorf("mlock/munlock error: %s", err)
			}
		}
	}

	return nil
}

// shrink truncates the database file to sz plus one allocation step once it
// exceeds that by more than another step, so growth and shrinking do not
// alternate. The caller holds the writer lock and has written a meta page
// whose high water mark fits in sz. The pages past it are free: no meta page
// that a reader or crash recovery can use references them. Mappings may stay
// larger than the file, since nothing reads those pages.
func (db *DB) shrink(sz int) error {
	if db.file == nil || db.Mlock || runtime.GOOS == "windows" {
		return nil
	}
	fileSize, err := db.fileSize()
	if err != nil {
		return err
	}
	target := sz + db.AllocSize
	if fileSize-target <= db.AllocSize {
		return nil
	}
	return db.storage.Truncate(int64(target))
}

// fileReplaced reports whether path now names a different file than the open
// database file. A removed path is not a replacement.
func (db *DB) fileReplaced(path string) (bool, error) {
	open, err := db.file.Stat()
	if err != nil {
		return false, err
	}
	current, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return !os.SameFile(open, current), nil
}

func (db *DB) IsReadOnly() bool {
	return db.readOnly
}

func (db *DB) freepages() (fids []common.Pgid, err error) {
	tx, err := db.beginTx()
	if err != nil {
		return nil, fmt.Errorf("freepages: open read only tx: %w", err)
	}
	defer func() {
		if rollbackErr := tx.Rollback(); rollbackErr != nil && err == nil {
			err = fmt.Errorf("freepages: rollback read only tx: %w", rollbackErr)
		}
	}()

	reachable := make(map[common.Pgid]*common.Page)
	nofreed := make(map[common.Pgid]bool)
	ech := make(chan error)
	var errs []error
	done := make(chan struct{})
	go func() {
		defer close(done)
		for e := range ech {
			errs = append(errs, e)
		}
	}()
	tx.recursivelyCheckBucket(&tx.root, reachable, nofreed, HexKVStringer(), ech)
	close(ech)
	<-done
	if len(errs) > 0 {
		return nil, fmt.Errorf("freepages: get all reachable pages: %w", errs[0])
	}

	// TODO: If check bucket reported any corruptions (ech) we shouldn't proceed to freeing the pages.

	// The freelist page the meta references stays allocated so the next
	// commit can free it.
	if fl := tx.meta.Freelist(); fl != common.PgidNoFreelist {
		p := db.page(fl)
		for i := uint32(0); i <= p.Overflow(); i++ {
			reachable[fl+common.Pgid(i)] = p
		}
	}
	for i := common.Pgid(2); i < tx.meta.Pgid(); i++ {
		if _, ok := reachable[i]; !ok {
			fids = append(fids, i)
		}
	}
	return fids, nil
}

func newFreelist(freelistType FreelistType) fl.Interface {
	if freelistType == FreelistMapType {
		return fl.NewHashMapFreelist()
	}
	return fl.NewArrayFreelist()
}

// Options represents the options that can be set when opening a database.
type Options struct {
	// Timeout is the amount of time to wait to obtain a file lock.
	// When set to zero it will wait indefinitely.
	Timeout time.Duration

	// Sets the DB.NoGrowSync flag before memory mapping the file.
	NoGrowSync bool

	// Do not sync freelist to disk. This improves the database write performance
	// under normal operation, but requires a full database re-sync during recovery.
	NoFreelistSync bool

	// PreLoadFreelist sets whether to load the free pages when opening
	// the db file. Note when opening db in write mode, bbolt will always
	// load the free pages.
	PreLoadFreelist bool

	// FreelistType sets the backend freelist type. There are two options. Array which is simple but endures
	// dramatic performance degradation if database is large and fragmentation in freelist is common.
	// The alternative one is using hashmap, it is faster in almost all circumstances
	// but it doesn't guarantee that it offers the smallest page id available. In normal case it is safe.
	// The default type is array
	FreelistType FreelistType

	// Open database in read-only mode. Uses flock(..., LOCK_SH |LOCK_NB) to
	// grab a shared lock (UNIX).
	ReadOnly bool

	// Exclusive takes an exclusive lock on the database file in place of the
	// shared lock every other open takes, so opens in any process wait for
	// this handle to close, and this open waits up to Timeout for the open
	// handles to close. Offline maintenance that rewrites or replaces the file
	// uses it.
	Exclusive bool

	// Sets the DB.MmapFlags flag before memory mapping the file.
	MmapFlags int

	// InitialMmapSize is the initial mmap size of the database
	// in bytes. Read transactions won't block write transaction
	// if the InitialMmapSize is large enough to hold database mmap
	// size. (See DB.Begin for more information)
	//
	// If <=0, the initial map size is 0.
	// If initialMmapSize is smaller than the previous database size,
	// it takes no effect.
	//
	// Note: On Windows, due to platform limitations, the database file size
	// will be immediately resized to match `InitialMmapSize` (aligned to page size)
	// when the DB is opened. On non-Windows platforms, the file size will grow
	// dynamically based on the actual amount of written data, regardless of `InitialMmapSize`.
	// Refer to https://github.com/etcd-io/bbolt/issues/378#issuecomment-1378121966.
	InitialMmapSize int

	// PageSize overrides the default OS page size.
	PageSize int

	// MaxSize sets the maximum size of the data file. <=0 means no maximum.
	MaxSize int

	// NoSync sets the initial value of DB.NoSync. Normally this can just be
	// set directly on the DB itself when returned from Open(), but this option
	// is useful in APIs which expose Options but not the underlying DB.
	NoSync bool

	// OpenFile is used to open files. It defaults to os.OpenFile. This option
	// is useful for writing hermetic tests.
	OpenFile func(string, int, os.FileMode) (*os.File, error)

	// Mlock locks database file in memory when set to true.
	// It prevents potential page faults, however
	// used memory can't be reclaimed. (UNIX only)
	Mlock bool

	// Logger is the logger used for bbolt.
	Logger Logger

	// NoStatistics turns off statistics collection, Stats method will
	// return empty structure in this case. This can be beneficial for
	// performance under high-concurrency read-only transactions.
	NoStatistics bool

	// OrderWrites, when non-nil, runs the file barrier that Begin(true) takes
	// before a writer reuses pages from a freelist read from disk. A caller
	// that serializes its own flushes of the file (a writeback error is
	// reported to only one fsync of an open file description) uses it to run
	// that barrier inside its serialization.
	//
	// Begin calls OrderWrites at most once, only when the barrier is due (a
	// freelist was read from disk and the file syncs), so never for a
	// read-only transaction, with NoSync, or after a barrier has succeeded.
	// It is called while Begin holds the DB's single-writer and meta locks,
	// so the hook must not call Begin, View, Update, Batch or Commit on this
	// DB. A lock the hook takes is therefore ordered after the writer and
	// meta locks.
	//
	// The hook must call sync exactly once and return its error, or return a
	// non-nil error without calling sync (for example to refuse after an
	// earlier fatal failure). A failed sync returns an error wrapping
	// errors.ErrSyncFailed; return it unchanged to preserve that. An error
	// the hook returns on its own is returned from Begin as is. A hook that
	// returns nil without calling sync fails Begin. When the hook fails,
	// Begin releases the writer lock and returns the error, and the barrier
	// stays due, so the next Begin(true) calls the hook again.
	//
	// OrderWrites applies ONLY to Begin's barrier. It is not used by Commit,
	// CommitOrdered or any other sync: a caller that already holds its flush
	// lock across Commit would deadlock if Commit called back into it.
	OrderWrites func(sync func() error) error
}

func (o *Options) String() string {
	if o == nil {
		return "{}"
	}

	return fmt.Sprintf("{Timeout: %s, NoGrowSync: %t, NoFreelistSync: %t, PreLoadFreelist: %t, FreelistType: %s, ReadOnly: %t, Exclusive: %t, MmapFlags: %x, InitialMmapSize: %d, PageSize: %d, MaxSize: %d, NoSync: %t, OpenFile: %p, Mlock: %t, Logger: %p, NoStatistics: %t, OrderWrites: %p}",
		o.Timeout, o.NoGrowSync, o.NoFreelistSync, o.PreLoadFreelist, o.FreelistType, o.ReadOnly, o.Exclusive, o.MmapFlags, o.InitialMmapSize, o.PageSize, o.MaxSize, o.NoSync, o.OpenFile, o.Mlock, o.Logger, o.NoStatistics, o.OrderWrites)

}

// DefaultOptions represent the options used if nil options are passed into Open().
// No timeout is used which will cause Bolt to wait indefinitely for a lock.
var DefaultOptions = &Options{
	Timeout:      0,
	NoGrowSync:   false,
	FreelistType: FreelistArrayType,
}

// Stats represents statistics about the database.
type Stats struct {
	// Put `TxStats` at the first field to ensure it's 64-bit aligned. Note
	// that the first word in an allocated struct can be relied upon to be
	// 64-bit aligned. Refer to https://pkg.go.dev/sync/atomic#pkg-note-BUG.
	// Also refer to discussion in https://github.com/etcd-io/bbolt/issues/577.
	TxStats TxStats // global, ongoing stats.

	// Freelist stats
	FreePageN     int // total number of free pages on the freelist
	PendingPageN  int // total number of pending pages on the freelist
	FreeAlloc     int // total bytes allocated in free pages
	FreelistInuse int // total bytes used by the freelist

	// Transaction stats
	TxN     int // total number of started read transactions
	OpenTxN int // number of currently open read transactions
}

// Sub calculates and returns the difference between two sets of database stats.
// This is useful when obtaining stats at two different points and time and
// you need the performance counters that occurred within that time span.
func (s *Stats) Sub(other *Stats) Stats {
	if other == nil {
		return *s
	}
	var diff Stats
	diff.FreePageN = s.FreePageN
	diff.PendingPageN = s.PendingPageN
	diff.FreeAlloc = s.FreeAlloc
	diff.FreelistInuse = s.FreelistInuse
	diff.TxN = s.TxN - other.TxN
	diff.TxStats = s.TxStats.Sub(&other.TxStats)
	return diff
}

type Info struct {
	Data     uintptr
	PageSize int
}
