package bbolt

import (
	stderrors "errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aperturerobotics/bbolt/errors"
)

// openAdoptedFreelist returns a DB reopened with opts, so its writer's first
// Begin owes an ordering barrier (adoptedFreelist is set).
func openAdoptedFreelist(t *testing.T, opts *Options) (*DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, 0o600, nil)
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("b"))
		if err != nil {
			return err
		}
		return b.Put([]byte("k"), []byte("v"))
	}))
	require.NoError(t, db.Close())

	db, err = Open(path, 0o600, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	require.True(t, db.adoptedFreelist)
	return db, path
}

func TestOrderWritesHookRunsOnceOnBegin(t *testing.T) {
	var calls int
	db, _ := openAdoptedFreelist(t, &Options{OrderWrites: func(sync func() error) error {
		calls++
		return sync()
	}})

	// A read-only Begin owes no barrier.
	rtx, err := db.Begin(false)
	require.NoError(t, err)
	require.NoError(t, rtx.Rollback())
	require.Zero(t, calls)
	require.True(t, db.adoptedFreelist)

	tx, err := db.Begin(true)
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	require.False(t, db.adoptedFreelist)
	require.NoError(t, tx.Rollback())

	// The barrier is no longer due.
	for i := 0; i < 2; i++ {
		tx, err = db.Begin(true)
		require.NoError(t, err)
		require.NoError(t, tx.Rollback())
	}
	require.Equal(t, 1, calls)
}

func TestOrderWritesHookNotCalledWithoutBarrier(t *testing.T) {
	var calls int
	opts := &Options{
		NoSync: true,
		OrderWrites: func(sync func() error) error {
			calls++
			return sync()
		},
	}
	db, _ := openAdoptedFreelist(t, opts)
	tx, err := db.Begin(true)
	require.NoError(t, err)
	require.NoError(t, tx.Rollback())
	require.Zero(t, calls)
}

func TestOrderWritesNilHookUnchanged(t *testing.T) {
	db, _ := openAdoptedFreelist(t, nil)
	tx, err := db.Begin(true)
	require.NoError(t, err)
	require.False(t, db.adoptedFreelist)
	require.NoError(t, tx.Rollback())

	// A failed barrier still wraps ErrSyncFailed, and stays due.
	db.rwlock.Lock()
	defer db.rwlock.Unlock()
	db.adoptedFreelist = true
	err = failSync(t, db, func() error { return db.orderWrites() })
	require.ErrorIs(t, err, errors.ErrSyncFailed)
	require.True(t, db.adoptedFreelist)
}

// failSync runs sync against a closed file, so its barrier fails, then
// restores the real file.
func failSync(t *testing.T, db *DB, sync func() error) error {
	t.Helper()
	orig := db.file
	bad, err := os.Open(orig.Name())
	require.NoError(t, err)
	require.NoError(t, bad.Close())
	db.file = bad
	defer func() { db.file = orig }()
	return sync()
}

// TestOrderWritesHookHoldsWriterLock checks that the hook runs under rwlock.
func TestOrderWritesHookHoldsWriterLock(t *testing.T) {
	var (
		db       *DB
		acquired atomic.Bool
		done     = make(chan error, 1)
	)
	hook := func(sync func() error) error {
		// The writer lock is held, so neither TryLock nor a concurrent
		// Begin(true) gets it until the hook returns.
		if db.rwlock.TryLock() {
			db.rwlock.Unlock()
			t.Error("rwlock free inside OrderWrites")
		}
		go func() {
			tx, err := db.Begin(true)
			if err == nil {
				acquired.Store(true)
				err = tx.Rollback()
			}
			done <- err
		}()
		time.Sleep(50 * time.Millisecond)
		if acquired.Load() {
			t.Error("concurrent Begin(true) ran inside OrderWrites")
		}
		return sync()
	}
	db, _ = openAdoptedFreelist(t, &Options{OrderWrites: hook})

	tx, err := db.Begin(true)
	require.NoError(t, err)
	require.False(t, acquired.Load())
	// The concurrent writer proceeds only once this one ends.
	require.NoError(t, tx.Rollback())
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("concurrent Begin(true) never ran")
	}
	require.True(t, acquired.Load())
}

func TestOrderWritesHookSyncFailure(t *testing.T) {
	var calls int
	var sawErr error
	fail := true
	var db *DB
	db, _ = openAdoptedFreelist(t, &Options{OrderWrites: func(sync func() error) error {
		calls++
		if fail {
			sawErr = failSync(t, db, sync)
			return sawErr
		}
		return sync()
	}})

	tx, err := db.Begin(true)
	require.Nil(t, tx)
	require.ErrorIs(t, err, errors.ErrSyncFailed)
	require.Equal(t, sawErr, err)
	require.Equal(t, 1, calls)
	require.True(t, db.adoptedFreelist)
	require.Nil(t, db.rwtx)
	require.True(t, db.rwlock.TryLock(), "rwlock leaked")
	db.rwlock.Unlock()

	// The retry still runs the barrier and succeeds.
	fail = false
	tx, err = db.Begin(true)
	require.NoError(t, err)
	require.Equal(t, 2, calls)
	require.False(t, db.adoptedFreelist)
	require.NoError(t, tx.Rollback())
}

func TestOrderWritesHookRefusal(t *testing.T) {
	refuse := stderrors.New("prior fatal flush error")
	var calls int
	var refusing = true
	db, _ := openAdoptedFreelist(t, &Options{OrderWrites: func(sync func() error) error {
		calls++
		if refusing {
			return refuse
		}
		return sync()
	}})

	tx, err := db.Begin(true)
	require.Nil(t, tx)
	require.Equal(t, refuse, err)
	require.NotErrorIs(t, err, errors.ErrSyncFailed)
	require.True(t, db.adoptedFreelist)
	require.Nil(t, db.rwtx)
	require.True(t, db.rwlock.TryLock(), "rwlock leaked")
	db.rwlock.Unlock()

	// Update rolls back cleanly and reports the same error.
	require.Equal(t, refuse, db.Update(func(tx *Tx) error {
		t.Error("update ran despite refusal")
		return nil
	}))
	require.Equal(t, 2, calls)

	refusing = false
	tx, err = db.Begin(true)
	require.NoError(t, err)
	require.Equal(t, 3, calls)
	require.False(t, db.adoptedFreelist)
	require.NoError(t, tx.Rollback())
}

func TestOrderWritesHookSyncFailureThenRefusal(t *testing.T) {
	// A hook that records a failure and refuses the next call, as a store
	// that fails closed after a fatal flush does.
	var failed error
	var calls int
	var db *DB
	db, _ = openAdoptedFreelist(t, &Options{OrderWrites: func(sync func() error) error {
		calls++
		if failed != nil {
			return failed
		}
		failed = failSync(t, db, sync)
		return failed
	}})
	_, err := db.Begin(true)
	require.ErrorIs(t, err, errors.ErrSyncFailed)
	_, err = db.Begin(true)
	require.ErrorIs(t, err, errors.ErrSyncFailed)
	require.Equal(t, 2, calls)
	require.True(t, db.adoptedFreelist)
	require.True(t, db.rwlock.TryLock(), "rwlock leaked")
	db.rwlock.Unlock()
}

func TestOrderWritesHookMustCallSync(t *testing.T) {
	var skip = true
	db, _ := openAdoptedFreelist(t, &Options{OrderWrites: func(sync func() error) error {
		if skip {
			return nil
		}
		return sync()
	}})

	// Returning nil without the barrier fails closed.
	tx, err := db.Begin(true)
	require.Nil(t, tx)
	require.Error(t, err)
	require.True(t, db.adoptedFreelist)
	require.True(t, db.rwlock.TryLock(), "rwlock leaked")
	db.rwlock.Unlock()

	skip = false
	tx, err = db.Begin(true)
	require.NoError(t, err)
	require.False(t, db.adoptedFreelist)
	require.NoError(t, tx.Rollback())
}

func TestOrderWritesHookNotCalledByCommit(t *testing.T) {
	// Model a caller whose flush lock is held across Commit and taken by the
	// hook: Commit calling the hook would self-deadlock.
	var (
		flushMtx sync.Mutex
		calls    atomic.Int32
	)
	db, _ := openAdoptedFreelist(t, &Options{OrderWrites: func(sync func() error) error {
		calls.Add(1)
		flushMtx.Lock()
		defer flushMtx.Unlock()
		return sync()
	}})

	finished := make(chan struct{})
	go func() {
		defer close(finished)
		tx, err := db.Begin(true)
		if !assert.NoError(t, err) {
			return
		}
		assert.Equal(t, int32(1), calls.Load())
		b := tx.Bucket([]byte("b"))
		assert.NoError(t, b.Put([]byte("a"), []byte("1")))
		flushMtx.Lock()
		assert.NoError(t, tx.Commit())
		flushMtx.Unlock()

		tx, err = db.Begin(true)
		if !assert.NoError(t, err) {
			return
		}
		assert.NoError(t, tx.Bucket([]byte("b")).Put([]byte("c"), []byte("2")))
		flushMtx.Lock()
		assert.NoError(t, tx.CommitOrdered())
		flushMtx.Unlock()
		assert.Equal(t, int32(1), calls.Load())
	}()
	select {
	case <-finished:
	case <-time.After(20 * time.Second):
		t.Fatal("Commit deadlocked on the OrderWrites flush lock")
	}
	require.Equal(t, int32(1), calls.Load())
}

func TestOrderWritesHookReopenAfterCommitOrdered(t *testing.T) {
	// After a CommitOrdered and reopen, the next Begin(true) calls the hook
	// again, since the reloaded freelist is adopted from disk.
	var calls int
	opts := &Options{OrderWrites: func(sync func() error) error {
		calls++
		return sync()
	}}
	db, path := openAdoptedFreelist(t, opts)
	tx, err := db.Begin(true)
	require.NoError(t, err)
	require.NoError(t, tx.Bucket([]byte("b")).Put([]byte("x"), []byte("y")))
	require.NoError(t, tx.CommitOrdered())
	require.Equal(t, 1, calls)
	require.NoError(t, db.Close())

	db, err = Open(path, 0o600, opts)
	require.NoError(t, err)
	defer db.Close()
	tx, err = db.Begin(true)
	require.NoError(t, err)
	require.Equal(t, 2, calls)
	require.NoError(t, tx.Rollback())
}
