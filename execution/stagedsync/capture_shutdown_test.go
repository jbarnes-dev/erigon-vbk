package stagedsync

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc"
)

// Signal only when Flush reaches its wait select, after snapshotting
// the accepted prefix under the writer mutex.
type flushWait struct {
	context.Context
	started chan struct{}
	once    sync.Once
}

func (w *flushWait) Done() <-chan struct{} {
	w.once.Do(func() { close(w.started) })
	return w.Context.Done()
}

type pauseSecondWrite struct {
	*pausedArchive
	first chan struct{}
	calls int
}

func (db *pauseSecondWrite) Update(ctx context.Context, fn func(kv.RwTx) error) error {
	db.calls++
	if db.calls == 1 {
		close(db.first)
		return db.RwDB.Update(ctx, fn)
	}
	return db.pausedArchive.Update(ctx, fn)
}

type stalledFinality struct {
	captureChain
	started chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func (f *stalledFinality) ChainId(ctx context.Context) (hexutil.Uint64, error) {
	f.once.Do(func() { close(f.started) })
	select {
	case <-f.resume:
		return 1, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func TestCaptureSessionShutdown(t *testing.T) {
	setAheadFlags(t, false)
	t.Cleanup(statecfg.SetCommitmentV3(true))
	ctx := t.Context()
	target := vbkarchive.CaptureTarget()
	fx, blocks, _ := captureReorgBranches(t, target)
	chain := relinkCaptureBlocks(fx, blocks)
	var records []*accountCapture
	observer := &accountObserver{address: target, receive: func(c *accountCapture, err error) {
		require.NoError(t, err)
		records = append(records, c)
	}}
	verdict, err := fx.execBlocks(t, blocks, fromBlockStart, stages.ModeApplyingBlocks, observer)
	require.NoError(t, err)
	require.Nil(t, verdict)
	require.Len(t, records, 6)
	client := captureClient(t, chain)
	for _, abort := range []bool{false, true} {
		name := "drain"
		if abort {
			name = "abort"
		}
		t.Run(name, func(t *testing.T) {
			db, err := vbkarchive.Open(ctx, t.TempDir())
			require.NoError(t, err)
			defer db.Close()
			paused := &pausedArchive{RwDB: db, started: make(chan struct{}), resume: make(chan struct{})}
			owner, cancel := context.WithCancel(ctx)
			session, err := newCaptureSession(owner, paused, client)
			require.NoError(t, err)
			defer func() { cancel(); _ = session.Close() }()
			for _, c := range records {
				session.observer.receive(c, nil)
			}
			select {
			case <-paused.started:
			case <-time.After(5 * time.Second):
				t.Fatal("write did not start")
			}
			waitCtx, stop := context.WithCancel(ctx)
			defer stop()
			wait := &flushWait{Context: waitCtx, started: make(chan struct{})}
			result := make(chan error, 1)
			go func() { result <- session.writer.Flush(wait) }()
			select {
			case <-wait.started:
			case <-time.After(5 * time.Second):
				t.Fatal("flush did not wait")
			}
			stop()
			select {
			case err = <-result:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				t.Fatal("canceled flush did not return")
			}
			require.NoError(t, session.writer.Err())
			closed := make(chan error, 1)
			go func() { closed <- session.Close() }()
			select {
			case <-session.polls.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("close did not start")
			}
			require.Eventually(t, func() bool { return !session.writer.active() }, 5*time.Second, time.Millisecond)
			select {
			case <-closed:
				t.Fatal("Close returned with an outstanding write")
			default:
			}
			if abort {
				cancel()
			} else {
				close(paused.resume)
			}
			select {
			case err = <-closed:
			case <-time.After(5 * time.Second):
				t.Fatal("writer did not stop")
			}
			if abort {
				require.ErrorIs(t, err, context.Canceled)
				require.ErrorIs(t, session.writer.Flush(ctx), context.Canceled)
			} else {
				require.NoError(t, err)
				require.NoError(t, session.writer.Flush(ctx))
			}
			require.Empty(t, session.writer.queue)
			snapshot, err := vbkarchive.InspectRecovery(ctx, db)
			require.NoError(t, err)
			if abort {
				require.Zero(t, snapshot.Pending)
			} else {
				require.Equal(t, uint64(len(records)), snapshot.Pending)
			}
		})
	}
	t.Run("prefix under MDBX contention", func(t *testing.T) {
		db, err := vbkarchive.Open(ctx, t.TempDir())
		require.NoError(t, err)
		defer db.Close()
		// Hold the real MDBX writer for the first capture, then pause the
		// second before it can enter MDBX.
		paused := &pausedArchive{RwDB: db, started: make(chan struct{}), resume: make(chan struct{})}
		owner, cancel := context.WithCancel(ctx)
		second := &pauseSecondWrite{pausedArchive: paused, first: make(chan struct{})}
		session, err := newCaptureSession(owner, second, client)
		require.NoError(t, err)
		defer func() { cancel(); _ = session.Close() }()
		held, err := db.BeginRw(ctx)
		require.NoError(t, err)
		defer held.Rollback()
		session.observer.receive(records[0], nil)
		select {
		case <-second.first:
		case <-time.After(5 * time.Second):
			t.Fatal("first update did not start")
		}
		wait := &flushWait{Context: ctx, started: make(chan struct{})}
		result := make(chan error, 1)
		go func() { result <- session.writer.Flush(wait) }()
		select {
		case <-wait.started:
		case <-time.After(5 * time.Second):
			t.Fatal("flush did not wait")
		}
		session.observer.receive(records[1], nil)
		held.Rollback()
		select {
		case <-paused.started:
		case <-time.After(5 * time.Second):
			t.Fatal("second write did not start")
		}
		select {
		case err = <-result:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("flush did not finish")
		}
		close(paused.resume)
		require.NoError(t, session.Close())
		snapshot, err := vbkarchive.InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Equal(t, uint64(2), snapshot.Pending)
	})
	t.Run("stalled finality", func(t *testing.T) {
		db, err := vbkarchive.Open(ctx, t.TempDir())
		require.NoError(t, err)
		defer db.Close()
		source := &stalledFinality{captureChain: chain, started: make(chan struct{}), resume: make(chan struct{})}
		server := rpc.NewServer(1, false, false, false, log.New(), 0)
		defer server.Stop()
		require.NoError(t, server.RegisterName("eth", source))
		slow := rpc.DialInProc(server, log.New())
		defer slow.Close()

		session, err := newCaptureSession(ctx, db, slow)
		require.NoError(t, err)
		defer session.Close()
		defer close(source.resume)
		session.observer.receive(records[0], nil)
		result := make(chan error, 1)
		go func() { _, err := session.Advance(ctx, 1); result <- err }()
		select {
		case <-source.started:
		case <-time.After(5 * time.Second):
			t.Fatal("RPC did not start")
		}
		// A stalled RPC must not hold a database write transaction.
		for _, c := range records[1:] {
			session.observer.receive(c, nil)
		}
		wait, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		require.NoError(t, session.writer.Flush(wait))
		queued, stop := context.WithCancel(ctx)
		defer stop()
		second := &flushWait{Context: queued, started: make(chan struct{})}
		other := make(chan error, 1)
		go func() { _, err := session.Advance(second, 1); other <- err }()
		select {
		case <-second.started:
		case <-time.After(5 * time.Second):
			t.Fatal("second poll did not reach gate")
		}
		stop()
		select {
		case err = <-other:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Fatal("canceled poll did not return")
		}
		closed := make(chan error, 1)
		go func() { closed <- session.Close() }()
		select {
		case err = <-closed:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("close did not interrupt RPC")
		}
		select {
		case err = <-result:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Fatal("active poll did not return")
		}
		snapshot, err := vbkarchive.InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Zero(t, snapshot.Checkpoint)
		require.Equal(t, uint64(6), snapshot.Pending)
		last, err := vbkarchive.Advance(ctx, db, client, 6)
		require.NoError(t, err)
		require.Equal(t, uint64(chain[5].Number), last)
		proof, err := vbkarchive.Lookup(ctx, db, target, chain[5], []common.Hash{{}})
		require.NoError(t, err)
		require.NotNil(t, proof)
	})
}
