package stagedsync

import (
	"context"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/internal/vbkarchive"
)

const captureExit = 87

// Deliberately bypass all deferred session, transaction and database cleanup.
func exitCaptureChild() { os.Exit(captureExit) }

func TestCaptureDeepReorg(t *testing.T) {
	for _, v := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(v.name, func(t *testing.T) {
			setAheadFlags(t, false)
			t.Cleanup(statecfg.SetCommitmentV3(v.v3))
			dbg.BatchCommitments = false
			for _, phase := range []string{"archive-first", "execution-first"} {
				t.Run(phase, func(t *testing.T) {
					archiveFirst := phase == "archive-first"
					if flag.Arg(0) == "capture-exit" {
						require.Equal(t, 2, flag.NArg())
						testCaptureDeepReorg(t, flag.Arg(1), true, archiveFirst)
						t.Fatal("child did not exit during capture")
					}
					root := t.TempDir()
					ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
					defer cancel()
					cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCaptureDeepReorg$/^"+v.name+"$/^"+phase+"$", "--", "capture-exit", root)
					cmd.Env = append(os.Environ(), "TMPDIR="+root)
					out, err := cmd.CombinedOutput()
					var exit *exec.ExitError
					require.ErrorAs(t, err, &exit, "%s", out)
					require.Equal(t, captureExit, exit.ExitCode(), "%s", out)
					testCaptureDeepReorg(t, root, false, archiveFirst)
				})
			}
		})
	}
}

// Execution commits independently of archive intake. Interrupt either
// ordering of the final batch, then replace the entire unfinalized suffix on restart.
func testCaptureDeepReorg(t *testing.T, root string, child, archiveFirst bool) {
	const fork, depth, batch = 3, 64, 8
	ctx := t.Context()
	dirs := datadir.New(filepath.Join(root, "execution"))
	path := filepath.Join(root, "archive")
	fx, a, b := captureBranchesTo(t, vbkarchive.CaptureTarget(), fork+depth)
	old, chain := relinkCaptureBlocks(fx, a), relinkCaptureBlocks(fx, b)
	require.Equal(t, old[:fork], chain[:fork])
	boundary := a[fork-1].NumberU64()
	run := fx.captureStageRunner(t, dirs, a[0], boundary, nil)
	apply := func(blocks []*types.Block, start int, observer *accountObserver) {
		t.Helper()
		end := start + batch
		withCaptureStageDB(t, dirs, func(db kv.TemporalRwDB) { fx.installCaptureBlocks(t, db, blocks[start:end]) })
		run(blocks[start-1], observer, false, blocks[end-1].NumberU64())
	}
	check := func(db kv.RwDB, height, count uint64) {
		t.Helper()
		status, err := vbkarchive.InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Equal(t, height, status.Checkpoint)
		require.Equal(t, count, status.Pending)
		require.Nil(t, status.SavedNextHash)
		require.Nil(t, status.Scan)
	}
	durable := uint64(depth - batch)
	if archiveFirst {
		durable = depth
	}
	if child {
		fx.seedCaptureStage(t, dirs, a[:fork])
		db, err := vbkarchive.Open(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		client := captureClient(t, old[:fork])
		session, err := newCaptureSession(ctx, db, client)
		require.NoError(t, err)
		defer session.Close()
		run(fx.genesis, session.observer, false, boundary)
		last, err := session.Advance(ctx, fork)
		require.NoError(t, err)
		require.Equal(t, boundary, last)
		for start := fork; start < len(a)-batch; start += batch {
			apply(a, start, session.observer)
			require.NoError(t, session.writer.Flush(ctx))
		}
		if archiveFirst {
			// Observer delivery precedes the caller's transaction commit.
			sink := *session.observer
			sink.receive = func(c *accountCapture, err error) {
				require.NoError(t, err)
				session.observer.receive(c, nil)
				if c.number == boundary+depth {
					require.NoError(t, session.writer.Flush(ctx))
					check(db, boundary, depth)
					exitCaptureChild()
				}
			}
			apply(a, len(a)-batch, &sink)
			t.Fatal("missed last callback")
		}
		require.NoError(t, session.Close())
		paused := &pausedArchive{RwDB: db, started: make(chan struct{}), resume: make(chan struct{})}
		owner, cancel := context.WithCancel(ctx)
		defer cancel()
		volatile, err := newCaptureSession(owner, paused, client)
		require.NoError(t, err)
		defer func() { cancel(); _ = volatile.Close() }()
		apply(a, len(a)-batch, volatile.observer)
		select {
		case <-paused.started:
		case <-time.After(5 * time.Second):
			t.Fatal("no write in flight")
		}
		check(db, boundary, durable)
		volatile.writer.mu.Lock()
		accepted := volatile.writer.accepted
		volatile.writer.mu.Unlock()
		require.Equal(t, uint64(batch), accepted)
		exitCaptureChild()
	}
	client := captureClient(t, chain)
	func() {
		db, err := vbkarchive.Open(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		check(db, boundary, durable)
		session, err := newCaptureSession(ctx, db, client)
		require.NoError(t, err)
		defer session.Close()
		proof, err := vbkarchive.Lookup(ctx, db, vbkarchive.CaptureTarget(), old[len(old)-1], nil)
		require.NoError(t, err)
		require.Nil(t, proof)
		if archiveFirst {
			// Headers and senders survived but the execution transaction rolled
			// back. Replay over the same pending keys without creating duplicates.
			run(a[len(a)-batch-1], session.observer, false, boundary+depth)
			require.NoError(t, session.writer.Flush(ctx))
			check(db, boundary, depth)
		}
		// The first missing winner must block progress even though the other
		// branch has a durable candidate at that height.
		last, err := session.Advance(ctx, depth)
		require.ErrorIs(t, err, vbkarchive.ErrCaptureGap)
		require.Equal(t, boundary, last)
		run(a[len(a)-1], session.observer, true, 0)
		run(a[fork-1], nil, false, 0)
		for start := fork; start < len(b); start += batch {
			apply(b, start, session.observer)
			require.NoError(t, session.writer.Flush(ctx))
		}
		run(b[len(b)-1], nil, false, 0)
		check(db, boundary, depth+durable)
		last, err = session.Advance(ctx, depth/2)
		require.NoError(t, err)
		require.Equal(t, boundary+depth/2, last)
		require.NoError(t, session.Close())
		check(db, last, durable)
	}()
	func() {
		db, err := vbkarchive.Open(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		// A source reverting to the displaced branch must not roll back a
		// published checkpoint or retire the remaining candidates.
		last, err := vbkarchive.Advance(ctx, db, captureClient(t, old), depth)
		require.ErrorContains(t, err, "checkpoint conflict")
		require.Equal(t, boundary+depth/2, last)
		check(db, last, durable)
		last, err = vbkarchive.Advance(ctx, db, client, depth)
		require.NoError(t, err)
		require.Equal(t, boundary+depth, last)
		check(db, last, 0)
	}()
	checkCaptureReorgProofs(t, path, client, old, chain)
}
