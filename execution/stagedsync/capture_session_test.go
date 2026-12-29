package stagedsync

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal/temporaltest"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/internal/vbkarchive"
)

// Each batch commits execution on the same temporal database. Archive
// publication and any failures are independent of that transaction.
func captureRunner(t *testing.T, fx *resumeBALFixture, blocks []*types.Block) func(int, int, *accountObserver) {
	t.Helper()
	ctx := t.Context()
	dirs := datadir.New(t.TempDir())
	db := temporaltest.NewTestDB(t, dirs, temporaltest.WithStepSize(256))
	fx.seed(t, db, fromBlockStart)
	// The synthetic deployment-height chain starts immediately after the
	// two genesis tasks. Persist the index used when reopening commitments.
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		for i, b := range blocks {
			if err := rawdbv3.TxNums.Append(tx, b.NumberU64(), uint64(1+5*(i+1))); err != nil {
				return err
			}
		}
		return nil
	}))
	headers := map[uint64]*types.Header{fx.genesis.NumberU64(): fx.genesis.Header()}
	for _, b := range blocks {
		headers[b.NumberU64()] = b.Header()
	}
	return func(first, end int, observer *accountObserver) {
		t.Helper()
		tx, err := db.BeginTemporalRw(ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		logger := log.New()
		sd, err := execctx.NewSharedDomains(ctx, tx, logger, execctx.WithParaTrieDB(db))
		require.NoError(t, err)
		defer sd.Close()
		lastTx, lastBlock, err := sd.SeekCommitment(ctx, tx)
		require.NoError(t, err)
		require.Equal(t, uint64(1+5*first), lastTx)
		if first > 0 {
			require.Equal(t, blocks[first-1].NumberU64(), lastBlock)
		}
		sd.SetTxNum(lastTx + 1)
		cfg := fx.executionConfig(t, db, dirs, blocks[first])
		cfg.capture = observer
		rng := execRange{blockNum: blocks[first].NumberU64(), initialTxNum: lastTx, inputTxNum: lastTx + 1, maxBlockNum: blocks[end-1].NumberU64()}
		src := captureBALSource{multiBlockSource: &multiBlockSource{blocks: blocks[first:end], headers: headers}}
		out, err := ExecV3(ctx, cfg, sd, tx, stages.ModeApplyingBlocks, true, "session", rng, src, logger)
		require.NoError(t, err)
		require.Nil(t, out.verdict)
		require.Nil(t, out.exhausted)
		require.Equal(t, rng.maxBlockNum, out.lastCommittedBlockNum)
		require.NoError(t, sd.Commit(ctx, out.applyTx))
	}
}

type failingCaptureDB struct {
	kv.RwDB
	remaining int
	failure   error
}

func (db *failingCaptureDB) Update(ctx context.Context, fn func(kv.RwTx) error) error {
	if db.remaining == 0 {
		return db.failure
	}
	db.remaining--
	return db.RwDB.Update(ctx, fn)
}

func TestCaptureSession(t *testing.T) {
	for _, variant := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(variant.name, func(t *testing.T) {
			setAheadFlags(t, false)
			t.Cleanup(statecfg.SetCommitmentV3(variant.v3))
			dbg.BatchCommitments = false
			testCaptureSession(t)
		})
	}
}

func testCaptureSession(t *testing.T) {
	ctx := t.Context()
	target := vbkarchive.CaptureTarget()
	fx := newResumeBALFixtureAt(t, target)
	batches := make([]types.Transactions, 24)
	for i := range batches {
		batches[i] = fx.resumeTransactions(t, target, common.HexToAddress("0xa11"), uint64(i*3))
	}
	blocks := fx.assembleResumeChain(t, fx.block.Coinbase(), batches...)
	chain := relinkCaptureBlocks(fx, blocks)
	client := captureClient(t, chain)
	height := func(count int) uint64 { return uint64(chain[count-1].Number) }
	check := func(path string) {
		t.Helper()
		db, err := vbkarchive.OpenReadOnly(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		status, err := vbkarchive.Health(ctx, db, client, 0)
		require.NoError(t, err)
		require.Zero(t, status.Pending)
		require.Equal(t, height(24), status.Checkpoint)
		for i, h := range chain {
			p, err := vbkarchive.Lookup(ctx, db, target, h, []common.Hash{{}})
			require.NoError(t, err)
			require.NotNil(t, p)
			require.NoError(t, trie.VerifyAccountProof(h.StateRoot, p))
			require.Len(t, p.StorageProof, 1)
			require.NoError(t, trie.VerifyStorageProof(p.StorageHash, p.StorageProof[0]))
			require.Equal(t, uint256.NewInt(uint64(8+i)), (*uint256.Int)(p.StorageProof[0].Value))
		}
	}
	open := func(path string, fn func(kv.RwDB)) {
		t.Helper()
		db, err := vbkarchive.Open(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		fn(db)
	}
	path := t.TempDir()
	var reference []*accountCapture
	open(path, func(db kv.RwDB) {
		run := captureRunner(t, fx, blocks)
		session, err := newCaptureSession(ctx, db, client)
		require.NoError(t, err)
		defer session.Close()
		require.False(t, session.observer.enabled(height(1)-1))
		observer := *session.observer
		observer.receive = func(c *accountCapture, err error) {
			reference = append(reference, c)
			session.observer.receive(c, err)
		}
		for i := range 4 {
			run(6*i, 6*i+6, &observer)
			if i == 3 {
				break
			}
			last, err := session.Advance(ctx, 4)
			require.NoError(t, err)
			require.Equal(t, height(4*(i+1)), last)
		}
		require.NoError(t, session.Close())
		require.False(t, session.observer.enabled(height(24)))
		_, err = session.Advance(ctx, 1)
		require.ErrorIs(t, err, context.Canceled)
		status, err := vbkarchive.InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Equal(t, height(12), status.Checkpoint)
		require.Equal(t, uint64(12), status.Pending)
	})
	require.Len(t, reference, 24)
	open(path, func(db kv.RwDB) {
		last, err := vbkarchive.Advance(ctx, db, client, 12)
		require.NoError(t, err)
		require.Equal(t, height(24), last)
	})
	check(path)

	// Stall the first update and fill every buffer position with a distinct
	// height. Overflow stops intake but Close must persist the accepted prefix.
	path = t.TempDir()
	open(path, func(db kv.RwDB) {
		owner, cancel := context.WithCancel(ctx)
		defer cancel()
		paused := &pausedArchive{RwDB: db, started: make(chan struct{}), resume: make(chan struct{})}
		session, err := newCaptureSession(owner, paused, client)
		require.NoError(t, err)
		defer func() { cancel(); _ = session.Close() }()
		session.observer.receive(reference[0], nil)
		select {
		case <-paused.started:
		case <-time.After(5 * time.Second):
			t.Fatal("write did not start")
		}
		for _, c := range reference[1:17] {
			require.True(t, session.observer.ready(c.number))
			session.observer.receive(c, nil)
		}
		require.False(t, session.observer.ready(height(18)))
		require.False(t, session.observer.enabled(height(19)))
		close(paused.resume)
		require.ErrorContains(t, session.Close(), "queue full")
	})
	open(path, func(db kv.RwDB) {
		session, err := newCaptureSession(ctx, db, client)
		require.NoError(t, err)
		defer session.Close()
		last, err := session.Advance(ctx, 24)
		require.ErrorIs(t, err, vbkarchive.ErrCaptureGap)
		require.Equal(t, height(17), last)
		// Replay one already published height as well as the missing suffix.
		for _, c := range reference[16:] {
			session.observer.receive(c, nil)
		}
		last, err = session.Advance(ctx, 24)
		require.NoError(t, err)
		require.Equal(t, height(24), last)
		require.NoError(t, session.Close())
	})
	check(path)

	// Fail the ninth enqueue. Execution still commits through block 18.
	path = t.TempDir()
	run := captureRunner(t, fx, blocks)
	open(path, func(db kv.RwDB) {
		cause := errors.New("injected archive write failure")
		fault := &failingCaptureDB{db, 8, cause}
		session, err := newCaptureSession(ctx, fault, client)
		require.NoError(t, err)
		defer session.Close()
		run(0, 6, session.observer)
		require.NoError(t, session.writer.Flush(ctx))
		run(6, 12, session.observer)
		_, err = session.Advance(ctx, 1)
		require.ErrorIs(t, err, cause)
		require.False(t, session.observer.enabled(height(13)))
		disabled := *session.observer
		disabled.ready = func(uint64) bool { t.Fatal("failed writer still received provisional proofs"); return false }
		run(12, 18, &disabled)
		require.ErrorIs(t, session.Close(), cause)
	})
	open(path, func(db kv.RwDB) {
		last, err := vbkarchive.Advance(ctx, db, client, 24)
		require.ErrorIs(t, err, vbkarchive.ErrCaptureGap)
		require.Equal(t, height(8), last)
		// This synthetic account has exactly one occupied slot. Supply its full
		// inventory and the independent clean run's proofs with intake stopped.
		for i := 8; i < 18; i++ {
			slots := map[common.Hash]common.Hash{crypto.Keccak256Hash(make([]byte, 32)): uint256.NewInt(uint64(8 + i)).Bytes32()}
			require.NoError(t, vbkarchive.RepairInventory(ctx, db, chain[i], reference[i].proof, slots))
		}
		source := captureClient(t, chain[:19])
		status, err := vbkarchive.Recover(ctx, db, source, 5)
		require.NoError(t, err)
		require.Equal(t, height(8), status.Finalized)
		require.Equal(t, height(13), status.Verified)
		blocked, err := newCaptureSession(ctx, db, client)
		require.Nil(t, blocked)
		require.ErrorContains(t, err, "scan")
	})
	open(path, func(db kv.RwDB) {
		status, err := vbkarchive.Recover(ctx, db, client, 5)
		require.NoError(t, err)
		require.Equal(t, height(18), status.Finalized)
		session, err := newCaptureSession(ctx, db, client)
		require.NoError(t, err)
		defer session.Close()
		run(18, 24, session.observer)
		last, err := session.Advance(ctx, 6)
		require.NoError(t, err)
		require.Equal(t, height(24), last)
		require.NoError(t, session.Close())
	})
	check(path)
}
