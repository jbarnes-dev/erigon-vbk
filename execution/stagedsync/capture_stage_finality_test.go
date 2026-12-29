package stagedsync

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc"
)

func TestCaptureSlotStage(t *testing.T) {
	for _, variant := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(variant.name, func(t *testing.T) {
			setAheadFlags(t, false)
			t.Cleanup(statecfg.SetCommitmentV3(variant.v3))
			dbg.BatchCommitments = false
			ctx := t.Context()
			fx, blocks, _ := captureReorgBranches(t, vbkarchive.CaptureTarget())
			chain := relinkCaptureBlocks(fx, blocks)
			db, err := vbkarchive.Open(ctx, t.TempDir())
			require.NoError(t, err)
			defer db.Close()

			var slot CaptureSlot
			run := func() {
				t.Helper()
				dirs := datadir.New(t.TempDir())
				fx.seedCaptureStage(t, dirs, blocks)
				stage := fx.captureStageRunner(t, dirs, blocks[0], 0, &slot)
				stage(fx.genesis, nil, false, blocks[len(blocks)-1].NumberU64())
			}
			check := func(checkpoint, pending uint64) {
				t.Helper()
				status, err := vbkarchive.InspectRecovery(ctx, db)
				require.NoError(t, err)
				require.Equal(t, checkpoint, status.Checkpoint)
				require.Equal(t, pending, status.Pending)
			}
			run()
			check(0, 0)
			_, err = slot.Advance(ctx, 1)
			require.Error(t, err)
			client := captureClient(t, chain[:2])
			require.NoError(t, slot.Start(db, client))
			defer slot.Close()
			require.Error(t, slot.Start(db, client))
			run()
			last, err := slot.Advance(ctx, 6)
			require.NoError(t, err)
			require.Equal(t, uint64(chain[1].Number), last)
			require.NoError(t, slot.Err())
			require.NoError(t, slot.Close())
			check(last, 4)
			run()
			check(last, 4)
			require.NoError(t, slot.Close())
		})
	}
}

func TestCaptureStageFinality(t *testing.T) {
	for _, v := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(v.name, func(t *testing.T) {
			setAheadFlags(t, false)
			t.Cleanup(statecfg.SetCommitmentV3(v.v3))
			dbg.BatchCommitments = false
			testCaptureStageFinality(t)
		})
	}
}

func testCaptureStageFinality(t *testing.T) {
	ctx := t.Context()
	logger := log.New()
	dirs, path := datadir.New(t.TempDir()), t.TempDir()
	fx, a, b := captureReorgBranches(t, vbkarchive.CaptureTarget())
	old, chain := relinkCaptureBlocks(fx, a), relinkCaptureBlocks(fx, b)
	require.Equal(t, old[:3], chain[:3])
	base, fork, end := fx.genesis.NumberU64(), a[2].NumberU64(), a[5].NumberU64()
	fx.seedCaptureStage(t, dirs, a)
	stage := fx.captureStageRunner(t, dirs, a[0], fork, nil)
	run := func(tip *types.Block, sink *accountObserver, unwind bool) { t.Helper(); stage(tip, sink, unwind, end) }
	open := func(run func(kv.RwDB)) {
		t.Helper()
		db, err := vbkarchive.Open(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		run(db)
	}
	check := func(db kv.RwDB, checkpoint, pending uint64) {
		t.Helper()
		status, err := vbkarchive.InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Equal(t, checkpoint, status.Checkpoint)
		require.Equal(t, pending, status.Pending)
		require.Nil(t, status.SavedNextHash)
	}
	open(func(db kv.RwDB) {
		session, err := newCaptureSession(ctx, db, captureClient(t, old[:2]))
		require.NoError(t, err)
		defer session.Close()
		run(fx.genesis, session.observer, false)
		last, err := session.Advance(ctx, 6)
		require.NoError(t, err)
		require.Equal(t, base+2, last)
		check(db, last, 4)
		require.NoError(t, session.Close())
	})
	client := captureClient(t, chain)
	var lost *accountCapture
	open(func(db kv.RwDB) {
		check(db, base+2, 4)
		session, err := newCaptureSession(ctx, db, client)
		require.NoError(t, err)
		defer session.Close()
		run(a[5], session.observer, true)
		run(a[2], nil, false)
		withCaptureStageDB(t, dirs, func(db kv.TemporalRwDB) { fx.installCaptureBlocks(t, db, b[3:]) })
		// Simulate loss of one callback before durable admission. Keep its
		// account proof only in the in-process RPC fixture.
		sink := *session.observer
		sink.receive = func(c *accountCapture, err error) {
			if err == nil && c.hash == b[4].Hash() {
				lost = c
				return
			}
			session.observer.receive(c, err)
		}
		run(b[2], &sink, false)
		require.NotNil(t, lost)
		last, err := session.Advance(ctx, 6)
		require.ErrorIs(t, err, vbkarchive.ErrCaptureGap)
		require.Equal(t, base+4, last)
		require.NoError(t, session.Close())
		check(db, last, 3)
	})
	run(b[5], nil, false)
	source := &stageGapRPC{captureChain: chain, proof: lost.proof}
	server := rpc.NewServer(1, false, false, false, logger, 0)
	defer server.Stop()
	require.NoError(t, server.RegisterName("eth", source))
	require.NoError(t, server.RegisterName("debug", source))
	repair := rpc.DialInProc(server, logger)
	defer repair.Close()
	open(func(db kv.RwDB) {
		check(db, base+4, 3)
		// A missing finalized tip must wait for a finalized successor.
		last, err := vbkarchive.CatchUp(ctx, db, captureClient(t, chain[:5]), 1)
		require.ErrorIs(t, err, vbkarchive.ErrCaptureGap)
		require.Equal(t, base+4, last)
		check(db, last, 3)
		last, err = vbkarchive.CatchUp(ctx, db, repair, 1)
		require.NoError(t, err)
		require.Equal(t, base+5, last)
		check(db, last, 2)
	})
	open(func(db kv.RwDB) {
		check(db, base+5, 2)
		last, err := vbkarchive.CatchUp(ctx, db, repair, 6)
		require.NoError(t, err)
		require.Equal(t, end, last)
		check(db, last, 0)
	})
	require.Equal(t, int32(1), source.proofs.Load())
	require.Equal(t, int32(1), source.pages.Load())
	checkCaptureReorgProofs(t, path, client, old, chain)
}

type stageGapRPC struct {
	captureChain
	proof         *accounts.AccProofResult
	proofs, pages atomic.Int32
}

func (s *stageGapRPC) GetProof(address common.Address, keys []common.Hash, tag string) (*accounts.AccProofResult, error) {
	s.proofs.Add(1)
	if address != vbkarchive.CaptureTarget() || len(keys) != 0 || tag != hexutil.EncodeUint64(uint64(s.captureChain[4].Number)) {
		return nil, errors.New("unexpected proof request")
	}
	return s.proof, nil
}

func (s *stageGapRPC) StorageRangeAt(block common.Hash, index int, address common.Address, cursor common.Hash, limit int) (any, error) {
	s.pages.Add(1)
	if block != s.captureChain[5].Hash || index != 0 || address != vbkarchive.CaptureTarget() || cursor != (common.Hash{}) || limit != 1024 {
		return nil, errors.New("unexpected inventory request")
	}
	// Block five on the replacement branch stores 13 in slot zero.
	return map[string]any{"storage": map[common.Hash]any{crypto.Keccak256Hash(make([]byte, 32)): map[string]common.Hash{"key": {}, "value": common.Hash(uint256.NewInt(13).Bytes32())}}}, nil
}

func (fx *resumeBALFixture) seedCaptureStage(t *testing.T, dirs datadir.Dirs, initial []*types.Block) {
	t.Helper()
	ctx := t.Context()
	base := fx.genesis.NumberU64()
	withCaptureStageDB(t, dirs, func(db kv.TemporalRwDB) {
		fx.seedAt(t, db, fromBlockStart, base)
		// Sparse fixture: map the seeded commitment at transaction 1 to the
		// deployment parent. Keep the genesis sentinel for reverse index lookup.
		require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
			require.NoError(t, tx.Put(kv.MaxTxNum, dbutils.EncodeBlockNumber(0), dbutils.EncodeBlockNumber(0)))
			require.NoError(t, rawdbv3.TxNums.Append(tx, base, 1))
			return stages.SaveStageProgress(tx, stages.Execution, base)
		}))
		fx.installCaptureBlocks(t, db, append([]*types.Block{fx.genesis}, initial...))
	})
}

func (fx *resumeBALFixture) captureStageRunner(t *testing.T, dirs datadir.Dirs, first *types.Block, fork uint64, slot *CaptureSlot) func(*types.Block, *accountObserver, bool, uint64) {
	t.Helper()
	ctx, logger := t.Context(), log.New()
	base := fx.genesis.NumberU64()
	// Reopen the execution DB before every operation. Check the committed
	// position and trie before replay can replace the state.
	return func(tip *types.Block, sink *accountObserver, unwind bool, end uint64) {
		t.Helper()
		withCaptureStageDB(t, dirs, func(db kv.TemporalRwDB) {
			tx, err := db.BeginTemporalRw(ctx)
			require.NoError(t, err)
			defer tx.Rollback()
			doms, err := execctx.NewSharedDomains(ctx, tx, logger)
			require.NoError(t, err)
			defer doms.Close()
			doms.SetInMemHistoryReads(false)
			cfg := fx.executionConfig(t, db, dirs, first).WithCapture(slot)
			cfg.blockReader = freezeblocks.NewBlockReader(db.(freezeblocks.HasBlockFiles).DebugBlockFiles())
			cfg.readAheader = exec.NewBlockReadAheader()
			cfg.syncCfg.AlwaysGenerateChangesets = true
			cfg.capture = sink
			sync := captureStageSync(t, cfg, logger)
			s, err := sync.StageState(stages.Execution, tx, false, false)
			require.NoError(t, err)
			require.Equal(t, tip.NumberU64(), s.BlockNumber)
			pos, height, err := doms.SeekCommitment(ctx, tx)
			require.NoError(t, err)
			require.Equal(t, s.BlockNumber, height)
			require.Equal(t, 1+5*(height-base), pos)
			root, err := doms.GetCommitmentContext().Trie().RootHash()
			require.NoError(t, err)
			require.Equal(t, tip.Root(), common.BytesToHash(root))
			if sink == nil && slot == nil {
				return
			}
			if unwind {
				require.NoError(t, sync.UnwindTo(fork, ForkChoice, tx))
				require.NoError(t, sync.RunUnwind(doms, tx))
				require.NoError(t, rawdb.TruncateCanonicalChain(tx, fork+1))
				require.NoError(t, rawdbv3.TxNums.Truncate(tx, fork+1))
			} else {
				require.NoError(t, SpawnExecuteBlocksStage(s, sync, doms, tx, 0, ctx, cfg, logger))
				require.Equal(t, end, s.BlockNumber)
			}
			require.False(t, sync.HasUnwindPoint())
			require.NoError(t, doms.Commit(ctx, tx))
		})
	}
}
