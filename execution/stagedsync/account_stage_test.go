package stagedsync

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/kv/temporal"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/blocksnapshots"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/state"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain/networkname"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/node/ethconfig"
)

// Use a persistent test directory so no transaction, snapshot reader or
// commitment cache survives from one stage invocation to the next.
func withCaptureStageDB(t *testing.T, dirs datadir.Dirs, run func(kv.TemporalRwDB)) {
	t.Helper()
	logger := log.New()

	cfg := ethconfig.Defaults.Snapshot
	cfg.ChainName = networkname.Test
	snaps := blocksnapshots.NewRoSnapshots(cfg, dirs.Snap, logger)
	defer snaps.Close()
	require.NoError(t, snaps.OpenFolder())
	agg := state.NewTest(dirs).StepSize(8).MustOpen(t.Context())

	raw := mdbx.New(dbcfg.ChainDB, logger).Path(dirs.Chaindata).MustOpen()
	db, err := temporal.New(raw, agg, snaps)
	if err != nil {
		raw.Close()
		agg.Close()
	}
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.OpenStateSnapshots(t.Context()))
	run(db)
}

func captureStageSync(t *testing.T, cfg ExecuteBlockCfg, logger log.Logger) *Sync {
	t.Helper()
	// Senders is ahead of Execution and participates in the bad-block unwind.
	pipeline := []*Stage{
		{ID: stages.Senders, Unwind: func(u *UnwindState, _ *StageState, _ *execctx.SharedDomains, rw kv.TemporalRwTx, _ log.Logger) error {
			return UnwindSendersStage(u, rw, SendersCfg{blockReader: cfg.blockReader})
		}},
		{ID: stages.Execution, Unwind: func(u *UnwindState, s *StageState, sd *execctx.SharedDomains, rw kv.TemporalRwTx, l log.Logger) error {
			return UnwindExecutionStage(u, s, sd, rw, t.Context(), cfg, l)
		}},
	}
	sync := New(cfg.syncCfg, pipeline, UnwindOrder{stages.Execution, stages.Senders}, nil, logger, stages.ModeApplyingBlocks)
	require.NoError(t, sync.SetCurrentStage(stages.Execution))
	return sync
}

// The search backs off from block 6 to 5, above persisted Execution at 3.
// Only Senders should move. The caller must roll back the rejected batch.
func checkCaptureUnwind(t *testing.T, sync *Sync, doms *execctx.SharedDomains, tx kv.TemporalRwTx, bad *types.Block) {
	t.Helper()
	end := bad.NumberU64()
	require.Equal(t, end-1, sync.UnwindPoint())
	reason := sync.UnwindReason()
	require.True(t, reason.IsBadBlock())
	require.Nil(t, reason.ErrOperational)
	require.NotNil(t, reason.Block)
	require.Equal(t, bad.Hash(), *reason.Block)
	more, unwindErr := sync.Run(doms, tx, false, false)
	require.False(t, more)
	require.ErrorIs(t, unwindErr, rules.ErrInvalidBlock)
	var rejected *RejectedBlockError
	require.ErrorAs(t, unwindErr, &rejected)
	require.ErrorIs(t, rejected, ErrInvalidStateRootHash)
	require.Equal(t, end, rejected.Number)
	require.Equal(t, bad.Hash(), rejected.Hash)
	require.False(t, sync.HasUnwindPoint())
	require.NotNil(t, sync.PrevUnwindPoint())
	require.Equal(t, end-1, *sync.PrevUnwindPoint())
	senders, err := stages.GetStageProgress(tx, stages.Senders)
	require.NoError(t, err)
	require.Equal(t, end-1, senders)
}

func TestCaptureStageRestart(t *testing.T) {
	for _, variant := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(variant.name, func(t *testing.T) {
			setAheadFlags(t, false)
			t.Cleanup(statecfg.SetCommitmentV3(variant.v3))
			dbg.BatchCommitments = false
			// The initial cycle defers the two-block limit until the first
			// eight-task step ends at block 3 (transaction number 7).
			const stop, end = 3, 6
			fx, blocks := captureLimitBlocks(t, end)
			dirs := datadir.New(t.TempDir())
			good := blocks[end-1]
			header := good.Header()
			header.Root[0] ^= 1
			bad := good.WithSeal(header)
			withCaptureStageDB(t, dirs, func(db kv.TemporalRwDB) {
				fx.seed(t, db, fromBlockStart)
				require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
					for i, b := range append([]*types.Block{fx.genesis}, blocks...) {
						n := uint64(i)
						require.NoError(t, rawdb.WriteBlock(tx, b))
						require.NoError(t, rawdb.WriteCanonicalHash(tx, b.Hash(), n))
						if n != 0 {
							require.NoError(t, rawdbv3.TxNums.Append(tx, n, 2*n+1))
						}
					}
					// Both terminal headers refer to the same empty body.
					body, err := rawdb.ReadBodyForStorageByKey(tx, dbutils.BlockBodyKey(end, good.Hash()))
					require.NoError(t, err)
					require.NotNil(t, body)
					require.NoError(t, rawdb.WriteHeader(tx, bad.Header()))
					require.NoError(t, rawdb.WriteBodyForStorage(tx, bad.Hash(), end, body))
					require.NoError(t, rawdb.WriteCanonicalHash(tx, bad.Hash(), end))
					return stages.SaveStageProgress(tx, stages.Senders, end)
				}))
			})
			for _, cycle := range []struct {
				name           string
				before, after  uint64
				reject, steady bool
			}{
				{"stop", 0, stop, false, false},
				{"reject", stop, stop, true, false},
				{"unwind", stop, stop, true, true},
				{"retry", stop, end, false, true},
				{"caught up", end, end, false, false},
			} {
				t.Log(cycle.name)
				withCaptureStageDB(t, dirs, func(db kv.TemporalRwDB) {
					ctx := t.Context()
					logger := log.New()

					if cycle.before == stop && !cycle.reject {
						require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return rawdb.WriteCanonicalHash(tx, good.Hash(), end) }))
					}
					cfg := fx.executionConfig(t, db, dirs, blocks[0])
					cfg.blockReader = freezeblocks.NewBlockReader(db.(freezeblocks.HasBlockFiles).DebugBlockFiles())
					cfg.readAheader = exec.NewBlockReadAheader()
					if cycle.before == 0 {
						cfg.syncCfg.LoopBlockLimit = 2
					}
					target := params.BeaconRootsAddress.Value()
					var got []*accountCapture
					cfg.capture = &accountObserver{address: target, receive: func(c *accountCapture, err error) {
						require.NoError(t, err)
						got = append(got, c)
					}}
					tx, err := db.BeginTemporalRw(ctx)
					require.NoError(t, err)
					defer tx.Rollback()
					doms, err := execctx.NewSharedDomains(ctx, tx, logger)
					require.NoError(t, err)
					defer doms.Close()
					doms.SetInMemHistoryReads(false)
					sync := captureStageSync(t, cfg, logger)
					s, err := sync.StageState(stages.Execution, tx, !cycle.steady, false)
					require.NoError(t, err)
					require.Equal(t, cycle.before, s.BlockNumber)
					senders, err := stages.GetStageProgress(tx, stages.Senders)
					require.NoError(t, err)
					require.Equal(t, uint64(end), senders)
					key := dbutils.GenerateStoragePlainKey(target, common.Hash{})
					value, _, err := tx.GetLatest(kv.StorageDomain, key, kv.GetLatestOptions{})
					require.NoError(t, err)
					if cycle.before == 0 {
						require.Empty(t, value)
					} else {
						require.Equal(t, uint256.NewInt(cycle.before).Bytes(), value)
					}
					check, err := execctx.NewSharedDomains(ctx, tx, logger)
					require.NoError(t, err)
					lastTx, lastBlock, err := check.SeekCommitment(ctx, tx)
					check.Close()
					require.NoError(t, err)
					require.Equal(t, cycle.before, lastBlock)
					require.Equal(t, 2*cycle.before+1, lastTx)
					err = SpawnExecuteBlocksStage(s, sync, doms, tx, 0, ctx, cfg, logger)
					require.Equal(t, cycle.steady && cycle.reject, sync.HasUnwindPoint())
					switch {
					case cycle.steady && cycle.reject:
						require.NoError(t, err)
						checkCaptureUnwind(t, sync, doms, tx, bad)
					case cycle.reject:
						var rejected *RejectedBlockError
						require.ErrorAs(t, err, &rejected)
						require.ErrorIs(t, rejected, ErrWrongTrieRoot)
						require.Equal(t, uint64(end), rejected.Number)
						require.Equal(t, bad.Hash(), rejected.Hash)
					case cycle.after < end:
						var exhausted *ErrLoopExhausted
						require.True(t, IsOnlyLoopExhausted(err))
						require.ErrorAs(t, err, &exhausted)
						require.Equal(t, cycle.before+1, exhausted.From)
						require.Equal(t, cycle.after, exhausted.To)
					default:
						require.NoError(t, err)
					}
					progress, err := stages.GetStageProgress(tx, stages.Execution)
					require.NoError(t, err)
					require.Equal(t, cycle.after, progress)
					require.Equal(t, progress, s.BlockNumber)
					require.Len(t, got, int(cycle.after-cycle.before))
					for i, c := range got {
						n := cycle.before + uint64(i) + 1
						b := blocks[n-1]
						require.Equal(t, n, c.number)
						require.Equal(t, b.ParentHash(), c.parent)
						require.Equal(t, b.Hash(), c.hash)
						require.Equal(t, b.Root(), c.root)
						require.Equal(t, target, c.proof.Address)
						require.NoError(t, trie.VerifyAccountProof(b.Root(), c.proof))
						require.Len(t, c.words, 1)
						require.Equal(t, common.Hash(uint256.NewInt(n).Bytes32()), c.words[crypto.Keccak256Hash(make([]byte, 32))])
					}
					if !cycle.reject {
						require.NoError(t, doms.Commit(ctx, tx))
					}
				})
			}
		})
	}
}
