package stagedsync

import (
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/snapshotsync/freezeblocks"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
)

func TestCaptureCommittedReorg(t *testing.T) {
	for _, variant := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(variant.name, func(t *testing.T) {
			setAheadFlags(t, false)
			t.Cleanup(statecfg.SetCommitmentV3(variant.v3))
			dbg.BatchCommitments = false
			testCaptureCommittedReorg(t)
		})
	}
}

func testCaptureCommittedReorg(t *testing.T) {
	const fork, end = 3, 6
	ctx := t.Context()
	logger := log.New()
	dirs := datadir.New(t.TempDir())
	observer := common.HexToAddress("0x0000000000000000000000000000000000000b22")
	fx, original, replacement := captureReorgBranches(t, observer)
	// Genesis takes two tasks. Each later block has three transactions
	// plus its start and end tasks on either branch.
	lastTx := func(n uint64) uint64 { return 1 + 5*n }
	withCaptureStageDB(t, dirs, func(db kv.TemporalRwDB) {
		fx.seed(t, db, fromBlockStart)
		fx.installCaptureBlocks(t, db, append([]*types.Block{fx.genesis}, original...))
	})
	// Each call opens a fresh DB and checks the previous commit before
	// the next operation can overwrite any state.
	run := func(tip *types.Block, word uint64, apply []*types.Block, rewind bool) {
		t.Helper()
		withCaptureStageDB(t, dirs, func(db kv.TemporalRwDB) {
			tx, err := db.BeginTemporalRw(ctx)
			require.NoError(t, err)
			defer tx.Rollback()
			doms, err := execctx.NewSharedDomains(ctx, tx, logger)
			require.NoError(t, err)
			defer doms.Close()
			doms.SetInMemHistoryReads(false)
			cfg := fx.executionConfig(t, db, dirs, original[0])
			cfg.blockReader = freezeblocks.NewBlockReader(db.(freezeblocks.HasBlockFiles).DebugBlockFiles())
			cfg.readAheader = exec.NewBlockReadAheader()
			cfg.syncCfg.AlwaysGenerateChangesets = true
			var got []*accountCapture
			cfg.capture = &accountObserver{address: observer, receive: func(c *accountCapture, err error) {
				require.NoError(t, err)
				got = append(got, c)
			}}
			sync := captureStageSync(t, cfg, logger)
			s, err := sync.StageState(stages.Execution, tx, false, false)
			require.NoError(t, err)
			n := tip.NumberU64()
			require.Equal(t, n, s.BlockNumber)
			// After the unwind, old bodies remain available by hash. No old
			// canonical suffix or transaction index should survive the commit.
			indexed := uint64(end)
			if n == fork && len(apply) == 0 {
				indexed = fork
				for h := uint64(fork + 1); h <= end; h++ {
					old, err := rawdb.ReadCanonicalHash(tx, h)
					require.NoError(t, err)
					require.Zero(t, old)
				}
			}
			senders, err := stages.GetStageProgress(tx, stages.Senders)
			require.NoError(t, err)
			require.Equal(t, indexed, senders)
			last, txNum, err := rawdbv3.TxNums.Last(tx)
			require.NoError(t, err)
			require.Equal(t, indexed, last)
			require.Equal(t, lastTx(indexed), txNum)
			hash, err := rawdb.ReadCanonicalHash(tx, n)
			require.NoError(t, err)
			require.Equal(t, tip.Hash(), hash)
			pos, height, err := doms.SeekCommitment(ctx, tx)
			require.NoError(t, err)
			require.Equal(t, n, height)
			require.Equal(t, lastTx(n), pos)
			root, err := doms.GetCommitmentContext().Trie().RootHash()
			require.NoError(t, err)
			require.Equal(t, tip.Root(), common.BytesToHash(root))
			value, _, err := tx.GetLatest(kv.StorageDomain, dbutils.GenerateStoragePlainKey(observer, common.Hash{}), kv.GetLatestOptions{})
			require.NoError(t, err)
			if n == 0 {
				require.Empty(t, value)
			} else {
				require.Equal(t, uint256.NewInt(word).Bytes(), value)
			}
			switch {
			case rewind:
				require.NoError(t, sync.UnwindTo(fork, ForkChoice, tx))
				require.True(t, sync.HasUnwindPoint())
				require.Equal(t, uint64(fork), sync.UnwindPoint())
				require.NoError(t, sync.RunUnwind(doms, tx))
				require.False(t, sync.HasUnwindPoint())
				require.Empty(t, got)
				require.NoError(t, rawdb.TruncateCanonicalChain(tx, fork+1))
				require.NoError(t, rawdbv3.TxNums.Truncate(tx, fork+1))
			case len(apply) > 0:
				require.NoError(t, SpawnExecuteBlocksStage(s, sync, doms, tx, 0, ctx, cfg, logger))
				require.False(t, sync.HasUnwindPoint())
				require.Equal(t, uint64(end), s.BlockNumber)
				require.Len(t, got, len(apply))
				for i, b := range apply {
					c := got[i]
					require.Equal(t, b.NumberU64(), c.number)
					require.Equal(t, b.Hash(), c.hash)
					require.Equal(t, b.ParentHash(), c.parent)
					require.Equal(t, b.Root(), c.root)
					require.Equal(t, observer, c.proof.Address)
					require.NoError(t, trie.VerifyAccountProof(b.Root(), c.proof))
					require.Len(t, c.words, 1)
					expected := 7 + b.NumberU64()
					if n == fork {
						expected++
					}
					require.Equal(t, common.Hash(uint256.NewInt(expected).Bytes32()), c.words[crypto.Keccak256Hash(make([]byte, 32))])
				}
			default:
				return
			}
			require.NoError(t, doms.Commit(ctx, tx))
		})
	}
	run(fx.genesis, 0, original, false)
	run(original[end-1], 13, nil, true)
	run(original[fork-1], 10, nil, false)
	withCaptureStageDB(t, dirs, func(db kv.TemporalRwDB) { fx.installCaptureBlocks(t, db, replacement[fork:]) })
	run(original[fork-1], 10, replacement[fork:], false)
	run(replacement[end-1], 14, nil, false)
}

func captureReorgBranches(t *testing.T, observer common.Address) (*resumeBALFixture, []*types.Block, []*types.Block) {
	t.Helper()
	return captureBranchesTo(t, observer, 6)
}

func captureBranchesTo(t *testing.T, observer common.Address, end int) (*resumeBALFixture, []*types.Block, []*types.Block) {
	t.Helper()
	const fork = 3
	target := common.HexToAddress("0x0000000000000000000000000000000000000a11")
	fx := newResumeBALFixtureAt(t, observer)
	batches := make([]types.Transactions, end)
	for i := range batches {
		batches[i] = fx.resumeTransactions(t, observer, target, uint64(3*i))
	}
	original := fx.assembleResumeChain(t, fx.block.Coinbase(), batches...)
	// Replace block 4's one-unit transfer with a two-unit transfer.
	// The same calls in blocks 5 and 6 now observe a different balance.
	transfer := &types.LegacyTx{CommonTx: types.CommonTx{Nonce: 3*fork + 1, To: &target, Value: *uint256.NewInt(2), GasLimit: 21000}, GasPrice: *uint256.NewInt(1_000_000_000)}
	signed, err := types.SignTx(transfer, *types.LatestSignerForChainID(fx.config.ChainID), senderIsCoinbaseKey.key)
	require.NoError(t, err)
	batches[fork] = slices.Clone(batches[fork])
	batches[fork][1] = signed
	replacement := fx.assembleResumeChain(t, fx.block.Coinbase(), batches...)
	require.Equal(t, original[fork-1].Hash(), replacement[fork-1].Hash())
	for i := fork; i < end; i++ {
		require.NotEqual(t, original[i].Root(), replacement[i].Root())
		require.NotEqual(t, original[i].Hash(), replacement[i].Hash())
	}
	return fx, original, replacement
}

func (fx *resumeBALFixture) installCaptureBlocks(t *testing.T, db kv.TemporalRwDB, blocks []*types.Block) {
	t.Helper()
	require.NoError(t, db.Update(t.Context(), func(tx kv.RwTx) error {
		for _, b := range blocks {
			n := b.NumberU64()
			require.NoError(t, rawdb.WriteBlock(tx, b))
			require.NoError(t, rawdb.WriteCanonicalHash(tx, b.Hash(), n))
			if n == fx.genesis.NumberU64() {
				continue
			}
			require.NoError(t, rawdb.WriteSenders(tx, b.Hash(), n, fx.senders))
			bal, err := b.BlockAccessListSidecar().Bytes()
			require.NoError(t, err)
			require.NoError(t, rawdb.WriteBlockAccessListBytes(tx, b.Hash(), n, bal))
			require.NoError(t, rawdbv3.TxNums.Append(tx, n, 1+5*(n-fx.genesis.NumberU64())))
		}
		return stages.SaveStageProgress(tx, stages.Senders, blocks[len(blocks)-1].NumberU64())
	}))
}
