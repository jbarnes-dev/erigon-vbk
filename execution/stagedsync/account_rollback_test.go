package stagedsync

import (
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/internal/vbkarchive"
)

func TestCaptureCallerRollback(t *testing.T) {
	for _, tc := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(tc.name, func(t *testing.T) {
			setAheadFlags(t, true)
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			testCaptureCallerRollback(t)
		})
	}
}

func testCaptureCallerRollback(t *testing.T) {
	ctx := t.Context()
	const height = 18272987
	target := common.HexToAddress("0x71518580f36FeCEFfE0721F06bA4703218cD7F63")
	fx := newResumeBALFixtureAt(t, target)
	// Replace the middle transfer so the final call stores 9 instead of 8.
	txs := slices.Clone(fx.block.Transactions())
	signer := types.LatestSignerForChainID(fx.config.ChainID)
	transfer := &types.LegacyTx{
		CommonTx: types.CommonTx{Nonce: 1, To: txs[1].GetTo(), Value: *uint256.NewInt(2), GasLimit: 21_000},
		GasPrice: *uint256.NewInt(1_000_000_000),
	}
	tx, err := types.SignTx(transfer, *signer, senderIsCoinbaseKey.key)
	require.NoError(t, err)
	txs[1] = tx
	replacement := fx.assembleBlock(t, txs, fx.block.Coinbase())
	// Execute both siblings at the archive's first height over the tiny seeded state.
	parent := fx.genesis.Header()
	parent.Number.SetUint64(height - 1)
	fx.genesis = fx.genesis.WithSeal(parent)
	sibling := func(b *types.Block) *types.Block {
		h := b.Header()
		h.Number.SetUint64(height)
		h.ParentHash = fx.genesis.Hash()
		return b.WithSeal(h)
	}
	a, b := sibling(fx.block), sibling(replacement)
	require.NotEqual(t, a.Hash(), b.Hash())
	require.NotEqual(t, a.Root(), b.Root())
	anchor := func(block *types.Block) vbkarchive.Header {
		return vbkarchive.Header{Number: hexutil.Uint64(block.NumberU64()), Hash: block.Hash(), ParentHash: block.ParentHash(), StateRoot: block.Root()}
	}
	canonical := anchor(b)
	client := captureClient(t, []vbkarchive.Header{canonical})
	db := newResumeTestDB(t)
	fx.seed(t, db, fromBlockStart)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		return stages.SaveStageProgress(tx, stages.Execution, height-1)
	}))
	dirs := datadir.New(t.TempDir())
	key := dbutils.GenerateStoragePlainKey(target, common.Hash{})
	check := func(tx kv.TemporalTx, want []byte, hash common.Hash) {
		t.Helper()
		value, _, err := tx.GetLatest(kv.StorageDomain, key, kv.GetLatestOptions{})
		require.NoError(t, err)
		require.Equal(t, want, value)
		got, err := rawdb.ReadCanonicalHash(tx, height)
		require.NoError(t, err)
		require.Equal(t, hash, got)
		progress, err := stages.GetStageProgress(tx, stages.Execution)
		require.NoError(t, err)
		if hash == (common.Hash{}) {
			require.Equal(t, uint64(height-1), progress)
		} else {
			require.Equal(t, uint64(height), progress)
		}
	}
	persisted := func(want []byte, hash common.Hash) {
		t.Helper()
		ro, err := db.BeginTemporalRo(ctx)
		require.NoError(t, err)
		defer ro.Rollback()
		check(ro, want, hash)
	}
	apply := func(archive kv.RwDB, block *types.Block, want byte, commit bool) {
		t.Helper()
		cfg := fx.executionConfig(t, db, dirs, block)
		rw, err := db.BeginTemporalRw(ctx)
		require.NoError(t, err)
		defer rw.Rollback()
		logger := log.New()
		domains, err := execctx.NewSharedDomains(ctx, rw, logger, execctx.WithParaTrieDB(db))
		require.NoError(t, err)
		defer domains.Close()
		domains.SetTxNum(resumeBALBlockStartTxNum)
		writer := newCaptureWriter(ctx, archive)
		cfg.capture = &accountObserver{address: target, ready: writer.ready, receive: writer.receive}
		rng := execRange{blockNum: height, initialTxNum: resumeBALGenesisTxNum, inputTxNum: resumeBALBlockStartTxNum, maxBlockNum: height}
		src := &singleBlockSource{block: block, num: height, parent: fx.genesis.Header(), bal: block.BlockAccessList()}
		out, execErr := ExecV3(ctx, cfg, domains, rw, stages.ModeApplyingBlocks, true, "rollback", rng, src, logger)
		closeErr := writer.Close()
		require.NoError(t, execErr)
		require.Nil(t, out.verdict)
		require.Nil(t, out.exhausted)
		require.NoError(t, closeErr)
		require.Equal(t, uint64(height), out.lastCommittedBlockNum)
		require.NoError(t, domains.Flush(ctx, out.applyTx))
		// The caller stages canonicality and progress in the same transaction.
		require.NoError(t, rawdb.WriteCanonicalHash(out.applyTx, block.Hash(), height))
		require.NoError(t, stages.SaveStageProgress(out.applyTx, stages.Execution, height))
		check(out.applyTx, []byte{want}, block.Hash())
		if commit {
			require.NoError(t, out.applyTx.Commit())
		} else {
			out.applyTx.Rollback()
		}
	}
	path := t.TempDir()
	persisted(nil, common.Hash{})
	func() {
		archive, err := vbkarchive.Open(ctx, path)
		require.NoError(t, err)
		defer archive.Close()
		apply(archive, a, 8, false)
	}()
	persisted(nil, common.Hash{})
	archive, err := vbkarchive.Open(ctx, path)
	require.NoError(t, err)
	defer archive.Close()
	// Health requires an existing checkpoint. Inspect the durable candidates
	// directly until the first publication.
	pending := func(blocks ...*types.Block) {
		t.Helper()
		require.NoError(t, archive.View(ctx, func(tx kv.Tx) error {
			count, err := tx.Count("Pending")
			require.NoError(t, err)
			require.Equal(t, uint64(len(blocks)), count)
			for _, block := range blocks {
				hash := block.Hash()
				found, err := tx.Has("Pending", append(dbutils.EncodeBlockNumber(height), hash[:]...))
				require.NoError(t, err)
				require.True(t, found)
			}
			return nil
		}))
	}
	pending(a)
	last, err := vbkarchive.Advance(ctx, archive, client, 1)
	require.ErrorIs(t, err, vbkarchive.ErrCaptureGap)
	require.Zero(t, last)
	pending(a)
	apply(archive, b, 9, true)
	persisted([]byte{9}, b.Hash())
	pending(a, b)
	for _, h := range []vbkarchive.Header{anchor(a), canonical} {
		p, err := vbkarchive.Lookup(ctx, archive, target, h, nil)
		require.NoError(t, err)
		require.Nil(t, p)
	}
	for range 2 {
		last, err = vbkarchive.Advance(ctx, archive, client, 1)
		require.NoError(t, err)
		require.Equal(t, uint64(height), last)
	}
	status, err := vbkarchive.Health(ctx, archive, client, 0)
	require.NoError(t, err)
	require.Zero(t, status.Pending)
	require.Equal(t, uint64(height), status.Checkpoint)
	p, err := vbkarchive.Lookup(ctx, archive, target, canonical, []common.Hash{{}})
	require.NoError(t, err)
	require.NotNil(t, p)
	require.Equal(t, target, p.Address)
	require.NoError(t, trie.VerifyAccountProof(b.Root(), p))
	require.Len(t, p.StorageProof, 1)
	require.Equal(t, (common.Hash{}).Hex(), p.StorageProof[0].Key)
	require.NoError(t, trie.VerifyStorageProof(p.StorageHash, p.StorageProof[0]))
	require.Equal(t, uint256.NewInt(9), (*uint256.Int)(p.StorageProof[0].Value))
	p, err = vbkarchive.Lookup(ctx, archive, target, anchor(a), nil)
	require.ErrorContains(t, err, "archived header conflict")
	require.Nil(t, p)
}
