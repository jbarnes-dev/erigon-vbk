package stagedsync

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc"
)

func TestCaptureReorgFinality(t *testing.T) {
	for _, variant := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(variant.name, func(t *testing.T) {
			setAheadFlags(t, false)
			t.Cleanup(statecfg.SetCommitmentV3(variant.v3))
			dbg.BatchCommitments = false
			testCaptureReorgFinality(t)
		})
	}
}

func testCaptureReorgFinality(t *testing.T) {
	ctx := t.Context()
	const launch = 18272987
	target := common.HexToAddress("0x71518580f36FeCEFfE0721F06bA4703218cD7F63")
	fx, a, b := captureReorgBranches(t, target)
	execute := func(blocks []*types.Block) ([]vbkarchive.Header, []*accountCapture) {
		t.Helper()
		headers := relinkCaptureBlocks(fx, blocks)
		var got []*accountCapture
		sink := &accountObserver{address: target, receive: func(c *accountCapture, err error) {
			require.NoError(t, err)
			got = append(got, c)
		}}
		verdict, err := fx.execBlocks(t, blocks, fromBlockStart, stages.ModeApplyingBlocks, sink)
		require.NoError(t, err)
		require.Nil(t, verdict)
		require.Len(t, got, len(blocks))
		for i, c := range got {
			require.Equal(t, headers[i].Hash, c.hash)
			require.Equal(t, headers[i].StateRoot, c.root)
		}
		return headers, got
	}
	old, losing := execute(a)
	chain, winning := execute(b)
	require.Equal(t, old[:3], chain[:3])
	client := captureClient(t, chain)
	path := t.TempDir()
	open := func(run func(kv.RwDB)) {
		t.Helper()
		db, err := vbkarchive.Open(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		run(db)
	}
	enqueue := func(db kv.RwDB, records ...*accountCapture) {
		t.Helper()
		writer := newCaptureWriter(ctx, db)
		for _, c := range records {
			writer.receive(c, nil)
		}
		require.NoError(t, writer.Close())
	}
	pending := func(db kv.RoDB, headers ...vbkarchive.Header) {
		t.Helper()
		require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
			count, err := tx.Count("Pending")
			require.NoError(t, err)
			require.Equal(t, uint64(len(headers)), count)
			for _, h := range headers {
				ok, err := tx.Has("Pending", append(dbutils.EncodeBlockNumber(uint64(h.Number)), h.Hash[:]...))
				require.NoError(t, err)
				require.True(t, ok)
			}
			return nil
		}))
	}
	open(func(db kv.RwDB) {
		enqueue(db, losing...)
		// Replacement block 5 is absent. Its displaced sibling must not fill the gap.
		enqueue(db, winning[5], winning[3])
		last, err := vbkarchive.Advance(ctx, db, client, 3)
		require.NoError(t, err)
		require.Equal(t, uint64(launch+2), last)
		pending(db, old[3], old[4], old[5], chain[3], chain[5])
	})
	open(func(db kv.RwDB) {
		last, err := vbkarchive.Advance(ctx, db, client, 3)
		require.ErrorIs(t, err, vbkarchive.ErrCaptureGap)
		require.Equal(t, uint64(launch+3), last)
		pending(db, old[4], old[5], chain[5])
		for _, h := range []vbkarchive.Header{old[4], old[5], chain[4], chain[5]} {
			p, err := vbkarchive.Lookup(ctx, db, target, h, nil)
			require.NoError(t, err)
			require.Nil(t, p)
		}
	})
	open(func(db kv.RwDB) {
		_, err := vbkarchive.Health(ctx, db, client, 2)
		require.ErrorIs(t, err, vbkarchive.ErrCaptureGap)
		enqueue(db, winning[4])
		last, err := vbkarchive.Advance(ctx, db, client, 1)
		require.NoError(t, err)
		require.Equal(t, uint64(launch+4), last)
		pending(db, old[5], chain[5])
	})
	open(func(db kv.RwDB) {
		for range 2 {
			last, err := vbkarchive.Advance(ctx, db, client, 1)
			require.NoError(t, err)
			require.Equal(t, uint64(launch+5), last)
		}
		pending(db)
	})
	checkCaptureReorgProofs(t, path, client, old, chain)
}

func checkCaptureReorgProofs(t *testing.T, path string, client *rpc.Client, old, chain []vbkarchive.Header) {
	t.Helper()
	ctx := t.Context()
	target := vbkarchive.CaptureTarget()
	db, err := vbkarchive.OpenReadOnly(ctx, path)
	require.NoError(t, err)
	defer db.Close()
	status, err := vbkarchive.Health(ctx, db, client, 0)
	require.NoError(t, err)
	require.Equal(t, uint64(chain[len(chain)-1].Number), status.Checkpoint)
	require.Zero(t, status.Pending)
	for i, h := range chain {
		p, err := vbkarchive.Lookup(ctx, db, target, h, []common.Hash{{}})
		require.NoError(t, err)
		require.NotNil(t, p)
		require.NoError(t, trie.VerifyAccountProof(h.StateRoot, p))
		require.Len(t, p.StorageProof, 1)
		require.NoError(t, trie.VerifyStorageProof(p.StorageHash, p.StorageProof[0]))
		want := uint64(8 + i)
		if i >= 3 {
			want++
			stale, err := vbkarchive.Lookup(ctx, db, target, old[i], nil)
			require.ErrorContains(t, err, "archived header conflict")
			require.Nil(t, stale)
		}
		require.Equal(t, uint256.NewInt(want), (*uint256.Int)(p.StorageProof[0].Value))
	}
}

func relinkCaptureBlocks(fx *resumeBALFixture, blocks []*types.Block) []vbkarchive.Header {
	const launch = 18272987
	// Use launch heights for the synthetic chain. The fixture contracts do
	// not read NUMBER or BLOCKHASH. Relink before execution and verification.
	parent := fx.genesis.Header()
	parent.Number.SetUint64(launch - 1)
	fx.genesis = fx.genesis.WithSeal(parent)
	prev := fx.genesis.Hash()
	var headers []vbkarchive.Header
	for i, block := range blocks {
		h := block.Header()
		h.Number.SetUint64(launch + uint64(i))
		h.ParentHash = prev
		blocks[i] = block.WithSeal(h)
		prev = blocks[i].Hash()
		headers = append(headers, vbkarchive.Header{Number: hexutil.Uint64(h.Number.Uint64()), Hash: prev, ParentHash: h.ParentHash, StateRoot: h.Root})
	}
	return headers
}
