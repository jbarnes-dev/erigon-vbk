package execctx_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type captureReader struct {
	commitmentdb.StateReader
	cloned bool
}

func (r *captureReader) CloneForWorker(ctx context.Context, tx kv.TemporalTx) commitmentdb.StateReader {
	r.cloned = true
	return r.StateReader.CloneForWorker(ctx, tx)
}

func TestCaptureAccountProofInBatch(t *testing.T) {
	for _, tc := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			testCaptureAccountProofInBatch(t)
		})
	}
}

func testCaptureAccountProofInBatch(t *testing.T) {
	ctx := t.Context()
	db := newTestDb(t, 100)
	tx, err := db.BeginTemporalRw(ctx)
	require.NoError(t, err)
	defer tx.Rollback()
	for n := uint64(0); n <= 3; n++ {
		require.NoError(t, rawdbv3.TxNums.Append(tx, n, n))
	}
	sd, err := execctx.NewSharedDomains(ctx, tx, log.New(), execctx.WithSequentialCommitment())
	require.NoError(t, err)
	defer sd.Close()
	sdc := sd.GetCommitmentContext()
	target := common.HexToAddress("0x71518580f36FeCEFfE0721F06bA4703218cD7F63")
	other := common.HexToAddress("0x1234")
	slot := common.HexToHash("0x05")
	key := composite(target[:], slot[:])
	account := accounts.SerialiseV3(&accounts.Account{Nonce: 1})
	commit := func(n uint64) common.Hash {
		root, commitErr := sd.ComputeCommitment(ctx, tx, true, n, n, "", nil)
		require.NoError(t, commitErr)
		return common.BytesToHash(root)
	}

	require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, target[:], account, 1, nil))
	require.NoError(t, sd.DomainPut(kv.StorageDomain, tx, key, []byte{1}, 1, nil))
	root1 := commit(1)
	first, err := sdc.CaptureAccountProof(ctx, tx, 1, root1, target)
	require.NoError(t, err)
	require.NotEmpty(t, first.AccountProof)
	require.Empty(t, first.StorageProof)

	require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, other[:], account, 2, nil))
	root2 := commit(2)
	require.NotEqual(t, root1, root2)
	count := sdc.KeysCount()
	second, err := sdc.CaptureAccountProof(ctx, tx, 2, root2, target)
	require.NoError(t, err)
	require.Equal(t, count, sdc.KeysCount())
	require.Equal(t, first.StorageHash, second.StorageHash)
	require.NotEqual(t, first.AccountProof, second.AccountProof)
	pinned := &captureReader{StateReader: commitmentdb.NewLatestStateReader(tx, sd, commitmentdb.LatestStateReaderOptions{})}
	sdc.SetStateReader(pinned)
	again, err := sdc.CaptureAccountProof(ctx, tx, 2, root2, target)
	require.NoError(t, err)
	require.Equal(t, second, again)
	require.True(t, pinned.cloned)
	require.Same(t, pinned, sdc.StateReader())
	sdc.SetStateReader(nil)

	_, err = sdc.CaptureAccountProof(ctx, tx, 1, root2, target)
	require.ErrorContains(t, err, "block mismatch")
	_, err = sdc.CaptureAccountProof(ctx, tx, 2, root1, target)
	require.ErrorContains(t, err, "root mismatch")
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = sdc.CaptureAccountProof(cancelled, tx, 2, root2, target)
	require.ErrorIs(t, err, context.Canceled)
	pending := &commitment.PendingCommitmentUpdate{BlockNum: 2}
	sdc.SetPendingUpdate(pending)
	_, err = sdc.CaptureAccountProof(ctx, tx, 2, root2, target)
	require.ErrorContains(t, err, "pending")
	require.Same(t, pending, sdc.TakePendingUpdate())

	require.NoError(t, sd.DomainPut(kv.StorageDomain, tx, key, []byte{6}, 3, []byte{1}))
	sd.SetDeferCommitmentUpdates(true)
	root3 := commit(3)
	require.NoError(t, sd.FlushPendingUpdates(tx))
	third, err := sdc.CaptureAccountProof(ctx, tx, 3, root3, target)
	require.NoError(t, err)
	require.NotEqual(t, second.StorageHash, third.StorageHash)
	require.NoError(t, trie.VerifyAccountProof(root1, first))
	require.NoError(t, trie.VerifyAccountProof(root2, second))
	require.NoError(t, trie.VerifyAccountProof(root3, third))
}
