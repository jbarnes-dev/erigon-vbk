package stagedsync

import (
	"bytes"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/vbkarchive"
)

func TestCaptureBatchRecovery(t *testing.T) {
	for _, tc := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(tc.name, func(t *testing.T) {
			setAheadFlags(t, true)
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			dbg.BatchCommitments = true
			testCaptureBatchRecovery(t)
		})
	}
}

func testCaptureBatchRecovery(t *testing.T) {
	ctx := t.Context()
	const start = 18272987
	target := common.HexToAddress("0x71518580f36FeCEFfE0721F06bA4703218cD7F63")
	addr := accounts.InternAddress(target)
	slot := common.Hash{31: 5}
	key := accounts.InternKey(slot)
	storageKey := append(bytes.Clone(target[:]), slot[:]...)
	_, rt, ref := setupStepTest(t)
	ref.SetDeferCommitmentUpdates(false)
	var headers []vbkarchive.Header
	values := []uint64{7, 9, 9}
	for i, value := range values {
		n := uint64(i + 1)
		acc := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(n + 10), CodeHash: accounts.EmptyCodeHash}
		require.NoError(t, ref.DomainPut(kv.AccountsDomain, rt, target[:], accounts.SerialiseV3(&acc), n, nil))
		require.NoError(t, ref.DomainPut(kv.StorageDomain, rt, storageKey, uint256.NewInt(value).Bytes(), n, nil))
		raw, err := ref.ComputeCommitment(ctx, rt, true, start+n-1, n, "", nil)
		require.NoError(t, err)
		headers = append(headers, vbkarchive.Header{Number: hexutil.Uint64(start + n - 1), Hash: common.Hash{byte(n + 1)}, ParentHash: common.Hash{byte(n)}, StateRoot: common.BytesToHash(raw)})
	}
	// First run folds blocks two and three together. Replay computes each
	// block and supplies a BAL that omits the redundant third write.
	run := func(replay bool) []*accountCapture {
		db, tx, sd := setupStepTest(t)
		sd.SetDeferCommitmentUpdates(true)
		putSeedAccount(t, sd, tx, addr, 1)
		cc, out := newAheadCalculator(t, sd, db, start+3)
		cc.forcePerBlockCompute = replay
		var captures []*accountCapture
		cc.observer = &accountObserver{address: target, receive: func(c *accountCapture, err error) {
			require.NoError(t, err)
			require.NoError(t, trie.VerifyAccountProof(c.root, c.proof))
			captures = append(captures, c)
		}}
		for i, h := range headers {
			n, height := uint64(i+1), uint64(h.Number)
			balance := *uint256.NewInt(n + 10)
			word := uint256.NewInt(values[i])
			var bal types.BlockAccessList
			if i == 0 || i == 2 {
				bal = oneAccountBAL(addr, balance)
				if i == 0 {
					bal[0].StorageChanges = []types.SlotChanges{{Slot: key, Changes: []*types.StorageChange{{Index: 0, Value: *word}}}}
				}
			}
			cc.handleBlockRequest(ctx, &blockRequest{blockNum: height, blockHash: h.Hash, stateRoot: h.StateRoot, firstTxNum: n, lastTxNum: n, bal: bal})
			acc := accounts.Account{Nonce: 1, Balance: balance, CodeHash: accounts.EmptyCodeHash}
			require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, target[:], accounts.SerialiseV3(&acc), n, nil))
			require.NoError(t, sd.DomainPut(kv.StorageDomain, tx, storageKey, word.Bytes(), n, nil))
			ws := newWS()
			v := state.Version{TxIndex: 0}
			ws.nonce(addr, v, 1).bal(addr, v, balance).codeHash(addr, v, acc.CodeHash).stor(addr, key, v, *word)
			cc.handleMessage(ctx, recordTx(newRawViewVM(n), height, h.Hash, n, &chain.Rules{}, ws.build()))
			ahead := i == 0 || (i == 2 && replay)
			require.Equal(t, ahead, cc.computedAhead[height])
			cc.handleMessage(ctx, &blockResult{BlockNum: height, BlockHash: h.Hash, Header: &types.Header{ParentHash: h.ParentHash}, StateRoot: h.StateRoot, lastTxNum: n})
			if ahead {
				require.Len(t, out, 1)
				require.Equal(t, h.StateRoot[:], (<-out).rootHash)
			}
			require.Empty(t, out)
			require.NoError(t, cc.computeErr)
		}
		return captures
	}
	batch := run(false)
	complete := run(true)
	require.Len(t, batch, 2)
	require.Len(t, complete, 3)
	require.Equal(t, complete[0], batch[0])
	require.Equal(t, complete[2].proof, batch[1].proof)
	require.Len(t, batch[1].words, 1)
	require.Empty(t, complete[2].words)
	client := captureClient(t, headers)
	path := t.TempDir()
	enqueue := func(db kv.RwDB, records ...*accountCapture) {
		w := newCaptureWriter(ctx, db)
		for _, record := range records {
			w.receive(record, nil)
		}
		require.NoError(t, w.Close())
	}
	func() {
		db, err := vbkarchive.Open(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		enqueue(db, batch...)
		last, err := vbkarchive.Advance(ctx, db, client, 3)
		require.ErrorIs(t, err, vbkarchive.ErrCaptureGap)
		require.ErrorContains(t, err, "18272988")
		require.Equal(t, uint64(start), last)
		_, err = vbkarchive.Prove(ctx, db, start+2, nil)
		require.ErrorContains(t, err, "not archived")
	}()
	db, err := vbkarchive.Open(ctx, path)
	require.NoError(t, err)
	defer db.Close()
	status, err := vbkarchive.Health(ctx, db, client, 2)
	require.ErrorIs(t, err, vbkarchive.ErrCaptureGap)
	require.Equal(t, uint64(1), status.Pending)
	require.Equal(t, uint64(start), status.Checkpoint)
	enqueue(db, complete[1])
	// The pending parent alone cannot prove the omitted word.
	require.ErrorContains(t, vbkarchive.Enqueue(ctx, db, headers[2], complete[2].proof, complete[2].words), "conflicting capture")
	last, err := vbkarchive.Advance(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(start+1), last)
	status, err = vbkarchive.Health(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(1), status.Pending)
	enqueue(db, complete[2])
	last, err = vbkarchive.Advance(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(start+2), last)
	status, err = vbkarchive.Health(ctx, db, client, 0)
	require.NoError(t, err)
	require.Zero(t, status.Pending)
	for i, h := range headers {
		p, err := vbkarchive.Prove(ctx, db, uint64(h.Number), []common.Hash{slot})
		require.NoError(t, err)
		require.Equal(t, complete[i].proof.AccountProof, p.AccountProof)
		require.Equal(t, uint256.NewInt(values[i]), (*uint256.Int)(p.StorageProof[0].Value))
	}
}
