package stagedsync

import (
	"bytes"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/vbkarchive"
)

func TestCaptureStorageWords(t *testing.T) {
	target := common.Address{1}
	addr := accounts.InternAddress(target)
	vm := state.NewVersionMap(nil)
	vm.SetBaseTxNum(10)
	key := accounts.InternKey(common.Hash{3})
	for i, value := range []uint64{7, 9, 0} {
		vm.WriteStorage(addr, key, state.Version{TxIndex: i}, *uint256.NewInt(value), true)
	}
	vm.WriteStorage(accounts.InternAddress(common.Address{2}), key, state.Version{}, *uint256.NewInt(99), true)
	slot := key.Value()
	hashed := crypto.Keccak256Hash(slot[:])
	first := captureStorageWords(vm, 12, target)
	require.Equal(t, map[common.Hash]common.Hash{hashed: uint256.NewInt(9).Bytes32()}, first)
	require.Equal(t, map[common.Hash]common.Hash{hashed: {}}, captureStorageWords(vm, 13, target))
	require.Equal(t, common.BytesToHash([]byte{9}), first[hashed])
}

func TestCaptureAccountProofStorage(t *testing.T) {
	for _, tc := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			testStorageCapture(t)
		})
	}
}

func testStorageCapture(t *testing.T) {
	ctx := t.Context()
	_, refTx, ref := setupStepTest(t)
	db, tx, sd := setupStepTest(t)
	for n := uint64(0); n <= 2; n++ {
		require.NoError(t, rawdbv3.TxNums.Append(refTx, n, n))
		require.NoError(t, rawdbv3.TxNums.Append(tx, n, n))
	}
	ref.SetDeferCommitmentUpdates(false)
	sd.SetDeferCommitmentUpdates(true)
	// Use synthetic blocks at the archive's first two supported heights.
	const start = 18272987
	cc, out := newAheadCalculator(t, sd, db, start+1)
	var captures []*accountCapture
	var headers []vbkarchive.Header
	parent := common.Hash{0x80}
	cc.forcePerBlockCompute = true
	target := common.HexToAddress("0x71518580f36FeCEFfE0721F06bA4703218cD7F63")
	addr := accounts.InternAddress(target)
	tree := trie.NewInMemoryTrie(nil)
	for n := uint64(1); n <= 2; n++ {
		height := start + n - 1
		hash := common.Hash{byte(n)}
		if n == 2 {
			sd.SavePastChangesetAccumulator(hash, height, &changeset.StateChangeSet{})
		}
		ws := newWS()
		v := state.Version{TxIndex: 0}
		acc := accounts.Account{Nonce: n, Balance: *uint256.NewInt(7), CodeHash: accounts.EmptyCodeHash}
		data := accounts.SerialiseV3(&acc)
		require.NoError(t, ref.DomainPut(kv.AccountsDomain, refTx, target[:], data, n, nil))
		require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, target[:], data, n, nil))
		ws.nonce(addr, v, n).bal(addr, v, acc.Balance).codeHash(addr, v, acc.CodeHash)

		// Block 2 keeps slot 1, updates slot 2 and adds slot 3.
		for i := n; i <= n+1; i++ {
			slot := uint256.NewInt(i).Bytes32()
			key := append(bytes.Clone(target[:]), slot[:]...)
			value := uint256.NewInt(256*n + i)
			require.NoError(t, ref.DomainPut(kv.StorageDomain, refTx, key, value.Bytes(), n, nil))
			require.NoError(t, sd.DomainPut(kv.StorageDomain, tx, key, value.Bytes(), n, nil))
			ws.stor(addr, accounts.InternKey(slot), v, *value)
		}
		raw, err := ref.ComputeCommitment(ctx, refTx, true, height, n, "", nil)
		require.NoError(t, err)
		root := common.BytesToHash(raw)
		var record *accountCapture
		cc.observer = &accountObserver{address: target, receive: func(c *accountCapture, err error) {
			require.NoError(t, err)
			require.Nil(t, record)
			record = c
		}}
		cc.handleMessage(ctx, recordTx(newRawViewVM(n), height, hash, n, &chain.Rules{}, ws.build()))
		cc.handleMessage(ctx, &blockResult{BlockNum: height, Header: &types.Header{ParentHash: parent}, BlockHash: hash, StateRoot: root, lastTxNum: n})
		require.NoError(t, cc.computeErr)
		require.Empty(t, out)
		require.NotNil(t, record)
		require.NoError(t, sd.FlushPendingUpdates(tx))
		require.Len(t, record.words, 2)
		for key, word := range record.words {
			tree.Update(key[:], bytes.TrimLeft(word[:], "\x00"))
		}
		require.Equal(t, record.proof.StorageHash, tree.Hash())
		require.NoError(t, trie.VerifyAccountProof(root, record.proof))
		captures = append(captures, record)
		headers = append(headers, vbkarchive.Header{Number: hexutil.Uint64(height), Hash: hash, ParentHash: parent, StateRoot: root})
		parent = hash
		t.Logf("block=%d words=%d storage=%s", n, len(record.words), tree.Hash())
	}
	checkCapturedArchive(t, headers, captures)
}

func checkCapturedArchive(t *testing.T, headers []vbkarchive.Header, captures []*accountCapture) {
	t.Helper()
	ctx := t.Context()
	path := t.TempDir()
	func() {
		db, err := vbkarchive.Open(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		ingest := func(i int, c *accountCapture) error {
			h := vbkarchive.Header{Number: hexutil.Uint64(c.number), Hash: c.hash, ParentHash: c.parent, StateRoot: c.root}
			return vbkarchive.IngestFinalized(ctx, db, headers[i], h, c.proof, c.words)
		}
		require.ErrorContains(t, ingest(1, captures[1]), "parent")
		require.NoError(t, ingest(0, captures[0]))
		bad := *captures[1]
		bad.hash[0] ^= 1
		require.ErrorContains(t, ingest(1, &bad), "header")
		bad = *captures[1]
		bad.words = map[common.Hash]common.Hash{{1}: {2}}
		require.Error(t, ingest(1, &bad))
		_, err = vbkarchive.Prove(ctx, db, uint64(headers[1].Number), nil)
		require.ErrorContains(t, err, "not archived")
		require.NoError(t, ingest(1, captures[1]))
		require.NoError(t, ingest(1, captures[1]))
	}()

	db, err := vbkarchive.Open(ctx, path)
	require.NoError(t, err)
	defer db.Close()
	keys := []common.Hash{common.HexToHash("0x01"), common.HexToHash("0x02"), common.HexToHash("0x03")}
	for i, h := range headers {
		p, err := vbkarchive.Prove(ctx, db, uint64(h.Number), keys)
		require.NoError(t, err)
		require.Equal(t, captures[i].proof.AccountProof, p.AccountProof)
		require.Len(t, p.StorageProof, 3)
		want := [2][3]uint64{{257, 258, 0}, {257, 514, 515}}
		for k, slot := range p.StorageProof {
			require.Equal(t, uint256.NewInt(want[i][k]), (*uint256.Int)(slot.Value))
		}
		t.Logf("reopened height=%d slots=%v", h.Number, want[i])
	}
}
