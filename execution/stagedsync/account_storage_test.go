package stagedsync

import (
	"bytes"
	"context"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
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
	"github.com/erigontech/erigon/rpc"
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
	first, err := captureStorageWords(vm, 12, target)
	require.NoError(t, err)
	require.Equal(t, map[common.Hash]common.Hash{hashed: uint256.NewInt(9).Bytes32()}, first)
	second, err := captureStorageWords(vm, 13, target)
	require.NoError(t, err)
	require.Equal(t, map[common.Hash]common.Hash{hashed: {}}, second)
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

var storageSequence = [][3]uint64{
	{257, 258, 0},
	{257, 514, 515},
	{0, 514, 515},
	{0, 516, 515},
	{0, 0, 0},
}

func captureKeys() []common.Hash {
	start := uint256.NewInt(18474601).Bytes32()
	return []common.Hash{common.HexToHash("0x01"), common.HexToHash("0x05"), crypto.Keccak256Hash(append(start[:], make([]byte, 32)...))}
}

func testStorageCapture(t *testing.T) {
	ctx := t.Context()
	_, refTx, ref := setupStepTest(t)
	db, tx, sd := setupStepTest(t)
	for n := uint64(0); n <= uint64(len(storageSequence)); n++ {
		require.NoError(t, rawdbv3.TxNums.Append(refTx, n, n))
		require.NoError(t, rawdbv3.TxNums.Append(tx, n, n))
	}
	ref.SetDeferCommitmentUpdates(false)
	sd.SetDeferCommitmentUpdates(true)
	// Use synthetic blocks at the archive's first supported heights.
	const start = 18272987
	cc, out := newAheadCalculator(t, sd, db, start+1)
	var captures []*accountCapture
	var headers []vbkarchive.Header
	parent := common.Hash{0x80}
	cc.forcePerBlockCompute = true
	target := common.HexToAddress("0x71518580f36FeCEFfE0721F06bA4703218cD7F63")
	addr := accounts.InternAddress(target)
	queuePath := t.TempDir()
	archive, openErr := vbkarchive.Open(ctx, queuePath)
	require.NoError(t, openErr)
	writer := newCaptureWriter(ctx, archive)
	defer func() {
		if archive != nil {
			_ = writer.Close()
			archive.Close()
		}
	}()
	tree := trie.NewInMemoryTrie(nil)
	for n := uint64(1); n <= uint64(len(storageSequence)); n++ {
		height := start + n - 1
		hash := common.Hash{byte(n)}
		if n >= 2 {
			sd.SavePastChangesetAccumulator(hash, height, &changeset.StateChangeSet{})
		}
		ws := newWS()
		v := state.Version{TxIndex: 0}
		acc := accounts.Account{Nonce: n, Balance: *uint256.NewInt(7), CodeHash: accounts.EmptyCodeHash}
		data := accounts.SerialiseV3(&acc)
		require.NoError(t, ref.DomainPut(kv.AccountsDomain, refTx, target[:], data, n, nil))
		require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, target[:], data, n, nil))
		ws.nonce(addr, v, n).bal(addr, v, acc.Balance).codeHash(addr, v, acc.CodeHash)

		var prev [3]uint64
		if n > 1 {
			prev = storageSequence[n-2]
		}
		changes := 0
		for i, slot := range captureKeys() {
			word := storageSequence[n-1][i]
			if prev[i] == word {
				continue
			}
			changes++
			key := append(bytes.Clone(target[:]), slot[:]...)
			value := uint256.NewInt(word)
			if word == 0 {
				require.NoError(t, ref.DomainDel(kv.StorageDomain, refTx, key, n, nil))
				require.NoError(t, sd.DomainDel(kv.StorageDomain, tx, key, n, nil))
			} else {
				require.NoError(t, ref.DomainPut(kv.StorageDomain, refTx, key, value.Bytes(), n, nil))
				require.NoError(t, sd.DomainPut(kv.StorageDomain, tx, key, value.Bytes(), n, nil))
			}
			ws.stor(addr, accounts.InternKey(slot), v, *value)
		}
		raw, err := ref.ComputeCommitment(ctx, refTx, true, height, n, "", nil)
		require.NoError(t, err)
		root := common.BytesToHash(raw)
		var record *accountCapture
		cc.observer = &accountObserver{address: target, ready: writer.ready, receive: func(c *accountCapture, err error) {
			require.NoError(t, err)
			require.Nil(t, record)
			record = c
			if n <= 4 {
				writer.receive(c, nil)
			}
		}}
		cc.handleMessage(ctx, recordTx(newRawViewVM(n), height, hash, n, &chain.Rules{}, ws.build()))
		cc.handleMessage(ctx, &blockResult{BlockNum: height, Header: &types.Header{ParentHash: parent}, BlockHash: hash, StateRoot: root, lastTxNum: n})
		require.NoError(t, cc.computeErr)
		require.Empty(t, out)
		require.NotNil(t, record)
		require.NoError(t, sd.FlushPendingUpdates(tx))
		require.Len(t, record.words, changes)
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
	require.NoError(t, writer.Close())
	archive.Close()
	archive = nil
	checkQueuedStorage(t, headers[:4], captures[:4], queuePath)
	checkCapturedArchive(t, headers, captures)
	checkCaptureWriter(t, headers, captures)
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
		for i := 2; i < len(headers); i++ {
			if i == 3 {
				require.NoError(t, ingest(i, captures[i]))
				continue
			}
			before, statErr := vbkarchive.Stats(ctx, db)
			require.NoError(t, statErr)
			require.ErrorContains(t, ingest(i, captures[i]), "deletion")
			after, statErr := vbkarchive.Stats(ctx, db)
			require.NoError(t, statErr)
			require.Equal(t, before, after)
			require.NoError(t, vbkarchive.RepairInventory(ctx, db, headers[i], captures[i].proof, occupiedSlots(i)))
		}
	}()

	db, err := vbkarchive.Open(ctx, path)
	require.NoError(t, err)
	defer db.Close()
	client := captureClient(t, headers)
	status, err := vbkarchive.Bootstrap(ctx, db, client, 2)
	require.NoError(t, err)
	require.Zero(t, status.Finalized)
	status, err = vbkarchive.Bootstrap(ctx, db, client, uint64(len(headers)))
	require.NoError(t, err)
	require.Equal(t, uint64(headers[len(headers)-2].Number), status.Finalized)
	last, err := vbkarchive.Advance(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(headers[len(headers)-1].Number), last)

	keys := captureKeys()
	for i, h := range headers {
		p, err := vbkarchive.Prove(ctx, db, uint64(h.Number), keys)
		require.NoError(t, err)
		require.Equal(t, captures[i].proof.AccountProof, p.AccountProof)
		require.Len(t, p.StorageProof, 3)
		want := storageSequence
		for k, slot := range p.StorageProof {
			require.Equal(t, uint256.NewInt(want[i][k]), (*uint256.Int)(slot.Value))
		}
		t.Logf("reopened height=%d slots=%v", h.Number, want[i])
	}
}

func occupiedSlots(i int) map[common.Hash]common.Hash {
	occupied := make(map[common.Hash]common.Hash)
	for j, slot := range captureKeys() {
		if word := storageSequence[i][j]; word != 0 {
			occupied[crypto.Keccak256Hash(slot[:])] = uint256.NewInt(word).Bytes32()
		}
	}
	return occupied
}

type captureChain []vbkarchive.Header

func (c captureChain) ChainId() hexutil.Uint64 { return 1 }

func (c captureChain) GetHeaderByNumber(tag string) vbkarchive.Header {
	if tag == "finalized" {
		return c[len(c)-1]
	}
	for _, h := range c {
		if tag == hexutil.EncodeUint64(uint64(h.Number)) {
			return h
		}
	}
	return vbkarchive.Header{}
}

func captureClient(t *testing.T, headers []vbkarchive.Header) *rpc.Client {
	t.Helper()
	server := rpc.NewServer(1, false, false, false, log.New(), 0)
	t.Cleanup(server.Stop)
	require.NoError(t, server.RegisterName("eth", captureChain(headers)))
	client := rpc.DialInProc(server, log.New())
	t.Cleanup(client.Close)
	return client
}

func checkQueuedStorage(t *testing.T, headers []vbkarchive.Header, captures []*accountCapture, queuePath string) {
	ctx := t.Context()
	client := captureClient(t, headers)
	for _, tamper := range []bool{false, true} {
		path := queuePath
		if tamper {
			path = t.TempDir()
		}
		func() {
			db, err := vbkarchive.Open(ctx, path)
			require.NoError(t, err)
			defer db.Close()
			if tamper {
				for i, c := range captures {
					words := c.words
					if i == 1 {
						words = map[common.Hash]common.Hash{{1}: {2}}
					}
					require.NoError(t, vbkarchive.Enqueue(ctx, db, headers[i], c.proof, words))
				}
			}
			last, err := vbkarchive.Advance(ctx, db, client, 4)
			_, healthErr := vbkarchive.Health(ctx, db, client, 4)
			require.Error(t, healthErr)
			require.ErrorContains(t, err, healthErr.Error())
			if tamper {
				require.Error(t, err)
				require.Equal(t, uint64(headers[0].Number), last)
			} else {
				require.ErrorContains(t, err, "deletion")
				require.Equal(t, uint64(headers[1].Number), last)
				require.NoError(t, vbkarchive.RepairInventory(ctx, db, headers[2], captures[2].proof, occupiedSlots(2)))
				_, healthErr = vbkarchive.Health(ctx, db, client, 4)
				require.NoError(t, healthErr)
				last, err = vbkarchive.Advance(ctx, db, client, 4)
				require.NoError(t, err)
				require.Equal(t, uint64(headers[3].Number), last)
				require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
					count, countErr := tx.Count("Pending")
					require.Zero(t, count)
					return countErr
				}))
			}
		}()
		func() {
			db, err := vbkarchive.Open(ctx, path)
			require.NoError(t, err)
			defer db.Close()
			for i, h := range headers {
				got, proofErr := vbkarchive.Prove(ctx, db, uint64(h.Number), captureKeys())
				if tamper && i >= 1 {
					require.ErrorContains(t, proofErr, "not archived")
					continue
				}
				require.NoError(t, proofErr)
				require.Equal(t, captures[i].proof.AccountProof, got.AccountProof)
				require.Len(t, got.StorageProof, 3)
				for j, slot := range got.StorageProof {
					require.Equal(t, uint256.NewInt(storageSequence[i][j]), (*uint256.Int)(slot.Value))
				}
			}
			if tamper {
				require.ErrorContains(t, vbkarchive.Enqueue(ctx, db, headers[1], captures[1].proof, captures[1].words), "conflicting capture")
				require.NoError(t, vbkarchive.RepairInventory(ctx, db, headers[1], captures[1].proof, occupiedSlots(1)))
				last, advanceErr := vbkarchive.Advance(ctx, db, client, 1)
				require.NoError(t, advanceErr)
				require.Equal(t, uint64(headers[1].Number), last)
			}
		}()
	}
}

func TestCaptureAccountProofBAL(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		legacy, window, disabled bool
		change                   func(*blockResult)
	}{
		{name: "legacy", legacy: true},
		{name: "isolated"},
		{name: "window", window: true},
		{name: "disabled", window: true, disabled: true},
		{name: "rejected", window: true, change: func(r *blockResult) { r.Err = context.Canceled }},
		{name: "partial", change: func(r *blockResult) { r.isPartial = true }},
		{name: "missing header", change: func(r *blockResult) { r.Header = nil }},
		{name: "wrong hash", change: func(r *blockResult) { r.BlockHash[0]++ }},
		{name: "wrong root", change: func(r *blockResult) { r.StateRoot[0]++ }},
		{name: "wrong transaction", change: func(r *blockResult) { r.lastTxNum++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setAheadFlags(t, true)
			if tc.legacy {
				t.Cleanup(statecfg.SetCommitmentV3(false))
			}
			ctx := t.Context()
			_, rt, ref := setupStepTest(t)
			db, tx, sd := setupStepTest(t)
			ref.SetDeferCommitmentUpdates(false)
			sd.SetDeferCommitmentUpdates(true)
			target := common.Address{1}
			addr := accounts.InternAddress(target)
			slot := common.Hash{2}
			key := accounts.InternKey(slot)
			value := uint256.NewInt(42)
			acc := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(9), CodeHash: accounts.EmptyCodeHash}
			require.NoError(t, ref.DomainPut(kv.AccountsDomain, rt, target[:], accounts.SerialiseV3(&acc), 1, nil))
			require.NoError(t, ref.DomainPut(kv.StorageDomain, rt, append(bytes.Clone(target[:]), slot[:]...), value.Bytes(), 1, nil))
			raw, err := ref.ComputeCommitment(ctx, rt, true, 1, 1, "", nil)
			require.NoError(t, err)
			root := common.BytesToHash(raw)
			hash, parent := common.Hash{3}, common.Hash{4}
			window := uint64(2)
			if tc.window {
				window = 1
				sd.SavePastChangesetAccumulator(hash, 1, &changeset.StateChangeSet{})
			}
			cc, out := newAheadCalculator(t, sd, db, window)
			putSeedAccount(t, sd, tx, addr, 1)
			var record *accountCapture
			if !tc.disabled {
				cc.observer = &accountObserver{address: target, receive: func(c *accountCapture, err error) {
					require.NoError(t, err)
					require.Nil(t, record)
					record = c
				}}
			}
			bal := oneAccountBAL(addr, acc.Balance)
			bal[0].StorageChanges = []types.SlotChanges{{Slot: key, Changes: []*types.StorageChange{{Index: 0, Value: *value}}}}
			cc.handleBlockRequest(ctx, &blockRequest{blockNum: 1, blockHash: hash, firstTxNum: 1, lastTxNum: 1, stateRoot: root, bal: bal})
			ws := newWS()
			v := state.Version{TxIndex: 0}
			ws.nonce(addr, v, 1).bal(addr, v, acc.Balance).stor(addr, key, v, *value)
			cc.handleMessage(ctx, recordTx(newRawViewVM(1), 1, hash, 1, &chain.Rules{}, ws.build()))
			require.True(t, cc.computedAhead[1], "results: %v", len(out))
			require.Nil(t, record)
			require.Equal(t, tc.window, sd.GetCommitmentContext().HasPendingUpdate())
			result := &blockResult{BlockNum: 1, Header: &types.Header{ParentHash: parent}, BlockHash: hash, StateRoot: root, lastTxNum: 1}
			if tc.change != nil {
				tc.change(result)
			}
			cc.handleMessage(ctx, result)
			require.Empty(t, cc.pending)
			require.Empty(t, cc.computedAhead)
			require.NoError(t, cc.computeErr)
			if tc.window {
				require.Empty(t, out)
			} else {
				require.Len(t, out, 1)
				require.Equal(t, raw, (<-out).rootHash)
			}
			require.Equal(t, tc.window && result.Err == nil, sd.GetCommitmentContext().HasPendingUpdate())
			if tc.change != nil || tc.disabled {
				require.Nil(t, record)
				return
			}
			require.NotNil(t, record)
			require.Equal(t, parent, record.parent)
			require.Equal(t, hash, record.hash)
			require.Equal(t, map[common.Hash]common.Hash{crypto.Keccak256Hash(slot[:]): value.Bytes32()}, record.words)
			require.NoError(t, trie.VerifyAccountProof(root, record.proof))
		})
	}
}

func TestCaptureQueuedBALDeletion(t *testing.T) {
	setAheadFlags(t, true)
	ctx := t.Context()
	db, tx, sd := setupStepTest(t)
	_, rt, ref := setupStepTest(t)
	ref.SetDeferCommitmentUpdates(false)
	sd.SetDeferCommitmentUpdates(true)
	cc, out := newAheadCalculator(t, sd, db, 3)
	target := common.Address{1}
	addr := accounts.InternAddress(target)
	slot := common.Hash{2}
	storageKey := append(bytes.Clone(target[:]), slot[:]...)
	putSeedAccount(t, sd, tx, addr, 1)
	var records []*accountCapture
	cc.observer = &accountObserver{address: target, receive: func(c *accountCapture, err error) {
		require.NoError(t, err)
		records = append(records, c)
	}}
	var results []*blockResult
	for i, word := range []uint64{42, 0} {
		n := uint64(i + 1)
		hash := common.Hash{byte(n)}
		acc := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(n + 7), CodeHash: accounts.EmptyCodeHash}
		data := accounts.SerialiseV3(&acc)
		require.NoError(t, ref.DomainPut(kv.AccountsDomain, rt, target[:], data, n, nil))
		value := uint256.NewInt(word)
		if word == 0 {
			require.NoError(t, ref.DomainDel(kv.StorageDomain, rt, storageKey, n, nil))
		} else {
			require.NoError(t, ref.DomainPut(kv.StorageDomain, rt, storageKey, value.Bytes(), n, nil))
		}
		raw, err := ref.ComputeCommitment(ctx, rt, true, n, n, "", nil)
		require.NoError(t, err)
		root := common.BytesToHash(raw)
		bal := oneAccountBAL(addr, acc.Balance)
		bal[0].StorageChanges = []types.SlotChanges{{Slot: accounts.InternKey(slot), Changes: []*types.StorageChange{{Index: 0, Value: *value}}}}
		cc.handleBlockRequest(ctx, &blockRequest{blockNum: n, blockHash: hash, firstTxNum: n, lastTxNum: n, stateRoot: root, bal: bal})
		results = append(results, &blockResult{BlockNum: n, BlockHash: hash, Header: &types.Header{ParentHash: common.Hash{byte(i)}}, StateRoot: root, lastTxNum: n})
		if n == 1 {
			require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, target[:], data, n, nil))
			require.NoError(t, sd.DomainPut(kv.StorageDomain, tx, storageKey, value.Bytes(), n, nil))
		}
	}
	require.Empty(t, records)
	for i, r := range results {
		require.True(t, cc.computedAhead[r.BlockNum])
		require.Len(t, out, 1)
		require.Equal(t, r.StateRoot[:], (<-out).rootHash)
		cc.handleMessage(ctx, r)
		require.Len(t, records, i+1)
	}
	for i, c := range records {
		require.Equal(t, results[i].BlockHash, c.hash)
		require.NoError(t, trie.VerifyAccountProof(results[i].StateRoot, c.proof))
	}
	hashed := crypto.Keccak256Hash(slot[:])
	require.Equal(t, map[common.Hash]common.Hash{hashed: uint256.NewInt(42).Bytes32()}, records[0].words)
	require.Equal(t, map[common.Hash]common.Hash{hashed: {}}, records[1].words)
}
