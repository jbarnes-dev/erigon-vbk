package vbkarchive

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
)

func TestPendingCapacity(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	f.Proof.StorageProof = nil
	a := f.Header
	b := Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	// Fill one height with competing candidates without a sync per candidate.
	var fork Header
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		for i := range 1024 {
			fork = a
			fork.Hash = common.Hash{1, byte(i >> 8), byte(i)}
			data, encodeErr := json.Marshal(candidate{Header: fork, Proof: f.Proof})
			if encodeErr != nil {
				return encodeErr
			}
			if putErr := tx.Put(pending, candidateKey(fork), data); putErr != nil {
				return putErr
			}
		}
		return nil
	}))
	snapshot, err := InspectRecovery(ctx, db)
	require.NoError(t, err)
	require.True(t, snapshot.PendingFull)
	require.Equal(t, uint64(maxPending), snapshot.Pending)
	require.Equal(t, uint64(launchHeight), snapshot.FirstPending)
	require.Equal(t, snapshot.FirstPending, snapshot.LastPending)
	require.NoError(t, Enqueue(ctx, db, fork, &f.Proof, nil))
	require.ErrorContains(t, Enqueue(ctx, db, fork, &f.Proof, f.Slots), "conflicting capture")
	require.ErrorIs(t, Enqueue(ctx, db, a, &f.Proof, f.Slots), ErrPendingFull)
	client := finalityServer(t, b, a, b)
	_, err = Advance(ctx, db, client, 1)
	require.ErrorIs(t, err, ErrCaptureGap)
	require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
	last, err := Advance(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(a.Number), last)
	require.NoError(t, Enqueue(ctx, db, b, &f.Proof, nil))
	last, err = Advance(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(b.Number), last)
}

func TestPendingAdmission(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	a := f.Header
	b := Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	c := Header{Number: b.Number + 1, Hash: common.Hash{3}, ParentHash: b.Hash, StateRoot: b.StateRoot}
	t.Run("oversize", func(t *testing.T) {
		large := readBootstrapFixture(t).Proof
		large.StorageProof[0].Proof = []hexutil.Bytes{make([]byte, 1<<20)}
		require.ErrorIs(t, Enqueue(ctx, db, b, &large, nil), ErrCaptureTooLarge)
		words := make(map[common.Hash]common.Hash)
		for i := range 4097 {
			words[common.Hash{byte(i >> 8), byte(i)}] = common.Hash{1}
		}
		require.ErrorIs(t, Enqueue(ctx, db, b, &f.Proof, words), ErrCaptureTooLarge)
	})
	require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
	_, err = Bootstrap(ctx, db, finalityServer(t, c, a, b, c), 1)
	require.NoError(t, err)
	require.ErrorContains(t, Enqueue(ctx, db, c, &f.Proof, nil), "bootstrap in progress")
}

func TestRecoverLegacyPending(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	a := f.Header
	b := Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		for i := range 1025 {
			fork := a
			fork.Hash = common.Hash{1, byte(i >> 8), byte(i)}
			if putErr := tx.Put(pending, candidateKey(fork), []byte{1}); putErr != nil {
				return putErr
			}
		}
		return nil
	}))
	status, err := Recover(ctx, db, finalityServer(t, b, a, b), 1)
	require.NoError(t, err)
	require.Equal(t, uint64(a.Number), status.Finalized)
	require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
		count, countErr := tx.Count(pending)
		require.Zero(t, count)
		return countErr
	}))
}

func TestPendingStorageRetry(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	f.Proof.StorageProof = nil
	a := f.Header
	b := Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	slot := common.Hash{31: 5}
	key := crypto.Keccak256Hash(slot[:])
	word := f.Slots[key]
	require.NotZero(t, word)
	extra := map[common.Hash]common.Hash{key: word}
	for _, tc := range []struct {
		name         string
		first, retry map[common.Hash]common.Hash
	}{
		{"omit", extra, nil},
		{"repeat", nil, extra},
		{"empty", nil, map[common.Hash]common.Hash{}},
		{"absent", nil, map[common.Hash]common.Hash{{}: {}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(ctx, t.TempDir())
			require.NoError(t, err)
			defer db.Close()
			require.NoError(t, Enqueue(ctx, db, b, &f.Proof, tc.first))
			if len(tc.first)+len(tc.retry) == 0 {
				require.NoError(t, Enqueue(ctx, db, b, &f.Proof, tc.retry))
			} else {
				require.ErrorContains(t, Enqueue(ctx, db, b, &f.Proof, tc.retry), "conflicting capture")
			}
			require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
			require.NoError(t, Enqueue(ctx, db, b, &f.Proof, tc.retry))
			bad := word
			bad[0] ^= 1
			require.ErrorContains(t, Enqueue(ctx, db, b, &f.Proof, map[common.Hash]common.Hash{key: bad}), "conflicting capture")
			require.ErrorContains(t, Enqueue(ctx, db, b, &f.Proof, map[common.Hash]common.Hash{key: {}}), "conflicting capture")
			changed := b
			changed.ParentHash[0] ^= 1
			require.ErrorContains(t, Enqueue(ctx, db, changed, &f.Proof, tc.retry), "conflicting capture")
			require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
				original, readErr := readCandidate(tx, b)
				require.Equal(t, tc.first, original.Words)
				return readErr
			}))
			last, err := Advance(ctx, db, finalityServer(t, b, a, b), 2)
			require.NoError(t, err)
			require.Equal(t, uint64(b.Number), last)
		})
	}
	t.Run("damaged", func(t *testing.T) {
		db, err := Open(ctx, t.TempDir())
		require.NoError(t, err)
		defer db.Close()
		require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
		require.NoError(t, Enqueue(ctx, db, b, &f.Proof, nil))
		root := f.Proof.StorageHash
		require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(nodes, root[:]) }))
		require.ErrorContains(t, Enqueue(ctx, db, b, &f.Proof, extra), "missing or corrupt node")
		require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Put(versions, root[:], []byte{0}) }))
		require.ErrorContains(t, Enqueue(ctx, db, b, &f.Proof, extra), "damaged storage version")
	})
}
