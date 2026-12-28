package vbkarchive

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
)

func TestArchiveHealth(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	a := f.Header
	b := Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	fork := b
	fork.Hash[0]++
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	client := finalityServer(t, b, a, b)
	require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
	_, err = Health(ctx, db, client, 1)
	require.ErrorContains(t, err, "no finalized checkpoint")
	_, err = Bootstrap(ctx, db, client, 1)
	require.NoError(t, err)
	require.NoError(t, Enqueue(ctx, db, fork, &f.Proof, nil))
	_, err = Health(ctx, db, client, 1)
	require.ErrorIs(t, err, ErrCaptureGap)
	require.NoError(t, Enqueue(ctx, db, b, &f.Proof, nil))
	_, err = Health(ctx, db, client, 0)
	require.ErrorContains(t, err, "lag")
	status, err := Health(ctx, db, client, 1)
	require.NoError(t, err)
	require.EqualValues(t, a.Number, status.Checkpoint)
	require.EqualValues(t, 1, status.Lag)
	require.EqualValues(t, 2, status.Pending)
	require.NoError(t, RepairInventory(ctx, db, b, &f.Proof, f.Slots))
	_, err = Health(ctx, db, client, 1)
	require.NoError(t, err)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		for i := range maxPending {
			other := b
			other.Hash = common.Hash{9, byte(i >> 8), byte(i)}
			if putErr := tx.Put(pending, candidateKey(other), []byte{1}); putErr != nil {
				return putErr
			}
		}
		return nil
	}))
	_, err = Health(ctx, db, client, 1)
	require.ErrorIs(t, err, ErrPendingFull)
	_, err = Advance(ctx, db, client, 1)
	require.NoError(t, err)
	status, err = Health(ctx, db, client, 0)
	require.NoError(t, err)
	require.EqualValues(t, b.Number, status.Checkpoint)
	require.Zero(t, status.Pending)
	_, err = Health(ctx, db, finalityServer(t, a, a), 0)
	require.ErrorContains(t, err, "regressed")
	_, err = Health(ctx, db, finalityServer(t, fork, fork), 0)
	require.ErrorContains(t, err, "conflict")
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(nodes, f.Proof.StorageHash[:]) }))
	_, err = Health(ctx, db, client, 0)
	require.ErrorContains(t, err, "node")
}

func TestShadow(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	h := f.Header
	n := uint64(h.Number)
	keys := []common.Hash{common.HexToHash("0x05"), common.HexToHash("0x03e7")}
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, RepairInventory(ctx, db, h, &f.Proof, f.Slots))
	source := f.Proof
	chainID := "0x1"
	changeAfterProof := false
	client := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage
			Method string
			Params []json.RawMessage
		}
		if decErr := json.NewDecoder(r.Body).Decode(&req); decErr != nil {
			t.Error(decErr)
			return
		}
		var result any
		switch req.Method {
		case "eth_chainId":
			result = chainID
		case "eth_getHeaderByNumber":
			result = h
		case "eth_getProof":
			params, encodeErr := json.Marshal([]any{delegator, keys, hexutil.EncodeUint64(n)})
			assert.NoError(t, encodeErr)
			got, encodeErr := json.Marshal(req.Params)
			assert.NoError(t, encodeErr)
			assert.JSONEq(t, string(params), string(got))
			result = source
			if changeAfterProof {
				h.Hash[0] ^= 1
			}
		default:
			t.Errorf("unexpected method %s", req.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		if encodeErr := json.NewEncoder(w).Encode(map[string]any{"id": req.ID, "jsonrpc": "2.0", "result": result}); encodeErr != nil {
			t.Error(encodeErr)
		}
	}))
	require.NoError(t, Shadow(ctx, db, client, n, n, keys))
	chainID = "0x2"
	require.ErrorContains(t, Shadow(ctx, db, client, n, n, keys), "mainnet")
	chainID = "0x1"
	h.Hash[0] ^= 1
	require.ErrorContains(t, Shadow(ctx, db, client, n, n, keys), "archived header conflict")
	h = f.Header
	changeAfterProof = true
	require.ErrorContains(t, Shadow(ctx, db, client, n, n, keys), "header changed")
	h = f.Header
	changeAfterProof = false
	source.StorageProof[0], source.StorageProof[1] = source.StorageProof[1], source.StorageProof[0]
	require.ErrorContains(t, Shadow(ctx, db, client, n, n, keys), "mismatch")
	source = readBootstrapFixture(t).Proof
	source.StorageProof[0].Value = nil
	require.ErrorContains(t, Shadow(ctx, db, client, n, n, keys), "storageProof")
	source = readBootstrapFixture(t).Proof
	source.AccountProof[0][0] ^= 1
	require.ErrorContains(t, Shadow(ctx, db, client, n, n, keys), "mismatch")
	source = readBootstrapFixture(t).Proof
	require.Error(t, Shadow(ctx, db, client, n, n+1, keys))
	require.ErrorContains(t, Shadow(ctx, db, client, n, n+128, keys), "128")
	require.ErrorContains(t, Shadow(ctx, db, client, n, n, make([]common.Hash, 65)), "64")
	hash := crypto.Keccak256Hash(source.StorageProof[0].Proof[1])
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(nodes, hash[:]) }))
	require.ErrorContains(t, Shadow(ctx, db, client, n, n, keys), "node")
	require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
		known, readErr := knownVersion(tx, source.StorageHash)
		require.True(t, known)
		return readErr
	}))
}

func TestMonitorOpen(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	missing := filepath.Join(path, "missing")
	for _, dir := range []string{path, missing} {
		short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		_, openErr := OpenReadOnly(short, dir)
		cancel()
		require.Error(t, openErr)
	}
	entries, err := os.ReadDir(path)
	require.NoError(t, err)
	require.Empty(t, entries)
	f := readBootstrapFixture(t)
	func() {
		db, openErr := Open(ctx, path)
		require.NoError(t, openErr)
		defer db.Close()
		require.NoError(t, RepairInventory(ctx, db, f.Header, &f.Proof, f.Slots))
		client := finalityServer(t, f.Header, f.Header)
		_, advanceErr := Advance(ctx, db, client, 1)
		require.NoError(t, advanceErr)
	}()
	reader, err := OpenReadOnly(ctx, path)
	require.NoError(t, err)
	defer reader.Close()
	status, err := Health(ctx, reader, finalityServer(t, f.Header, f.Header), 0)
	require.NoError(t, err)
	require.EqualValues(t, f.Header.Number, status.Checkpoint)
}

func TestHealthConflictingSuccessor(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	f := readBootstrapFixture(t)
	a := f.Header
	b := Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	later := Header{Number: b.Number + 1, Hash: common.Hash{3}, ParentHash: common.Hash{8}, StateRoot: a.StateRoot}
	client := finalityServer(t, b, a, b)
	require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
	_, err = Bootstrap(ctx, db, client, 1)
	require.NoError(t, err)
	require.NoError(t, RepairInventory(ctx, db, later, &f.Proof, f.Slots))
	require.NoError(t, Enqueue(ctx, db, b, &f.Proof, nil))
	_, err = Advance(ctx, db, client, 1)
	require.ErrorContains(t, err, "header conflict")
	_, err = Health(ctx, db, client, 1)
	require.ErrorContains(t, err, "header conflict")
}
