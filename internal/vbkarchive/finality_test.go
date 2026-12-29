package vbkarchive

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

type localTransport struct{ http.Handler }

func (tr localTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	defer req.Body.Close()
	w := httptest.NewRecorder()
	tr.ServeHTTP(w, req)
	return w.Result(), nil
}

func testClient(t *testing.T, handler http.Handler) *rpc.Client {
	t.Helper()
	client, err := rpc.DialHTTPWithClient("http://archive.invalid", &http.Client{Transport: localTransport{handler}}, log.New())
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client
}

func finalityServer(t *testing.T, tip Header, chain ...Header) *rpc.Client {
	t.Helper()
	headers := map[string]Header{"finalized": tip}
	for _, h := range chain {
		headers[hexutil.EncodeUint64(uint64(h.Number))] = h
	}
	return testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage
			Method string
			Params []string
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		var result any
		switch req.Method {
		case "eth_chainId":
			result = "0x1"
		case "eth_getHeaderByNumber":
			result = headers[req.Params[0]]
		default:
			t.Errorf("unexpected method %s", req.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result}); err != nil {
			t.Error(err)
		}
	}))
}

func TestFinalityQueue(t *testing.T) {
	ctx := t.Context()
	var f struct {
		Header Header
		Slots  map[common.Hash]common.Hash
		Proof  accounts.AccProofResult
	}
	data, readErr := os.ReadFile("testdata/launch.json")
	require.NoError(t, readErr)
	require.NoError(t, json.Unmarshal(data, &f))
	f.Proof.StorageProof = nil
	a := f.Header
	b := Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	fork := b
	fork.Hash = common.Hash{3}
	c := Header{Number: b.Number + 1, Hash: common.Hash{4}, ParentHash: b.Hash, StateRoot: b.StateRoot}
	path := t.TempDir()
	func() {
		db, err := Open(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		for _, h := range []Header{fork, c, a, fork} {
			require.NoError(t, Enqueue(ctx, db, h, &f.Proof, f.Slots))
		}
		_, err = Prove(ctx, db, launchHeight, nil)
		require.ErrorContains(t, err, "not archived")
		last, err := Advance(ctx, db, finalityServer(t, a, a), 10)
		require.NoError(t, err)
		require.Equal(t, uint64(a.Number), last)
		_, err = Prove(ctx, db, uint64(b.Number), nil)
		require.ErrorContains(t, err, "not archived")
	}()

	db, openErr := Open(ctx, path)
	require.NoError(t, openErr)
	defer func() {
		if db != nil {
			db.Close()
		}
	}()
	_, conflictErr := Advance(ctx, db, finalityServer(t, b, a, fork), 10)
	require.ErrorContains(t, conflictErr, "conflict")
	// Even a one-block advance must check the link to the finalized tip.
	partial, linkErr := Advance(ctx, db, finalityServer(t, c, a, fork, c), 1)
	require.ErrorContains(t, linkErr, "conflict")
	require.Equal(t, uint64(a.Number), partial)
	_, proofErr := Prove(ctx, db, uint64(b.Number), nil)
	require.ErrorContains(t, proofErr, "not archived")
	client := finalityServer(t, c, a, b, c)
	last, err := Advance(ctx, db, client, 10)
	require.ErrorIs(t, err, ErrCaptureGap)
	require.Equal(t, uint64(a.Number), last)
	require.NoError(t, Enqueue(ctx, db, b, &f.Proof, nil))
	last, err = Advance(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(b.Number), last)
	require.Error(t, Enqueue(ctx, db, fork, &f.Proof, nil))
	_, err = Advance(ctx, db, finalityServer(t, fork, a, fork), 10)
	require.ErrorContains(t, err, "conflict")
	_, err = Advance(ctx, db, finalityServer(t, a, a), 10)
	require.ErrorContains(t, err, "regressed")
	// Simulate a crash after the height commits but before retiring the queue.
	require.NoError(t, IngestFinalized(ctx, db, c, c, &f.Proof, nil))
	db.Close()
	db, openErr = Open(ctx, path)
	require.NoError(t, openErr)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(nodes, c.StateRoot[:]) }))
	stopped, pathErr := Advance(ctx, db, client, 10)
	require.Error(t, pathErr)
	require.Equal(t, uint64(b.Number), stopped)
	require.NoError(t, RepairInventory(ctx, db, c, &f.Proof, f.Slots))
	root := f.Proof.StorageHash
	t.Run("missing storage root", func(t *testing.T) {
		require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(nodes, root[:]) }))
		require.Error(t, promote(ctx, db, b, c, scan{}))
	})
	require.NoError(t, RepairInventory(ctx, db, c, &f.Proof, f.Slots))
	t.Run("quarantine before cleanup", func(t *testing.T) {
		interrupted := faultDB{RwDB: db, afterView: func() {
			require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Put(versions, root[:], []byte{0}) }))
		}}
		require.ErrorContains(t, promote(ctx, interrupted, b, c, scan{}), "damaged storage version")
	})
	require.NoError(t, RepairInventory(ctx, db, c, &f.Proof, f.Slots))
	last, err = Advance(ctx, db, client, 10)
	require.NoError(t, err)
	require.Equal(t, uint64(c.Number), last)
	require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
		count, countErr := tx.Count(pending)
		require.NoError(t, countErr)
		require.Zero(t, count)
		got, loadErr := load(tx, uint64(b.Number))
		require.NoError(t, loadErr)
		require.NotNil(t, got)
		require.Equal(t, b, got.Header)
		return nil
	}))
	_, err = Prove(ctx, db, uint64(c.Number), []common.Hash{common.HexToHash("0x05")})
	require.NoError(t, err)
}

func TestLateCapture(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	f.Proof.StorageProof = nil
	h := f.Header
	sibling := h
	sibling.Hash[0] ^= 1
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	// Between ingestion and checkpoint cleanup the winner is still queued.
	require.NoError(t, Enqueue(ctx, db, h, &f.Proof, f.Slots))
	require.NoError(t, IngestFinalized(ctx, db, h, h, &f.Proof, f.Slots))
	require.NoError(t, Enqueue(ctx, db, sibling, &f.Proof, f.Slots))
	status, err := InspectRecovery(ctx, db)
	require.NoError(t, err)
	require.Equal(t, uint64(2), status.Pending)
	require.Zero(t, status.Checkpoint)
	require.Equal(t, &h.Hash, status.SavedNextHash)
	_, err = Advance(ctx, db, finalityServer(t, h, h), 1)
	require.NoError(t, err)
	require.ErrorIs(t, Enqueue(ctx, db, sibling, &f.Proof, nil), ErrRetiredCapture)
	require.NoError(t, Enqueue(ctx, db, h, &f.Proof, nil))
	bad := h
	bad.ParentHash[0] ^= 1
	require.ErrorContains(t, Enqueue(ctx, db, bad, &f.Proof, nil), "conflicts with archived header")
	invalid := f.Proof
	invalid.Nonce++
	err = Enqueue(ctx, db, sibling, &invalid, nil)
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrRetiredCapture)
	status, err = InspectRecovery(ctx, db)
	require.NoError(t, err)
	require.Zero(t, status.Pending)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(versions, f.Proof.StorageHash[:]) }))
	require.ErrorContains(t, Enqueue(ctx, db, sibling, &f.Proof, nil), "missing storage inventory")
}

func TestLateUnpublishedBackfill(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, RepairInventory(ctx, db, f.Header, &f.Proof, f.Slots))
	sibling := f.Header
	sibling.Hash[0] ^= 1
	require.ErrorContains(t, Enqueue(ctx, db, sibling, &f.Proof, nil), "conflicts with archived header")
}
