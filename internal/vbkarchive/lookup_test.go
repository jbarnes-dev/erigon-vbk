package vbkarchive

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/rpc"
)

func TestLookupCheckpoint(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	a := f.Header
	b := Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	c := Header{Number: b.Number + 1, Hash: common.Hash{3}, ParentHash: b.Hash, StateRoot: b.StateRoot}
	d := Header{Number: c.Number + 1, Hash: common.Hash{4}, ParentHash: c.Hash, StateRoot: c.StateRoot}
	client := finalityServer(t, d, a, b, c, d)
	path := t.TempDir()
	db, err := Open(ctx, path)
	require.NoError(t, err)
	defer func() {
		if db != nil {
			db.Close()
		}
	}()
	keys := []common.Hash{common.HexToHash("0x05"), common.HexToHash("0x03e7")}
	miss := func(addr common.Address, h Header) {
		t.Helper()
		got, lookupErr := Lookup(ctx, db, addr, h, keys)
		require.NoError(t, lookupErr)
		require.Nil(t, got)
	}
	require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
	miss(delegator, a)
	last, err := Advance(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(a.Number), last)
	miss(common.Address{1}, a)
	miss(delegator, Header{Number: a.Number - 1})
	require.NoError(t, Enqueue(ctx, db, b, &f.Proof, nil))
	miss(delegator, b)
	require.NoError(t, RepairInventory(ctx, db, b, &f.Proof, f.Slots))
	require.NoError(t, RepairInventory(ctx, db, c, &f.Proof, f.Slots))
	status, err := Recover(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(b.Number), status.Verified)
	require.Equal(t, uint64(a.Number), status.Finalized)
	miss(delegator, b)
	miss(delegator, c)
	got, err := Lookup(ctx, db, delegator, a, keys)
	require.NoError(t, err)
	require.Equal(t, &f.Proof, got)
	status, err = Recover(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(c.Number), status.Finalized)
	db.Close()
	db = nil
	ro, err := OpenReadOnly(ctx, path)
	require.NoError(t, err)
	defer ro.Close()
	for _, h := range []Header{a, b, c} {
		got, err = Lookup(ctx, ro, delegator, h, append(keys, keys[0]))
		require.NoError(t, err)
		require.Equal(t, f.Proof.AccountProof, got.AccountProof)
		require.Equal(t, append(f.Proof.StorageProof, f.Proof.StorageProof[0]), got.StorageProof)
		got, err = Lookup(ctx, ro, delegator, h, nil)
		require.NoError(t, err)
		require.NotNil(t, got.StorageProof)
		require.Empty(t, got.StorageProof)
	}
}

func TestLookupFailsClosed(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	a := f.Header
	b := Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
	require.NoError(t, RepairInventory(ctx, db, b, &f.Proof, f.Slots))
	_, err = Advance(ctx, db, finalityServer(t, b, a, b), 2)
	require.NoError(t, err)
	for _, field := range []string{"hash", "root", "parent"} {
		wrong := a
		switch field {
		case "hash":
			wrong.Hash[0] ^= 1
		case "root":
			wrong.StateRoot[0] ^= 1
		case "parent":
			wrong.ParentHash[0] ^= 1
		}
		p, lookupErr := Lookup(ctx, db, delegator, wrong, nil)
		require.ErrorContains(t, lookupErr, "header conflict")
		require.Nil(t, p)
	}
	keys := []common.Hash{common.HexToHash("0x03e7"), common.HexToHash("0x05")}
	hash := crypto.Keccak256Hash(f.Proof.StorageProof[0].Proof[1])
	p, err := Lookup(ctx, faultDB{RwDB: db, fail: &hash}, delegator, a, keys)
	require.ErrorIs(t, err, errRead)
	require.Nil(t, p)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	p, err = Lookup(canceled, db, delegator, a, keys)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, p)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(nodes, hash[:]) }))
	p, err = Lookup(ctx, db, delegator, a, keys)
	require.ErrorContains(t, err, "missing or corrupt node")
	require.Nil(t, p)
	// Read-only failure must leave the version and its other paths alone.
	p, err = Lookup(ctx, db, delegator, a, nil)
	require.NoError(t, err)
	require.NotNil(t, p)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Put(versions, f.Proof.StorageHash[:], []byte{0}) }))
	p, err = Lookup(ctx, db, delegator, a, nil)
	require.ErrorContains(t, err, "damaged storage version")
	require.Nil(t, p)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(heights, dbutils.EncodeBlockNumber(uint64(a.Number))) }))
	p, err = Lookup(ctx, db, delegator, a, nil)
	require.ErrorContains(t, err, "not archived")
	require.Nil(t, p)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(heights, dbutils.EncodeBlockNumber(uint64(b.Number))) }))
	p, err = Lookup(ctx, db, delegator, b, nil)
	require.ErrorContains(t, err, "checkpoint")
	require.Nil(t, p)
}

func TestLookupWithFallback(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	a := f.Header
	b := Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
	require.NoError(t, RepairInventory(ctx, db, b, &f.Proof, f.Slots))
	keys := []common.Hash{common.HexToHash("0x05"), common.HexToHash("0x03e7")}
	calls := 0
	source := f.Proof
	change := false
	chain := "0x1"
	tip := b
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
			result = chain
		case "eth_getHeaderByNumber":
			switch string(req.Params[0]) {
			case `"finalized"`:
				result = tip
			case strconv.Quote(hexutil.EncodeUint64(uint64(a.Number))):
				result = a
			case strconv.Quote(hexutil.EncodeUint64(uint64(b.Number))):
				result = b
			default:
				t.Errorf("unexpected header selector %s", req.Params[0])
			}
		case "eth_getProof":
			calls++
			want, _ := json.Marshal([]any{delegator, keys, rpc.BlockNumberOrHashWithHash(b.Hash, true)})
			got, _ := json.Marshal(req.Params)
			assert.JSONEq(t, string(want), string(got))
			result = source
			if change {
				b.Hash[0] ^= 1
			}
		default:
			t.Errorf("unexpected method %s", req.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		if encErr := json.NewEncoder(w).Encode(map[string]any{"id": req.ID, "jsonrpc": "2.0", "result": result}); encErr != nil {
			t.Error(encErr)
		}
	}))
	_, err = Advance(ctx, db, client, 1)
	require.NoError(t, err)
	p, local, err := LookupWithFallback(ctx, db, client, uint64(a.Number), keys)
	require.NoError(t, err)
	require.True(t, local)
	require.Equal(t, &f.Proof, p)
	require.Zero(t, calls)
	p, local, err = LookupWithFallback(ctx, db, client, uint64(b.Number), keys)
	require.NoError(t, err)
	require.False(t, local)
	require.Equal(t, &f.Proof, p)
	require.Equal(t, 1, calls)
	fail := func(n uint64, msg string) {
		t.Helper()
		got, _, lookupErr := LookupWithFallback(ctx, db, client, n, keys)
		require.ErrorContains(t, lookupErr, msg)
		require.Nil(t, got)
	}
	a.Hash[0] ^= 1
	fail(uint64(a.Number), "header conflict")
	a = f.Header
	chain = "0x2"
	fail(uint64(b.Number), "mainnet")
	require.Equal(t, 1, calls)
	chain = "0x1"
	source.StorageProof = nil
	fail(uint64(b.Number), "storage proof")
	source = readBootstrapFixture(t).Proof
	source.StorageProof[0].Key = keys[1].Hex()
	fail(uint64(b.Number), "storage proof")
	source = readBootstrapFixture(t).Proof
	source.StorageProof[1].Value = nil
	fail(uint64(b.Number), "storage proof")
	source = readBootstrapFixture(t).Proof
	source.StorageProof[0].Proof[0][0] ^= 1
	fail(uint64(b.Number), "storage proof")
	source = readBootstrapFixture(t).Proof
	source.AccountProof[0][0] ^= 1
	fail(uint64(b.Number), "account proof")
	source = f.Proof
	tip.Hash[0] ^= 1
	fail(uint64(b.Number), "finalized header conflict")
	tip = b
	_, err = Advance(ctx, db, client, 1)
	require.NoError(t, err)
	// Even a locally published row must use the source if the trusted
	// endpoint currently reports an earlier finalized height.
	tip = a
	calls = 0
	p, local, err = LookupWithFallback(ctx, db, client, uint64(b.Number), keys)
	require.NoError(t, err)
	require.False(t, local)
	require.Equal(t, &f.Proof, p)
	require.Equal(t, 1, calls)
	b.ParentHash = common.Hash{}
	fail(uint64(b.Number), "incomplete canonical header")
	require.Equal(t, 1, calls)
	b.ParentHash = a.Hash
	change = true
	fail(uint64(b.Number), "header changed")
}

func TestLookupInvalidRequest(t *testing.T) {
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	client := testClient(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unexpected RPC call") }))
	for _, tc := range []struct {
		ctx   context.Context
		n     uint64
		count int
		msg   string
	}{
		{ctx, launchHeight - 1, 0, "deployed height"},
		{ctx, launchHeight, 65, "64 keys"},
		{canceled, launchHeight, 0, "context canceled"},
	} {
		p, local, err := LookupWithFallback(tc.ctx, nil, client, tc.n, make([]common.Hash, tc.count))
		require.ErrorContains(t, err, tc.msg)
		require.False(t, local)
		require.Nil(t, p)
	}
}
