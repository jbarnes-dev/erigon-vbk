package vbkarchive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type faultDB struct {
	kv.RwDB
	fail      *common.Hash
	afterView func()
}

type faultTx struct {
	kv.Tx
	fail common.Hash
}

var errRead = errors.New("read unavailable")

func (tx faultTx) GetOne(table string, key []byte) ([]byte, error) {
	if table == nodes && bytes.Equal(key, tx.fail[:]) {
		return nil, errRead
	}
	return tx.Tx.GetOne(table, key)
}

func (db faultDB) View(ctx context.Context, f func(kv.Tx) error) error {
	err := db.RwDB.View(ctx, func(tx kv.Tx) error {
		if db.fail != nil {
			tx = faultTx{tx, *db.fail}
		}
		return f(tx)
	})
	if db.afterView != nil {
		db.afterView()
	}
	return err
}

func TestLaunchArchive(t *testing.T) {
	ctx := t.Context()
	var f struct {
		Header Header
		Slots  map[common.Hash]common.Hash
		Proof  accounts.AccProofResult
	}
	raw, readErr := os.ReadFile("testdata/launch.json")
	require.NoError(t, readErr)
	require.NoError(t, json.Unmarshal(raw, &f))
	require.Len(t, f.Slots, 64)
	keys := []common.Hash{common.HexToHash("0x05"), common.HexToHash("0x03e7")}
	height := uint64(f.Header.Number)
	path := t.TempDir()
	db, openErr := Open(ctx, path)
	require.NoError(t, openErr)
	func() {
		defer db.Close()
		p := f.Proof
		p.StorageProof = nil
		require.Error(t, save(ctx, db, f.Header, p, nil))
		batch, err := storageNodes(p.StorageHash, f.Slots)
		require.NoError(t, err)
		bad := f.Header
		bad.StateRoot[0] ^= 1
		require.Error(t, save(ctx, db, bad, p, batch))
		_, err = Prove(ctx, db, height, keys)
		require.Error(t, err)

		require.Error(t, IngestFinalized(ctx, db, f.Header, f.Header, &p, nil))
		require.NoError(t, IngestFinalized(ctx, db, f.Header, f.Header, &p, f.Slots))
		require.NoError(t, save(ctx, db, f.Header, p, nil))
		stats, err := Stats(ctx, db)
		require.NoError(t, err)
		require.EqualValues(t, 1, stats[heights].Entries)
		require.EqualValues(t, 1, stats[versions].Entries)
		require.EqualValues(t, 92, stats[nodes].Entries)
		require.EqualValues(t, 10313, stats[nodes].ValueBytes)
		require.Greater(t, stats[nodes].PageBytes, stats[nodes].ValueBytes)
		bad = f.Header
		bad.Hash[0] ^= 1
		require.Error(t, save(ctx, db, bad, p, nil))
		bad = f.Header
		bad.Number++
		require.Error(t, save(ctx, db, bad, p, nil))
		bad.ParentHash = f.Header.Hash
		require.NoError(t, IngestFinalized(ctx, db, bad, bad, &p, nil))
	}()

	db, openErr = Open(ctx, path)
	require.NoError(t, openErr)
	defer db.Close()
	for _, n := range []uint64{height, height + 1} {
		got, err := Prove(ctx, db, n, keys)
		require.NoError(t, err)
		require.Equal(t, f.Proof, got)
	}
	_, err := Prove(ctx, db, height-1, keys)
	require.Error(t, err)
	hash := crypto.Keccak256Hash(f.Proof.StorageProof[0].Proof[1])
	t.Run("temporary read failure", func(t *testing.T) {
		_, readFailure := Prove(ctx, faultDB{RwDB: db, fail: &hash}, height, keys)
		require.ErrorIs(t, readFailure, errRead)
		require.NoError(t, save(ctx, db, f.Header, f.Proof, nil))
	})
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(nodes, hash[:]) }))
	t.Run("concurrent repair", func(t *testing.T) {
		repairedDB := faultDB{RwDB: db, afterView: func() { require.NoError(t, RepairInventory(ctx, db, f.Header, &f.Proof, f.Slots)) }}
		_, pathErr := Prove(ctx, repairedDB, height, keys)
		require.Error(t, pathErr)
		require.NoError(t, save(ctx, db, f.Header, f.Proof, nil))
	})
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		return tx.Put(nodes, hash[:], []byte{1})
	}))
	_, err = Prove(ctx, db, height, keys)
	require.Error(t, err)
	next := f.Header
	next.Number += 2
	next.ParentHash = f.Header.Hash
	next.Hash = common.Hash{3}
	before, err := Stats(ctx, db)
	require.NoError(t, err)
	require.Error(t, IngestFinalized(ctx, db, next, next, &f.Proof, nil))
	after, err := Stats(ctx, db)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.NoError(t, RepairInventory(ctx, db, f.Header, &f.Proof, f.Slots))
	require.NoError(t, IngestFinalized(ctx, db, next, next, &f.Proof, nil))
	repaired, err := Prove(ctx, db, height+2, keys)
	require.NoError(t, err)
	require.Equal(t, f.Proof, repaired)
}

func TestInventoryPagination(t *testing.T) {
	key := common.HexToHash("0x01")
	hash := crypto.Keccak256Hash(key[:])
	page := storagePage{Storage: map[common.Hash]entry{hash: {Key: &key, Value: key}}}
	slots := make(map[common.Hash]common.Hash)
	require.NoError(t, page.add(slots, key))
	require.Equal(t, key, slots[hash])
	require.Error(t, page.add(slots, key))
	page.NextKey = &key
	require.Error(t, page.add(make(map[common.Hash]common.Hash), key))
	page.NextKey = nil
	page.Storage[hash] = entry{Value: key}
	require.Error(t, page.add(make(map[common.Hash]common.Hash), key))
}

func TestFinalizedBackfill(t *testing.T) {
	ctx := t.Context()
	db, openErr := Open(ctx, t.TempDir())
	require.NoError(t, openErr)
	defer db.Close()

	key := common.HexToHash("0x05")
	one := common.HexToHash("0x01")
	h := Header{
		Number:     18272987,
		Hash:       one,
		ParentHash: common.Hash{9},
		StateRoot:  common.HexToHash("0xb549ffbc6981571d0606883729c62299d488304ee691267694069846f57c323f"),
	}
	next := Header{Number: h.Number + 1, Hash: key, ParentHash: h.Hash, StateRoot: h.StateRoot}
	p := accounts.AccProofResult{
		Address:      delegator,
		Nonce:        1,
		Balance:      new(hexutil.U256),
		CodeHash:     crypto.Keccak256Hash([]byte("abc")),
		StorageHash:  common.HexToHash("0x8a05f1ef824e671c83a73bb7cbf2577bdba80b294217a16e33ae70035f5590ac"),
		AccountProof: []hexutil.Bytes{hexutil.FromHex("0xf86aa12061fe1c0f84651290fd04e3a9129fcd1b537c36295b66b576b50bfb0f833d8993b846f8440180a08a05f1ef824e671c83a73bb7cbf2577bdba80b294217a16e33ae70035f5590aca04e03657aea45a94fc7d47ba826c8d667c0d1e6e33a64a036ec44f58fa12d6c45")},
	}
	var drift string
	var proofRead bool
	tagged := next
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage
			Method string
			Params []json.RawMessage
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
			result = next
			if string(req.Params[0]) == `"finalized"` {
				result = tagged
			}
			if string(req.Params[0]) == `"0x116d2db"` {
				result = h
				if proofRead && drift == "header" {
					changed := h
					changed.Hash[0] ^= 1
					result = changed
				}
			} else if proofRead && drift == "successor" {
				changed := next
				changed.Hash[0] ^= 1
				result = changed
			}
		case "eth_getProof":
			proofRead = true
			result = p
			if drift == "proof" {
				bad := p
				bad.Nonce++
				result = bad
			}
		case "debug_storageRangeAt":
			if drift == "successor" || drift == "proof" {
				t.Error("unexpected inventory request")
			}
			if string(req.Params[0]) != `"`+next.Hash.Hex()+`"` || string(req.Params[1]) != "0" {
				t.Error("wrong storage anchor")
			}
			result = storagePage{Storage: map[common.Hash]entry{crypto.Keccak256Hash(key[:]): {Key: &key, Value: one}}}
			if drift == "inventory" {
				result = storagePage{Storage: map[common.Hash]entry{}}
			}
		default:
			t.Errorf("unexpected method %s", req.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result}); err != nil {
			t.Error(err)
		}
	}))
	n := uint64(h.Number)
	for _, tc := range []struct{ mode, reason string }{{"successor", "finalized successor changed"}, {"header", "header changed during capture"}, {"proof", "backfill height"}, {"inventory", "backfill height"}} {
		drift, proofRead = tc.mode, false
		last, err := CatchUp(ctx, db, c, 1)
		require.ErrorContains(t, err, tc.reason)
		require.True(t, proofRead)
		require.Zero(t, last)
		status, err := InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Zero(t, status.Checkpoint)
		require.Nil(t, status.SavedNextHash)
	}
	drift, proofRead = "successor", false
	require.ErrorContains(t, backfill(ctx, db, c, n, n, false), "finalized successor changed")
	drift, proofRead = "", false
	tagged.ParentHash[0] ^= 1
	next = tagged
	require.ErrorContains(t, backfill(ctx, db, c, n, n, false), "finalized parent mismatch")
	next.ParentHash = h.Hash
	tagged = next
	require.Error(t, backfill(ctx, db, c, n, n+1, false))
	tagged.Hash = common.Hash{}
	require.ErrorContains(t, backfill(ctx, db, c, n, n, false), "unavailable finalized header")
	tagged.Hash = common.Hash{7}
	require.ErrorContains(t, backfill(ctx, db, c, n, n, false), "finalized header conflict")
	_, missingErr := Prove(ctx, db, n, nil)
	require.ErrorContains(t, missingErr, "not archived")
	tagged = next
	require.NoError(t, backfill(ctx, db, c, n, n, true))
	require.NoError(t, backfill(ctx, db, c, n, n, true))
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(nodes, h.StateRoot[:]) }))
	require.NoError(t, backfill(ctx, db, c, n, n, true))
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(nodes, p.StorageHash[:]) }))
	require.NoError(t, backfill(ctx, db, c, n, n, true))
	got, err := Prove(ctx, db, n, []common.Hash{key})
	require.NoError(t, err)
	require.Equal(t, "0x1", got.StorageProof[0].Value.String())
}
