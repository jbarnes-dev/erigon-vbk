package vbkarchive

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types/accounts"
)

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
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		return tx.Put(nodes, hash[:], []byte{1})
	}))
	_, err = Prove(ctx, db, height, keys)
	require.Error(t, err)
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
		Number:    18272987,
		Hash:      one,
		StateRoot: common.HexToHash("0xb549ffbc6981571d0606883729c62299d488304ee691267694069846f57c323f"),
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
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
			if string(req.Params[0]) == `"0x116d2db"` {
				result = h
			}
		case "eth_getProof":
			result = p
		case "debug_storageRangeAt":
			if string(req.Params[0]) != `"`+next.Hash.Hex()+`"` || string(req.Params[1]) != "0" {
				t.Error("wrong storage anchor")
			}
			result = storagePage{Storage: map[common.Hash]entry{crypto.Keccak256Hash(key[:]): {Key: &key, Value: one}}}
		default:
			t.Errorf("unexpected method %s", req.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result}); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	n := uint64(h.Number)
	require.Error(t, Backfill(ctx, db, server.URL, n, n+1, false))
	require.NoError(t, Backfill(ctx, db, server.URL, n, n, true))
	require.NoError(t, Backfill(ctx, db, server.URL, n, n, true))
	got, err := Prove(ctx, db, n, []common.Hash{key})
	require.NoError(t, err)
	require.Equal(t, "0x1", got.StorageProof[0].Value.String())
}
