package vbkarchive

import (
	"encoding/json"
	"net/http"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
)

func TestIncrementalStorage(t *testing.T) {
	var cases []struct {
		Before  common.Hash
		After   common.Hash
		Paths   []hexutil.Bytes
		Changes map[common.Hash]hexutil.Bytes
		Added   []common.Hash
	}
	data, err := os.ReadFile("../../execution/commitment/trie/testdata/vbk_updates.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &cases))
	require.Len(t, cases, 2)
	ctx := t.Context()
	db, openErr := Open(ctx, t.TempDir())
	require.NoError(t, openErr)
	defer db.Close()
	for _, tc := range cases {
		old := make(map[common.Hash][]byte)
		for _, node := range tc.Paths {
			old[crypto.Keccak256Hash(node)] = node
		}
		read := func(hash []byte) ([]byte, error) {
			return old[common.BytesToHash(hash)], nil
		}
		updates := make(map[common.Hash]common.Hash)
		for hash, value := range tc.Changes {
			updates[hash] = common.BytesToHash(value)
		}
		batch, err := applyUpdates(read, tc.Before, tc.After, updates)
		require.NoError(t, err)
		require.Len(t, batch, len(tc.Added))
		// Valid update paths alone cannot establish that untouched branches are healthy.
		require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
			for hash, node := range old {
				if putErr := tx.Put(nodes, hash[:], node); putErr != nil {
					return putErr
				}
			}
			return tx.Put(versions, tc.Before[:], []byte{0})
		}))
		_, batchErr := updateBatch(ctx, db, tc.Before, tc.After, updates)
		require.ErrorContains(t, batchErr, "damaged storage version")
		for _, hash := range tc.Added {
			require.Equal(t, hash, crypto.Keccak256Hash(batch[hash]))
		}
		_, err = applyUpdates(read, tc.Before, tc.Before, updates)
		require.Error(t, err)
		delete(old, tc.Before)
		_, err = applyUpdates(read, tc.Before, tc.After, updates)
		require.Error(t, err)
	}
}

func TestNetWrites(t *testing.T) {
	key := common.HexToHash("0x05")
	one := common.HexToHash("0x01")
	two := common.HexToHash("0x02")
	side := func(value common.Hash) traceState {
		return traceState{delegator: {Storage: map[common.Hash]common.Hash{key: value}}}
	}
	rows := []traceRow{
		{Result: &stateDiff{Pre: traceState{}, Post: side(one)}},
		{Result: &stateDiff{Pre: side(one), Post: side(two)}},
	}
	writes, err := netWrites(rows)
	require.NoError(t, err)
	require.Equal(t, map[common.Hash]common.Hash{crypto.Keccak256Hash(key[:]): two}, writes)
	rows[1].Result.Post = traceState{}
	writes, err = netWrites(rows)
	require.NoError(t, err)
	require.Empty(t, writes)
	require.False(t, hasDeletion(writes))
	writes, err = netWrites(rows[1:])
	require.NoError(t, err)
	require.Equal(t, map[common.Hash]common.Hash{crypto.Keccak256Hash(key[:]): {}}, writes)
	require.True(t, hasDeletion(writes))
	rows[1].Result.Pre = side(two)
	_, err = netWrites(rows)
	require.Error(t, err)
	_, err = netWrites([]traceRow{{}})
	require.Error(t, err)
}

func TestTraceWrites(t *testing.T) {
	key := common.HexToHash("0x05")
	value := common.HexToHash("0x01")
	h := Header{Hash: key}
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage
			Method string
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		var result any
		switch req.Method {
		case "eth_getBlockByHash":
			result = map[string]any{"hash": h.Hash, "transactions": []common.Hash{value}}
		case "debug_traceBlockByHash":
			storage := map[string]string{key.Hex(): value.Hex()}
			post := map[string]any{delegator.Hex(): map[string]any{"storage": storage}}
			diff := map[string]any{"pre": map[string]any{}, "post": post}
			result = []any{map[string]any{"txHash": value, "result": diff}}
		default:
			t.Errorf("unexpected method %s", req.Method)
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result}); err != nil {
			t.Error(err)
		}
	}))
	writes, err := traceWrites(t.Context(), c, h)
	require.NoError(t, err)
	require.Equal(t, map[common.Hash]common.Hash{crypto.Keccak256Hash(key[:]): value}, writes)
}

func TestEmptyBlockTrace(t *testing.T) {
	h := Header{Hash: common.Hash{1}}
	for _, tc := range []struct {
		name  string
		rows  any
		valid bool
	}{{"missing", nil, false}, {"empty", []traceRow{}, true}} {
		t.Run(tc.name, func(t *testing.T) {
			client := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					ID     json.RawMessage
					Method string
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
					return
				}
				result := tc.rows
				if req.Method == "eth_getBlockByHash" {
					result = map[string]any{"hash": h.Hash, "transactions": []common.Hash{}}
				}
				w.Header().Set("Content-Type", "application/json")
				if err := json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result}); err != nil {
					t.Error(err)
				}
			}))
			writes, err := traceWrites(t.Context(), client, h)
			if tc.valid {
				require.NoError(t, err)
				require.Empty(t, writes)
			} else {
				require.Error(t, err)
			}
		})
	}
}
