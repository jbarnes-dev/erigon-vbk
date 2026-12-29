package vbkarchive

import (
	"encoding/json"
	"net/http"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

// Recorded from etherone at mainnet blocks 18272987..18272990. Only
// finality is simulated. Storage at index zero of the third block gives
// the post-state of the second, where the delegator storage root changes.
type historicalRPC struct {
	Headers   []Header
	Proofs    []json.RawMessage
	Inventory storagePage
	requests  []uint64
	pages     int
	fail      uint64
}

func readHistoricalRPC(t *testing.T) *historicalRPC {
	t.Helper()
	raw, err := os.ReadFile("testdata/launch_successors.json")
	require.NoError(t, err)
	var s historicalRPC
	require.NoError(t, json.Unmarshal(raw, &s))
	require.Len(t, s.Headers, 4)
	require.Len(t, s.Proofs, 3)
	require.Equal(t, readBootstrapFixture(t).Header, s.Headers[0])
	for i, h := range s.Headers[1:] {
		require.Equal(t, s.Headers[i].Hash, h.ParentHash)
		require.Equal(t, uint64(launchHeight+1+i), uint64(h.Number))
	}
	return &s
}

func (s *historicalRPC) proof(t *testing.T, i int) accounts.AccProofResult {
	t.Helper()
	var p accounts.AccProofResult
	require.NoError(t, json.Unmarshal(s.Proofs[i-1], &p))
	p.StorageProof = nil
	return p
}

func (s *historicalRPC) client(t *testing.T) *rpc.Client {
	t.Helper()
	return testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage
			Method string
			Params []json.RawMessage
		}
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		var result any
		switch req.Method {
		case "eth_chainId":
			result = "0x1"
		case "eth_getHeaderByNumber":
			if !assert.Len(t, req.Params, 1) {
				return
			}
			var tag string
			assert.NoError(t, json.Unmarshal(req.Params[0], &tag))
			if tag == "finalized" {
				result = s.Headers[3]
			} else {
				n, err := hexutil.DecodeUint64(tag)
				assert.NoError(t, err)
				if n < launchHeight || n > launchHeight+3 {
					t.Errorf("unexpected header %d", n)
					return
				}
				result = s.Headers[n-launchHeight]
			}
		case "eth_getProof":
			if !assert.Len(t, req.Params, 3) {
				return
			}
			var addr common.Address
			var keys []common.Hash
			var number hexutil.Uint64
			assert.NoError(t, json.Unmarshal(req.Params[0], &addr))
			assert.Equal(t, delegator, addr)
			assert.NoError(t, json.Unmarshal(req.Params[1], &keys))
			assert.NoError(t, json.Unmarshal(req.Params[2], &number))
			n := uint64(number)
			if n <= launchHeight || n > launchHeight+3 {
				t.Errorf("unexpected proof %d", n)
				return
			}
			if len(keys) == 0 {
				s.requests = append(s.requests, n)
				var p accounts.AccProofResult
				assert.NoError(t, json.Unmarshal(s.Proofs[n-launchHeight-1], &p))
				p.StorageProof = nil
				if n == s.fail {
					p.Nonce++
				}
				result = p
			} else {
				assert.Equal(t, historicalKeys(), keys)
				result = s.Proofs[n-launchHeight-1]
			}
		case "debug_storageRangeAt":
			s.pages++
			want, err := json.Marshal([]any{s.Headers[2].Hash, 0, delegator, common.Hash{}, 1024})
			assert.NoError(t, err)
			got, err := json.Marshal(req.Params)
			assert.NoError(t, err)
			assert.JSONEq(t, string(want), string(got))
			result = s.Inventory
		default:
			t.Errorf("unexpected RPC %s", req.Method)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result}))
	}))
}

func historicalKeys() []common.Hash { return []common.Hash{{31: 5}, {30: 3, 31: 231}} }

func (s *historicalRPC) seed(t *testing.T, path string) {
	t.Helper()
	ctx := t.Context()
	f := readBootstrapFixture(t)
	f.Proof.StorageProof = nil
	require.NotEqual(t, f.Proof.StorageHash, s.proof(t, 1).StorageHash)
	db, err := Open(ctx, path)
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, Enqueue(ctx, db, f.Header, &f.Proof, f.Slots))
	last, err := Advance(ctx, db, s.client(t), 1)
	require.NoError(t, err)
	require.Equal(t, uint64(launchHeight), last)
	orphan := s.Headers[1]
	orphan.Hash[0] ^= 1
	p := s.proof(t, 1)
	require.NoError(t, Enqueue(ctx, db, orphan, &p, nil))
	tip := s.proof(t, 3)
	require.NoError(t, Enqueue(ctx, db, s.Headers[3], &tip, nil))
}

func (s *historicalRPC) verify(t *testing.T, path string) {
	t.Helper()
	ctx := t.Context()
	db, err := OpenReadOnly(ctx, path)
	require.NoError(t, err)
	defer db.Close()
	client := s.client(t)
	status, err := Health(ctx, db, client, 0)
	require.NoError(t, err)
	require.Zero(t, status.Pending)
	require.Equal(t, uint64(launchHeight+3), status.Checkpoint)
	require.NoError(t, Shadow(ctx, db, client, launchHeight+1, launchHeight+3, historicalKeys()))
	for _, h := range s.Headers[1:] {
		p, err := Lookup(ctx, db, delegator, h, historicalKeys())
		require.NoError(t, err)
		require.NotNil(t, p)
		require.Len(t, p.StorageProof, 2)
	}
}

func TestCatchUpHistorical(t *testing.T) {
	ctx, path := t.Context(), t.TempDir()
	s := readHistoricalRPC(t)
	s.seed(t, path)
	s.fail = launchHeight + 2
	func() {
		db, err := OpenExclusive(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		last, err := CatchUp(ctx, db, s.client(t), 3)
		require.ErrorContains(t, err, "backfill height 18272989")
		require.Equal(t, uint64(launchHeight+1), last)
		require.Equal(t, []uint64{launchHeight + 1, launchHeight + 2}, s.requests)
		require.Equal(t, 1, s.pages)
	}()
	s = readHistoricalRPC(t)
	func() {
		db, err := OpenExclusive(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		status, err := InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Equal(t, uint64(launchHeight+1), status.Checkpoint)
		require.Nil(t, status.SavedNextHash)
		require.Equal(t, uint64(1), status.Pending)
		for range 2 {
			last, err := CatchUp(ctx, db, s.client(t), 2)
			require.NoError(t, err)
			require.Equal(t, uint64(launchHeight+3), last)
		}
		require.Equal(t, []uint64{launchHeight + 2}, s.requests)
		require.Zero(t, s.pages)
	}()
	s.verify(t, path)
}

func (s *historicalRPC) checkInterrupted(t *testing.T, db kv.RwDB, phase string) {
	t.Helper()
	ctx := t.Context()
	h := s.Headers[1]
	status, err := InspectRecovery(ctx, db)
	require.NoError(t, err)
	want, pending := uint64(launchHeight), uint64(2)
	if phase == "published" {
		want++
		pending--
	}
	require.Equal(t, want, status.Checkpoint)
	require.Equal(t, pending, status.Pending)
	if phase == "cleanup" {
		require.Equal(t, &h.Hash, status.SavedNextHash)
	} else {
		require.Nil(t, status.SavedNextHash)
	}
	got, err := Lookup(ctx, db, delegator, h, historicalKeys())
	require.NoError(t, err)
	require.Equal(t, phase == "published", got != nil)
	root := s.proof(t, 1).StorageHash
	require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
		known, err := knownVersion(tx, root)
		require.NoError(t, err)
		require.Equal(t, phase != "ingest", known)
		for _, key := range []common.Hash{root, h.StateRoot} {
			found, err := tx.Has(nodes, key[:])
			require.NoError(t, err)
			require.Equal(t, phase != "ingest", found)
		}
		return nil
	}))
}
