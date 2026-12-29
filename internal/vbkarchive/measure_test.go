package vbkarchive

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

// Fresh inventory, change, repeated root, deletion and return to the
// original root. The sixth block supplies a finalized successor.
type measureSource struct {
	headers []Header
	proofs  []accounts.AccProofResult
	pages   []storagePage
	failure string
}

func measureEndpoint(t *testing.T, failure string) string {
	t.Helper()
	s := &measureSource{failure: failure}
	parent := common.Hash{9}
	for i, value := range []byte{1, 2, 2, 0, 1, 1} {
		page := storagePage{Storage: make(map[common.Hash]entry)}
		tree := trie.NewInMemoryTrie(nil)
		for k, v := range []byte{7, value} {
			if v == 0 {
				continue
			}
			raw := common.Hash{31: byte(k)}
			hash := crypto.Keccak256Hash(raw[:])
			page.Storage[hash] = entry{Key: &raw, Value: common.Hash{31: v}}
			tree.Update(hash[:], []byte{v})
		}
		root := tree.Hash()
		code := crypto.Keccak256Hash([]byte{1})
		account, err := rlp.EncodeToBytes([]any{uint64(1), []byte{}, root, code})
		require.NoError(t, err)
		leaf, err := rlp.EncodeToBytes([]any{append([]byte{0x20}, crypto.Keccak256(delegator[:])...), account})
		require.NoError(t, err)
		h := Header{Number: hexutil.Uint64(launchHeight + i), Hash: common.Hash{byte(i + 1)}, ParentHash: parent, StateRoot: crypto.Keccak256Hash(leaf)}
		s.headers = append(s.headers, h)
		s.pages = append(s.pages, page)
		s.proofs = append(s.proofs, accounts.AccProofResult{Address: delegator, AccountProof: []hexutil.Bytes{leaf}, Balance: new(hexutil.U256), Nonce: 1, StorageHash: root, CodeHash: code})
		parent = h.Hash
	}
	srv := rpc.NewServer(1, false, false, false, log.New(), 0)
	t.Cleanup(srv.Stop)
	for _, name := range []string{"eth", "debug"} {
		require.NoError(t, srv.RegisterName(name, s))
	}
	http := httptest.NewServer(srv)
	t.Cleanup(http.Close)
	return http.URL
}

func (s *measureSource) ChainId() hexutil.Uint64 { return 1 }
func (s *measureSource) GetHeaderByNumber(tag string) Header {
	if tag == "finalized" {
		return s.headers[5]
	}
	for _, h := range s.headers {
		if hexutil.EncodeUint64(uint64(h.Number)) == tag {
			return h
		}
	}
	return Header{}
}

func (s *measureSource) GetProof(addr common.Address, keys []common.Hash, tag string) *accounts.AccProofResult {
	if addr != delegator || len(keys) != 0 {
		return nil
	}
	for i, h := range s.headers {
		if hexutil.EncodeUint64(uint64(h.Number)) == tag {
			return &s.proofs[i]
		}
	}
	return nil
}

func (s *measureSource) StorageRangeAt(hash common.Hash, index int, addr common.Address, cursor common.Hash, limit int) (storagePage, error) {
	for i, h := range s.headers[1:] {
		if h.Hash == hash && index == 0 && addr == delegator && cursor == (common.Hash{}) && limit == 1024 {
			return s.pages[i], nil
		}
	}
	return storagePage{}, errors.New("unexpected inventory")
}

func (s *measureSource) GetBlockByHash(hash common.Hash, _ bool) any {
	return map[string]any{"hash": hash, "transactions": []common.Hash{{8}}}
}

func (s *measureSource) TraceBlockByHash(hash common.Hash, _ map[string]any) (any, error) {
	key := common.Hash{31: 1}
	side := func(v byte) traceState {
		if v == 0 {
			return traceState{}
		}
		return traceState{delegator: {Storage: map[common.Hash]common.Hash{key: {31: v}}}}
	}
	row := traceRow{Hash: common.Hash{8}, Result: &stateDiff{Pre: side(1), Post: side(2)}}
	if hash == s.headers[3].Hash {
		row.Result = &stateDiff{Pre: side(2), Post: side(0)}
	} else if hash != s.headers[1].Hash {
		return nil, errors.New("unexpected trace")
	}
	switch s.failure {
	case "trace":
		return nil, errors.New("trace unavailable")
	case "short":
		return []any{}, nil
	case "hash":
		row.Hash[0]++
	case "root":
		row.Result.Post = side(3)
	}
	// Omit error on success, matching the Erigon trace response.
	return []any{map[string]any{"txHash": row.Hash, "result": row.Result}}, nil
}

func TestMeasureBackfill(t *testing.T) {
	ctx := t.Context()
	url := measureEndpoint(t, "")
	const first, last = launchHeight, launchHeight + 4
	keys := []common.Hash{{}, {31: 1}, {31: 2}}
	run := func(incremental bool) (Measurement, []accounts.AccProofResult) {
		t.Helper()
		path := t.TempDir()
		db, err := OpenExclusive(ctx, path)
		require.NoError(t, err)
		report, err := Measure(ctx, db, url, first, last, incremental)
		db.Close()
		require.NoError(t, err)
		require.True(t, report.Complete)
		require.Equal(t, uint64(5), report.Covered)
		require.Positive(t, report.Elapsed)
		require.Equal(t, uint64(5), report.After[heights].Entries)
		require.Equal(t, uint64(3), report.After[versions].Entries)
		require.Equal(t, int64(5), report.Methods["eth_getProof"].Calls)
		for _, cost := range report.Methods {
			require.Positive(t, cost.ResponseBytes)
			require.Positive(t, cost.Elapsed)
		}
		if incremental {
			require.Equal(t, int64(2), report.Methods["debug_traceBlockByHash"].Calls)
			require.Equal(t, int64(2), report.Methods["eth_getBlockByHash"].Calls)
			require.Equal(t, int64(2), report.Methods["debug_storageRangeAt"].Calls)
		} else {
			require.NotContains(t, report.Methods, "debug_traceBlockByHash")
			require.Equal(t, int64(3), report.Methods["debug_storageRangeAt"].Calls)
		}
		db, err = OpenExclusive(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		warm, err := Measure(ctx, db, url, first, last, incremental)
		require.NoError(t, err)
		require.Equal(t, report.After, warm.Before)
		require.Equal(t, warm.Before, warm.After)
		require.Equal(t, uint64(5), warm.Covered)
		require.Len(t, warm.Methods, 2)
		require.Equal(t, int64(7), warm.Methods["eth_getHeaderByNumber"].Calls)
		var proofs []accounts.AccProofResult
		for n := uint64(first); n <= last; n++ {
			p, err := Prove(ctx, db, n, keys)
			require.NoError(t, err)
			require.Len(t, p.StorageProof, 3)
			for _, slot := range p.StorageProof {
				require.NoError(t, trie.VerifyStorageProof(p.StorageHash, slot))
			}
			proofs = append(proofs, p)
		}
		return report, proofs
	}
	full, want := run(false)
	inc, got := run(true)
	require.Equal(t, want, got)
	for table, stats := range full.After {
		require.Equal(t, stats.Entries, inc.After[table].Entries)
		require.Equal(t, stats.ValueBytes, inc.After[table].ValueBytes)
	}
}

func TestMeasureInterrupted(t *testing.T) {
	for failure, reason := range map[string]string{"short": "incomplete block trace", "trace": "trace unavailable", "hash": "transaction hash mismatch", "root": "storage root mismatch"} {
		t.Run(failure, func(t *testing.T) {
			ctx, path := t.Context(), t.TempDir()
			url := measureEndpoint(t, failure)
			db, err := OpenExclusive(ctx, path)
			require.NoError(t, err)
			const first, last = launchHeight, launchHeight + 4
			failed, err := Measure(ctx, db, url, first, last, true)
			db.Close()
			require.ErrorContains(t, err, reason)
			require.False(t, failed.Complete)
			require.Equal(t, uint64(1), failed.Covered)
			require.Equal(t, uint64(1), failed.After[heights].Entries)
			require.Equal(t, int64(1), failed.Methods["debug_storageRangeAt"].Calls)
			db, err = OpenExclusive(ctx, path)
			require.NoError(t, err)
			defer db.Close()
			_, err = Prove(ctx, db, first+1, nil)
			require.ErrorContains(t, err, "not archived")
			prefix, err := Prove(ctx, db, first, []common.Hash{{31: 1}})
			require.NoError(t, err)
			resumed, err := Measure(ctx, db, url, first, last, false)
			require.NoError(t, err)
			require.Equal(t, failed.After, resumed.Before)
			require.Equal(t, int64(4), resumed.Methods["eth_getProof"].Calls)
			require.Equal(t, uint64(5), resumed.After[heights].Entries)
			again, err := Prove(ctx, db, first, []common.Hash{{31: 1}})
			require.NoError(t, err)
			require.Equal(t, prefix, again)
		})
	}
}

func TestMeasureBounds(t *testing.T) {
	for _, bounds := range [][2]uint64{{launchHeight - 1, launchHeight}, {launchHeight + 1, launchHeight}, {launchHeight, launchHeight + 512}} {
		_, err := Measure(context.Background(), nil, "", bounds[0], bounds[1], false)
		require.ErrorContains(t, err, "512")
	}
	require.NoError(t, ValidateMeasurement(launchHeight, launchHeight+511))
}

func TestMeasureResponseBytes(t *testing.T) {
	ctx := t.Context()
	db, openErr := OpenExclusive(ctx, t.TempDir())
	require.NoError(t, openErr)
	defer db.Close()
	size := make(chan int, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var msg struct{ ID json.RawMessage }
		if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
			t.Error(err)
			return
		}
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":%s,"result":"0x2"}`, msg.ID)
		size <- len(body)
		w.Header().Set("Content-Encoding", "gzip")
		gz := gzip.NewWriter(w)
		if _, err := gz.Write([]byte(body)); err != nil {
			t.Error(err)
		}
		if err := gz.Close(); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	report, err := Measure(ctx, db, server.URL, launchHeight, launchHeight, false)
	require.ErrorContains(t, err, "expected Ethereum mainnet")
	require.Equal(t, int64(<-size), report.Methods["eth_chainId"].ResponseBytes)
	require.False(t, report.Complete)
}

func TestMeasureCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db, err := OpenExclusive(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cancel()
	}))
	defer server.Close()
	report, err := Measure(ctx, db, server.URL, launchHeight, launchHeight, true)
	require.ErrorIs(t, err, context.Canceled)
	require.NotNil(t, report.Before)
	require.Nil(t, report.After)
	require.False(t, report.Complete)
	require.Zero(t, report.Covered)
	require.Equal(t, int64(1), report.Methods["eth_chainId"].Calls)
}
