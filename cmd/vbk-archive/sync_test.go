package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc"
)

func TestSyncArgs(t *testing.T) {
	dir := t.TempDir()
	var output bytes.Buffer
	opts := syncOptions{timeout: time.Minute, reserve: 1}
	for _, args := range [][]string{nil, {"0"}, {"4097"}, {"1", "0"}, {"1", "-2"}, {"a"}, {"1", "1", "2"}} {
		require.Error(t, syncArchive(t.Context(), dir, "", args, opts, &output))
	}
	for _, bad := range []syncOptions{{timeout: time.Minute, reserve: 1, retries: 6}, {timeout: time.Minute, reserve: 1, retries: -1}, {timeout: time.Second}, {reserve: 1}, {timeout: time.Second, reserve: 1, pause: -time.Second}, {timeout: time.Minute, reserve: math.MaxUint64}} {
		require.Error(t, syncArchive(t.Context(), dir, "", []string{"1"}, bad, &output))
	}
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries)
	require.Empty(t, output.String())
}

type syncSource struct {
	*catchUpSource
	drift atomic.Bool
}

func (s *syncSource) GetHeaderByNumber(tag string) vbkarchive.Header {
	h := s.catchUpSource.GetHeaderByNumber(tag)
	if s.drift.Load() && s.requests.Load() > 0 && tag == hexutil.EncodeUint64(uint64(s.headers[2].Number)) {
		h.Hash[0] ^= 1
	}
	return h
}

func (s *syncSource) Syncing() bool { return false }

func TestSyncCommand(t *testing.T) {
	ctx, path := t.Context(), t.TempDir()
	var f struct {
		Header vbkarchive.Header
		Proof  accounts.AccProofResult
		Slots  map[common.Hash]common.Hash
	}
	raw, err := os.ReadFile("../../internal/vbkarchive/testdata/launch.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &f))
	f.Proof.StorageProof = nil
	a := f.Header
	b := vbkarchive.Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	c := vbkarchive.Header{Number: b.Number + 1, Hash: common.Hash{3}, ParentHash: b.Hash, StateRoot: a.StateRoot}
	func() {
		db, e := vbkarchive.Open(ctx, path)
		require.NoError(t, e)
		defer db.Close()
		require.NoError(t, vbkarchive.RepairInventory(ctx, db, a, &f.Proof, f.Slots))
	}()
	source := &syncSource{catchUpSource: &catchUpSource{headers: []vbkarchive.Header{a, b, c}, proof: f.Proof}}
	srv := rpc.NewServer(1, false, false, false, log.New(), 0)
	defer srv.Stop()
	require.NoError(t, srv.RegisterName("eth", source))
	var guards, failures atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, readErr := io.ReadAll(r.Body)
		if readErr != nil {
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		var req struct{ Method string }
		if json.Unmarshal(body, &req) != nil {
			return
		}
		if req.Method == "eth_syncing" {
			guards.Add(1)
		}
		// On resume, interrupt the first header read after the source guard.
		if req.Method == "eth_getHeaderByNumber" && !source.drift.Load() && source.requests.Load() > 0 && failures.CompareAndSwap(0, 1) {
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		srv.ServeHTTP(w, r)
	}))
	defer server.Close()
	opts := syncOptions{timeout: time.Minute, reserve: 1, retries: 1}
	var output bytes.Buffer
	source.drift.Store(true)
	require.ErrorContains(t, syncArchive(ctx, path, server.URL, []string{"2"}, opts, &output), "finalized successor changed")
	require.Empty(t, output.String())
	require.Equal(t, int32(1), guards.Load())
	func() {
		db, e := vbkarchive.OpenReadOnly(ctx, path)
		require.NoError(t, e)
		defer db.Close()
		r, e := vbkarchive.InspectRecovery(ctx, db)
		require.NoError(t, e)
		require.Zero(t, r.Checkpoint)
		require.Nil(t, r.Scan)
	}()
	source.drift.Store(false)
	require.NoError(t, syncArchive(ctx, path, server.URL, []string{"1", "3"}, opts, &output))
	require.Equal(t, int32(1), source.requests.Load())
	require.Equal(t, int32(4), guards.Load())
	dec := json.NewDecoder(&output)
	for _, complete := range []bool{false, true} {
		var p syncProgress
		require.NoError(t, dec.Decode(&p))
		require.Equal(t, complete, p.Complete)
		require.Equal(t, uint64(b.Number), p.Target)
		require.Equal(t, complete, p.Finalized == p.Target)
		require.Positive(t, p.FreeBefore)
	}
	require.False(t, dec.More())
}

func TestSyncSourceGuard(t *testing.T) {
	opts := syncOptions{timeout: time.Minute, reserve: 1}
	for _, reply := range []string{"null", "true", "{}", `{"startingBlock":"0x0","currentBlock":"0x1","highestBlock":"0x2"}`} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req struct{ ID json.RawMessage }
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": json.RawMessage(reply)})
		}))
		var output bytes.Buffer
		err := syncArchive(t.Context(), t.TempDir(), server.URL, []string{"1"}, opts, &output)
		server.Close()
		require.ErrorContains(t, err, "eth_syncing")
		if reply == "true" || len(reply) > 4 {
			require.ErrorIs(t, err, errSourceSyncing)
		} else {
			require.Empty(t, transientSource(err))
		}
		require.Empty(t, output.String())
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { time.Sleep(250 * time.Millisecond) }))
	defer server.Close()
	opts.timeout = 100 * time.Millisecond
	var output bytes.Buffer
	err := syncArchive(t.Context(), t.TempDir(), server.URL, []string{"1"}, opts, &output)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
