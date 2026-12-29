package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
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

func TestRecoveryStatusCommand(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	var output bytes.Buffer
	run := func(args ...string) error {
		return monitor(ctx, path, "://invalid", append([]string{"recovery-status"}, args...), &output)
	}
	require.ErrorContains(t, run("1"), "takes no arguments")
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	require.Error(t, monitor(short, path, "://invalid", []string{"recovery-status"}, &output))
	_, err := os.Stat(filepath.Join(path, "vbk-mainnet-v1"))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Empty(t, output.String())
	db, err := vbkarchive.Open(ctx, path)
	require.NoError(t, err)
	db.Close()
	require.NoError(t, run())
	require.JSONEq(t, `{"checkpoint":0,"nextHeight":18272987,"pending":0,"pendingFull":false}`, output.String())
}

func TestCatchUpArguments(t *testing.T) {
	path := t.TempDir()
	var output bytes.Buffer
	for _, args := range [][]string{nil, {"0"}, {"4097"}, {"1", "2"}, {"-1"}, {"bad"}} {
		require.ErrorContains(t, catchUp(t.Context(), path, "http://archive.invalid", args, time.Second, &output), "catch-up")
	}
	require.ErrorContains(t, catchUp(t.Context(), path, "http://archive.invalid", []string{"1"}, 0, &output), "timeout")
	files, err := os.ReadDir(path)
	require.NoError(t, err)
	require.Empty(t, files)
	require.Empty(t, output.String())
}

// Replay the launch account at two more heights. The saved launch inventory
// must suffice for the missing middle block even without a debug endpoint.
type catchUpSource struct {
	headers  []vbkarchive.Header
	proof    accounts.AccProofResult
	requests atomic.Int32
}

func (s *catchUpSource) ChainId() hexutil.Uint64 { return 1 }
func (s *catchUpSource) GetHeaderByNumber(tag string) vbkarchive.Header {
	if tag == "finalized" {
		return s.headers[2]
	}
	for _, h := range s.headers {
		if tag == hexutil.EncodeUint64(uint64(h.Number)) {
			return h
		}
	}
	return vbkarchive.Header{}
}

func (s *catchUpSource) GetProof(_ common.Address, _ []common.Hash, tag string) *accounts.AccProofResult {
	s.requests.Add(1)
	if tag != hexutil.EncodeUint64(uint64(s.headers[1].Number)) {
		return nil
	}
	return &s.proof
}

func TestCatchUpCommand(t *testing.T) {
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
		db, err := vbkarchive.Open(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		require.NoError(t, vbkarchive.RepairInventory(ctx, db, a, &f.Proof, f.Slots))
		require.NoError(t, vbkarchive.Enqueue(ctx, db, c, &f.Proof, nil))
	}()
	source := &catchUpSource{headers: []vbkarchive.Header{a, b, c}, proof: f.Proof}
	srv := rpc.NewServer(1, false, false, false, log.New(), 0)
	defer srv.Stop()
	require.NoError(t, srv.RegisterName("eth", source))
	httpServer := httptest.NewServer(srv)
	defer httpServer.Close()
	var output bytes.Buffer
	for range 2 {
		require.NoError(t, catchUp(ctx, path, httpServer.URL, []string{"3"}, 10*time.Second, &output))
	}
	require.Equal(t, "archive checkpoint 18272989\narchive checkpoint 18272989\n", output.String())
	require.Equal(t, int32(1), source.requests.Load())
	db, err := vbkarchive.OpenReadOnly(ctx, path)
	require.NoError(t, err)
	defer db.Close()
	status, err := vbkarchive.InspectRecovery(ctx, db)
	require.NoError(t, err)
	require.Equal(t, uint64(c.Number), status.Checkpoint)
	require.Zero(t, status.Pending)
}

func TestCatchUpExclusive(t *testing.T) {
	if flag.Arg(0) == "catch-up-child" {
		require.Equal(t, 2, flag.NArg())
		var output bytes.Buffer
		err := catchUp(t.Context(), flag.Arg(1), "http://127.0.0.1:0", []string{"1"}, time.Second, &output)
		require.ErrorContains(t, err, "open archive exclusively")
		require.Empty(t, output.String())
		return
	}
	path := t.TempDir()
	db, err := vbkarchive.Open(t.Context(), path)
	require.NoError(t, err)
	defer db.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCatchUpExclusive$", "--", "catch-up-child", path)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
}

func TestMeasureCommand(t *testing.T) {
	ctx, path := t.Context(), t.TempDir()
	var output bytes.Buffer
	for _, args := range [][]string{nil, {"1"}, {"bad", "1"}, {"18272987", "bad"}, {"18272986", "18272987"}, {"18272987", "18273499"}} {
		require.Error(t, measure(ctx, path, "://invalid", args, time.Second, false, &output))
	}
	args := []string{"18272987", "18272988"}
	require.Error(t, measure(ctx, path, "://invalid", args, 0, false, &output))
	files, err := os.ReadDir(path)
	require.NoError(t, err)
	require.Empty(t, files)
	require.Empty(t, output.String())
	// The server has no chain data. A failed run still produces parseable
	// diagnostics and releases the exclusive handle.
	srv := rpc.NewServer(1, false, false, false, log.New(), 0)
	defer srv.Stop()
	server := httptest.NewServer(srv)
	defer server.Close()
	require.Error(t, measure(ctx, path, server.URL, args, 5*time.Second, true, &output))
	var report vbkarchive.Measurement
	require.NoError(t, json.Unmarshal(output.Bytes(), &report))
	require.False(t, report.Complete)
	require.True(t, report.Incremental)
	require.Zero(t, report.Covered)
	require.Equal(t, int64(1), report.Methods["eth_chainId"].Calls)
	require.Equal(t, report.Before, report.After)
	db, err := vbkarchive.OpenExclusive(ctx, path)
	require.NoError(t, err)
	db.Close()
}
