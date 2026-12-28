package jsonrpc

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc"
)

func keeperServer(t *testing.T, api *APIImpl) *rpc.Server {
	t.Helper()
	srv := rpc.NewServer(1, false, false, false, log.New(), 0)
	t.Cleanup(srv.Stop)
	require.NoError(t, srv.RegisterName("eth", api))
	return srv
}

// The pilot is sparse. Simulate publication only in a private copy of a
// stopped, single-height pilot. This does not exercise contiguous bootstrap.
func keeperArchive(t *testing.T, pilot string, header vbkarchive.Header) kv.RoDB {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	const name = "vbk-mainnet-v1"
	require.NoError(t, os.Mkdir(filepath.Join(dir, name), 0o700))
	src, err := os.Open(filepath.Join(pilot, name, "mdbx.dat"))
	require.NoError(t, err)
	defer src.Close()
	dst, err := os.Create(filepath.Join(dir, name, "mdbx.dat"))
	require.NoError(t, err)
	_, err = io.Copy(dst, src)
	closeErr := dst.Close()
	require.NoError(t, err)
	require.NoError(t, closeErr)
	data, err := json.Marshal(header)
	require.NoError(t, err)
	db, err := vbkarchive.Open(ctx, dir)
	require.NoError(t, err)
	err = db.Update(ctx, func(tx kv.RwTx) error {
		return tx.Put("Progress", []byte("finalized"), data)
	})
	db.Close()
	require.NoError(t, err)
	ro, err := vbkarchive.OpenReadOnly(ctx, dir)
	require.NoError(t, err)
	t.Cleanup(ro.Close)
	return ro
}

func TestGetProofKeeper(t *testing.T) {
	keeper, pilot := os.Getenv("VBK_KEEPER_DIR"), os.Getenv("VBK_KEEPER_PILOT")
	if keeper == "" && pilot == "" {
		t.Skip("set VBK_KEEPER_DIR and VBK_KEEPER_PILOT for the offline Keeper integration")
	}
	require.NotEmpty(t, keeper)
	require.NotEmpty(t, pilot)
	var f struct{ Header json.RawMessage }
	data, err := os.ReadFile("testdata/keeper.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &f))
	var h types.Header
	var anchor vbkarchive.Header
	require.NoError(t, json.Unmarshal(f.Header, &h))
	require.NoError(t, json.Unmarshal(f.Header, &anchor))
	require.Equal(t, uint64(18475023), uint64(anchor.Number))
	require.Equal(t, anchor.Hash, types.RlpHash(&h))
	m, _, _ := archiveProofChain(t, &h)
	native := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	archived := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	archived.proofArchive = keeperArchive(t, pilot, anchor)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	// Feed Web3 payloads to the real HTTP handler without opening a listener.
	// Fail only the second proof of the first pair, then serve both from MDBX.
	hit, miss := keeperServer(t, archived), keeperServer(t, native)
	servers := []*rpc.Server{hit, miss, hit, hit}
	cmd := exec.CommandContext(ctx, "node", "testdata/keeper.cjs", keeper)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	requests, err := cmd.StdoutPipe()
	require.NoError(t, err)
	replies, err := cmd.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	defer func() {
		if t.Failed() {
			cancel()
		}
		waitErr := cmd.Wait()
		require.NoError(t, waitErr, "%s", stderr.String())
		require.Contains(t, stderr.String(), "Keeper replay passed")
	}()
	lines := bufio.NewScanner(requests)
	for lines.Scan() {
		require.NotEmpty(t, servers)
		var request struct{ Method string }
		require.NoError(t, json.Unmarshal(lines.Bytes(), &request))
		require.Equal(t, "eth_getProof", request.Method)
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/", bytes.NewReader(lines.Bytes()))
		req.Header.Set("Content-Type", "application/json")
		res := httptest.NewRecorder()
		servers[0].ServeHTTP(res, req)
		servers = servers[1:]
		require.Equal(t, http.StatusOK, res.Code)
		var body json.RawMessage
		require.NoError(t, json.Unmarshal(res.Body.Bytes(), &body))
		require.NoError(t, json.NewEncoder(replies).Encode(body))
	}
	require.NoError(t, lines.Err())
	require.Empty(t, servers)
}
