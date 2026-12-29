package jsonrpc

import (
	"context"
	"encoding/json"
	"io"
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
)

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
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	hit, stopHit, err := startArchiveRPC(ctx, 0, archived, keeperArchive(t, pilot, anchor), archiveHTTPStatus{}, log.New())
	require.NoError(t, err)
	defer stopHit()
	miss, stopMiss, err := startArchiveRPC(ctx, 0, native, nil, archiveHTTPStatus{}, log.New())
	require.NoError(t, err)
	defer stopMiss()

	cmd := exec.CommandContext(ctx, "node", "testdata/keeper.cjs", keeper, hit, miss)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.Contains(t, string(output), "Keeper replay passed")
}
