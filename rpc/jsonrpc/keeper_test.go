package jsonrpc

import (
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

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc"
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

type keeperPilotStatus struct{ checkpoint uint64 }

func (p keeperPilotStatus) Status() map[string]any {
	return map[string]any{"checkpoint": p.checkpoint, "state": "ok", "lastPollUnix": time.Now().Unix(), "pendingFull": false, "writerFailed": false}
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
	hit, stopHit, err := startArchiveRPC(ctx, 0, archived, keeperArchive(t, pilot, anchor), keeperPilotStatus{uint64(anchor.Number)}, log.New())
	require.NoError(t, err)
	defer stopHit()
	miss, stopMiss, err := startArchiveRPC(ctx, 0, native, nil, archiveHTTPStatus{}, log.New())
	require.NoError(t, err)
	defer stopMiss()

	dropped := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic(http.ErrAbortHandler)
	}))
	defer dropped.Close()

	cmd := exec.CommandContext(ctx, "node", "testdata/keeper.cjs", keeper, hit, miss, dropped.URL)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	require.Contains(t, string(output), "Keeper replay passed")
	if url := os.Getenv("VBK_SHADOW_REFERENCE"); url != "" {
		t.Run("native_reference", func(t *testing.T) {
			reference, e := rpc.DialHTTPWithClient(url, &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, log.New())
			require.NoError(t, e)
			defer reference.Close()
			endpoint, e := rpc.DialHTTP(hit, log.New())
			require.NoError(t, e)
			defer endpoint.Close()
			keys := []common.Hash{common.HexToHash("0x642a1098edf9313f44ed951c8179b375c1005f10c6dd407564f5555a8719ed09"), common.HexToHash("0x6a711c282d4e86c0baa22902fef072bbdbefc14dbc561c3514748deb19940406")}
			report, e := vbkarchive.LiveShadow(ctx, reference, endpoint, 0, keys)
			require.NoError(t, e)
			require.Equal(t, anchor.Hash, report.Hash)
			require.Equal(t, []string{"0xef4071334c5966826b77556e89e7693a35d882ede767bc82536618496e95b177", "0x5f84c7779bf484f542a3cdcc182c485352ffcf6230b9c6996a57d646a3139465"}, report.Values)
		})
	}
}
