package vbkarchive

import (
	"flag"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/rpc"
)

func syncFixtureClient(t *testing.T, failure string) *rpc.Client {
	t.Helper()
	client, err := rpc.DialHTTP(measureEndpoint(t, failure), log.New())
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client
}

func TestSyncBatch(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	client := syncFixtureClient(t, "")
	func() {
		db, err := OpenExclusive(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		for _, limit := range []uint64{0, 4097} {
			_, err = SyncBatch(ctx, db, client, limit, true)
			require.Error(t, err)
		}
		_, err = SyncBatch(ctx, db, syncFixtureClient(t, "trace"), 3, true)
		require.ErrorContains(t, err, "sync height 18272988")
		before, err := InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Nil(t, before.Scan)
		require.NotNil(t, before.SavedNextHash)
		require.Zero(t, before.Checkpoint)
		status, err := SyncBatch(ctx, db, client, 2, true)
		require.NoError(t, err)
		require.Equal(t, BootstrapStatus{Target: launchHeight + 4, Verified: launchHeight + 1}, status)
		// A failed deletion trace must preserve the durable scan cursor.
		_, err = SyncBatch(ctx, db, syncFixtureClient(t, "short"), 3, true)
		require.ErrorContains(t, err, "sync height 18272990")
		after, err := InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Equal(t, &status, after.Scan)
		require.Zero(t, after.Checkpoint)
	}()
	db, err := OpenExclusive(ctx, path)
	require.NoError(t, err)
	defer db.Close()
	for range 2 {
		status, e := SyncBatch(ctx, db, client, 3, false)
		require.NoError(t, e)
		require.Equal(t, BootstrapStatus{Target: launchHeight + 4, Verified: launchHeight + 4, Finalized: launchHeight + 4}, status)
	}
	for i := uint64(launchHeight); i <= launchHeight+4; i++ {
		h, e := getHeader(ctx, client, i)
		require.NoError(t, e)
		p, e := Lookup(ctx, db, delegator, h, []common.Hash{{31: 1}})
		require.NoError(t, e)
		require.NotNil(t, p)
		require.Equal(t, []uint64{1, 2, 2, 0, 1}[i-launchHeight], p.StorageProof[0].Value.ToInt().Uint64())
	}
}

func TestSyncRejectsPending(t *testing.T) {
	ctx := t.Context()
	db, err := OpenExclusive(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	f := readBootstrapFixture(t)
	f.Proof.StorageProof = nil
	require.NoError(t, Enqueue(ctx, db, f.Header, &f.Proof, f.Slots))
	_, err = SyncBatch(ctx, db, nil, 1, true)
	require.ErrorContains(t, err, "empty pending")
}

func TestSyncProcessExit(t *testing.T) {
	ctx := t.Context()
	client := syncFixtureClient(t, "")
	phases := []string{"ingest", "cursor", "verified", "cleanup", "published"}
	if flag.Arg(0) == "vbk-crash-child" {
		require.Equal(t, 3, flag.NArg())
		phase, path := flag.Arg(1), flag.Arg(2)
		require.Contains(t, phases, phase)
		db, err := OpenExclusive(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		limit := uint64(2)
		if phase == "cleanup" || phase == "published" {
			limit = 5
		}
		_, err = SyncBatch(ctx, crashDB{db, phase}, client, limit, true)
		require.NoError(t, err)
		t.Fatal("missing sync transaction boundary")
	}
	for _, phase := range phases {
		t.Run(phase, func(t *testing.T) {
			path := t.TempDir()
			crashArchiveChild(t, "TestSyncProcessExit", phase, path)
			db, err := OpenExclusive(ctx, path)
			require.NoError(t, err)
			defer db.Close()
			r, err := InspectRecovery(ctx, db)
			require.NoError(t, err)
			require.Equal(t, phase == "published", r.Checkpoint != 0)
			require.Equal(t, phase == "verified", r.Scan != nil)
			require.Equal(t, phase != "ingest" && phase != "published", r.SavedNextHash != nil)
			status, err := SyncBatch(ctx, db, client, 5, true)
			require.NoError(t, err)
			require.Equal(t, uint64(launchHeight+4), status.Finalized)
		})
	}
}
