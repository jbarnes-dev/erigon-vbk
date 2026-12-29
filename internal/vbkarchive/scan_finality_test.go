package vbkarchive

import (
	"encoding/json"
	"flag"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
)

func seedRecoveryScan(t *testing.T, db kv.RwDB, s *historicalRPC) {
	t.Helper()
	ctx := t.Context()
	f := readBootstrapFixture(t)
	f.Proof.StorageProof = nil
	require.NoError(t, Enqueue(ctx, db, f.Header, &f.Proof, f.Slots))
	for i := 1; i <= 3; i++ {
		p := s.proof(t, i)
		require.NoError(t, Enqueue(ctx, db, s.Headers[i], &p, nil))
	}
	require.NoError(t, RepairInventory(ctx, db, f.Header, &f.Proof, f.Slots))
	slots := make(map[common.Hash]common.Hash)
	require.NoError(t, s.Inventory.add(slots, common.Hash{}))
	for i := 1; i <= 2; i++ {
		p := s.proof(t, i)
		require.NoError(t, RepairInventory(ctx, db, s.Headers[i], &p, slots))
	}
}

func TestAdvanceScanPins(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	s := readHistoricalRPC(t)
	seedRecoveryScan(t, db, s)
	a, b, c, d := s.Headers[0], s.Headers[1], s.Headers[2], s.Headers[3]
	client := s.client(t)
	_, err = Recover(ctx, db, client, 2)
	require.NoError(t, err)
	before, err := InspectRecovery(ctx, db)
	require.NoError(t, err)
	require.NotNil(t, before.Scan)
	_, err = Advance(ctx, db, finalityServer(t, c, a, b, c), 1)
	require.ErrorContains(t, err, "scan finality regressed")
	other := d
	other.Hash[0] ^= 1
	_, err = Advance(ctx, db, finalityServer(t, other, a, b, c, other), 1)
	require.ErrorContains(t, err, "scan header conflict")
	changed := b
	changed.StateRoot[0] ^= 1
	_, err = Advance(ctx, db, finalityServer(t, d, a, changed, c, d), 1)
	require.ErrorContains(t, err, "scan header conflict")
	child := Header{Number: d.Number + 1, Hash: common.Hash{4}, ParentHash: c.Hash, StateRoot: d.StateRoot}
	_, err = Recover(ctx, db, finalityServer(t, child, a, b, c, d, child), 1)
	require.ErrorContains(t, err, "finalized parent conflict")
	after, err := InspectRecovery(ctx, db)
	require.NoError(t, err)
	require.Equal(t, before, after)
	// A newer anchor on the same chain permits ordinary advancement.
	child.ParentHash = d.Hash
	last, err := Advance(ctx, db, finalityServer(t, child, a, b, c, d, child), 2)
	require.NoError(t, err)
	require.Equal(t, uint64(b.Number), last)
	status, err := InspectRecovery(ctx, db)
	require.NoError(t, err)
	require.Nil(t, status.Scan)
	require.Equal(t, uint64(2), status.Pending)
}

func TestAdvanceScanChanged(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	s := readHistoricalRPC(t)
	seedRecoveryScan(t, db, s)
	client := s.client(t)
	// A scan begins after Advance takes its snapshot and before promotion.
	started := false
	wrapped := faultDB{RwDB: db, afterView: func() {
		if !started {
			started = true
			_, scanErr := Recover(ctx, db, client, 1)
			require.NoError(t, scanErr)
		}
	}}
	_, err = Advance(ctx, wrapped, client, 1)
	require.ErrorContains(t, err, "scan changed")
	status, err := InspectRecovery(ctx, db)
	require.NoError(t, err)
	require.Equal(t, &BootstrapStatus{Verified: launchHeight, Target: launchHeight + 2}, status.Scan)
	require.Equal(t, &s.Headers[0].Hash, status.SavedNextHash)
	require.Zero(t, status.Checkpoint)
	require.Equal(t, uint64(4), status.Pending)
}

func TestAdvanceCheckpointIntegrity(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	s := readHistoricalRPC(t)
	seedRecoveryScan(t, db, s)
	client := s.client(t)
	last, err := Advance(ctx, db, client, 1)
	require.NoError(t, err)
	root := s.Headers[0].StateRoot
	// The next saved block has an independent account and storage root.
	damaged := false
	wrapped := faultDB{RwDB: db, afterView: func() {
		if !damaged {
			damaged = true
			require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(nodes, root[:]) }))
		}
	}}
	for _, archive := range []kv.RwDB{wrapped, db} {
		stopped, err := Advance(ctx, archive, client, 1)
		require.ErrorContains(t, err, "missing or corrupt node")
		require.Equal(t, last, stopped)
	}
	require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
		h, err := checkpoint(tx)
		require.NoError(t, err)
		require.Equal(t, s.Headers[0], h)
		count, err := tx.Count(pending)
		require.Equal(t, uint64(3), count)
		return err
	}))
}

func TestAdvanceMissingLaunchParent(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	f := readBootstrapFixture(t)
	f.Header.ParentHash = common.Hash{}
	require.NoError(t, RepairInventory(ctx, db, f.Header, &f.Proof, f.Slots))
	last, err := Advance(ctx, db, finalityServer(t, f.Header, f.Header), 1)
	require.ErrorContains(t, err, "missing parent")
	require.Zero(t, last)
	status, err := InspectRecovery(ctx, db)
	require.NoError(t, err)
	require.Zero(t, status.Checkpoint)
}

func TestRecoverProcessExit(t *testing.T) {
	ctx := t.Context()
	phases := []string{"cursor", "verified", "cleanup", "published"}
	s := readHistoricalRPC(t)
	if flag.Arg(0) == "vbk-crash-child" {
		require.Equal(t, 3, flag.NArg())
		phase, path := flag.Arg(1), flag.Arg(2)
		require.Contains(t, phases, phase)
		require.NotEmpty(t, path)
		db, err := OpenExclusive(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		_, err = Recover(ctx, crashDB{db, phase}, s.client(t), 1)
		require.NoError(t, err)
		t.Fatal("missed recovery transaction boundary")
	}
	for _, phase := range phases {
		t.Run(phase, func(t *testing.T) {
			path := t.TempDir()
			func() {
				db, err := Open(ctx, path)
				require.NoError(t, err)
				defer db.Close()
				seedRecoveryScan(t, db, s)
				limit := uint64(1)
				if phase == "cleanup" || phase == "published" {
					limit = 2
				}
				_, err = Recover(ctx, db, s.client(t), limit)
				require.NoError(t, err)
			}()
			crashArchiveChild(t, "TestRecoverProcessExit", phase, path)
			func() {
				db, err := OpenExclusive(ctx, path)
				require.NoError(t, err)
				defer db.Close()
				status, err := InspectRecovery(ctx, db)
				require.NoError(t, err)
				if phase == "published" {
					require.Nil(t, status.Scan)
					require.Equal(t, uint64(launchHeight+2), status.Checkpoint)
					require.Equal(t, uint64(1), status.Pending)
				} else {
					require.Zero(t, status.Checkpoint)
					require.Equal(t, uint64(4), status.Pending)
					require.NotNil(t, status.Scan)
					verified := uint64(launchHeight + 1)
					if phase == "cursor" {
						verified--
					}
					require.Equal(t, verified, status.Scan.Verified)
					p, lookupErr := Lookup(ctx, db, delegator, s.Headers[1], nil)
					require.NoError(t, lookupErr)
					require.Nil(t, p)
				}
				progress, err := Recover(ctx, db, s.client(t), 3)
				require.NoError(t, err)
				require.Equal(t, uint64(launchHeight+2), progress.Finalized)
				_, err = Advance(ctx, db, s.client(t), 1)
				require.NoError(t, err)
			}()
			s.verify(t, path)
		})
	}
}

func TestRecoverCheckpointIntegrity(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	s := readHistoricalRPC(t)
	seedRecoveryScan(t, db, s)
	client := s.client(t)
	_, err = Advance(ctx, db, client, 1)
	require.NoError(t, err)
	_, err = Recover(ctx, db, client, 1)
	require.NoError(t, err)
	before, err := InspectRecovery(ctx, db)
	require.NoError(t, err)
	require.NotNil(t, before.Scan)
	require.Greater(t, before.Scan.Verified, before.Checkpoint)
	root := s.Headers[0].StateRoot
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(nodes, root[:]) }))
	_, err = Recover(ctx, db, client, 1)
	require.ErrorContains(t, err, "missing or corrupt node")
	f := readBootstrapFixture(t)
	require.NoError(t, RepairInventory(ctx, db, f.Header, &f.Proof, f.Slots))
	after, err := InspectRecovery(ctx, db)
	require.NoError(t, err)
	require.Equal(t, before, after)
	status, err := Recover(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(launchHeight+2), status.Finalized)
}

func TestScanCursorOverflow(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	s := readHistoricalRPC(t)
	bad := scan{Last: s.Headers[0], Tip: s.Headers[3]}
	bad.Last.Number = math.MaxUint64
	data, err := json.Marshal(bad)
	require.NoError(t, err)
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Put(progress, bootstrapKey, data) }))
	_, err = Advance(ctx, db, s.client(t), 1)
	require.ErrorContains(t, err, "invalid bootstrap cursor")
	_, err = Recover(ctx, db, s.client(t), 1)
	require.ErrorContains(t, err, "invalid bootstrap cursor")
}
