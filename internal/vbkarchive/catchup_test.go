package vbkarchive

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
)

func TestCatchUp(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	f.Proof.StorageProof = nil
	a := f.Header
	b := Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	c := Header{Number: b.Number + 1, Hash: common.Hash{3}, ParentHash: b.Hash, StateRoot: a.StateRoot}
	client := finalityServer(t, c, a, b, c)
	open := func(t *testing.T) kv.RwDB {
		t.Helper()
		db, err := Open(ctx, t.TempDir())
		require.NoError(t, err)
		t.Cleanup(db.Close)
		return db
	}
	t.Run("limits and parent", func(t *testing.T) {
		db := open(t)
		for _, limit := range []uint64{0, 4097} {
			_, err := CatchUp(ctx, db, client, limit)
			require.ErrorContains(t, err, "limit")
		}
		bad := a
		bad.ParentHash = common.Hash{}
		_, err := CatchUp(ctx, db, finalityServer(t, b, bad, b), 1)
		require.ErrorContains(t, err, "missing parent")
		status, err := InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Zero(t, status.Checkpoint)
		require.Nil(t, status.SavedNextHash)
	})
	t.Run("preserve scan", func(t *testing.T) {
		db := open(t)
		require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
		_, err := Bootstrap(ctx, db, client, 1)
		require.NoError(t, err)
		before, err := InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.NotNil(t, before.Scan)
		_, err = CatchUp(ctx, db, client, 1)
		require.ErrorContains(t, err, "scan")
		after, err := InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Equal(t, before, after)
	})
	t.Run("invalid candidate", func(t *testing.T) {
		db := open(t)
		require.NoError(t, Enqueue(ctx, db, a, &f.Proof, nil))
		_, err := CatchUp(ctx, db, client, 1)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrCaptureGap)
		status, err := InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Equal(t, uint64(1), status.Pending)
		require.Zero(t, status.Checkpoint)
		require.Nil(t, status.SavedNextHash)
	})
	t.Run("saved then queued then missing tip", func(t *testing.T) {
		db := open(t)
		require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
		require.NoError(t, Enqueue(ctx, db, b, &f.Proof, nil))
		last, err := CatchUp(ctx, db, client, 3)
		require.ErrorIs(t, err, ErrCaptureGap)
		require.Equal(t, uint64(b.Number), last)
		status, err := InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Zero(t, status.Pending)
		require.Equal(t, last, status.Checkpoint)
		require.NoError(t, Enqueue(ctx, db, c, &f.Proof, nil))
		for range 2 {
			last, err = CatchUp(ctx, db, client, 1)
			require.NoError(t, err)
			require.Equal(t, uint64(c.Number), last)
		}
		require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(versions, f.Proof.StorageHash[:]) }))
		_, err = CatchUp(ctx, db, client, 1)
		require.ErrorContains(t, err, "missing storage inventory")
	})
}
