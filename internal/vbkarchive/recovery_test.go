package vbkarchive

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
)

func TestInspectRecovery(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	f.Proof.StorageProof = nil
	a := f.Header
	b := Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	c := Header{Number: b.Number + 1, Hash: common.Hash{3}, ParentHash: b.Hash, StateRoot: a.StateRoot}
	d := Header{Number: c.Number + 1, Hash: common.Hash{4}, ParentHash: c.Hash, StateRoot: a.StateRoot}
	path := t.TempDir()
	func() {
		db, err := Open(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		status, err := InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Equal(t, RecoveryStatus{NextHeight: launchHeight}, status)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err = InspectRecovery(canceled, db)
		require.ErrorIs(t, err, context.Canceled)
		for _, h := range []Header{a, b, c} {
			require.NoError(t, RepairInventory(ctx, db, h, &f.Proof, f.Slots))
		}
		client := finalityServer(t, d, a, b, c, d)
		last, err := Advance(ctx, db, client, 1)
		require.NoError(t, err)
		require.Equal(t, uint64(a.Number), last)
		require.NoError(t, Enqueue(ctx, db, d, &f.Proof, nil))
		_, err = Recover(ctx, db, client, 1)
		require.NoError(t, err)
	}()
	func() {
		db, err := OpenReadOnly(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		got, err := InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Equal(t, RecoveryStatus{Checkpoint: launchHeight, NextHeight: launchHeight + 1, SavedNextHash: &b.Hash, Pending: 1, FirstPending: launchHeight + 3, LastPending: launchHeight + 3, Scan: &BootstrapStatus{Target: launchHeight + 2, Verified: launchHeight + 1, Finalized: launchHeight}}, got)
	}()
	db, err := Open(ctx, path)
	require.NoError(t, err)
	defer db.Close()
	status, err := Recover(ctx, db, finalityServer(t, d, a, b, c, d), 1)
	require.NoError(t, err)
	require.Equal(t, uint64(c.Number), status.Finalized)
	got, err := InspectRecovery(ctx, db)
	require.NoError(t, err)
	require.Equal(t, RecoveryStatus{Checkpoint: launchHeight + 2, NextHeight: launchHeight + 3, Pending: 1, FirstPending: launchHeight + 3, LastPending: launchHeight + 3}, got)
}

func TestInspectRecoveryRejectsDamage(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	a := f.Header
	b := Header{Number: a.Number + 1, Hash: common.Hash{2}, ParentHash: a.Hash, StateRoot: a.StateRoot}
	for _, tc := range []struct {
		name   string
		damage func(kv.RwTx) error
		want   string
	}{
		{"queue", func(tx kv.RwTx) error { return tx.Put(pending, []byte{1}, []byte{1}) }, "invalid pending"},
		{"stale", func(tx kv.RwTx) error { return tx.Put(pending, candidateKey(a), []byte{1}) }, "invalid pending"},
		{"node", func(tx kv.RwTx) error { return tx.Delete(nodes, a.StateRoot[:]) }, "checkpoint"},
		{"parent", func(tx kv.RwTx) error {
			bad := b
			bad.ParentHash[0] ^= 1
			data, err := json.Marshal(record{Header: bad})
			if err != nil {
				return err
			}
			return tx.Put(heights, dbutils.EncodeBlockNumber(uint64(b.Number)), data)
		}, "parent conflict"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(ctx, t.TempDir())
			require.NoError(t, err)
			defer db.Close()
			require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
			_, err = Advance(ctx, db, finalityServer(t, a, a), 1)
			require.NoError(t, err)
			require.NoError(t, db.Update(ctx, tc.damage))
			got, err := InspectRecovery(ctx, db)
			require.ErrorContains(t, err, tc.want)
			require.Zero(t, got)
		})
	}
}
