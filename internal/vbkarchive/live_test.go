package vbkarchive

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
)

// Simulate a writer completing after the gap check and the native RPC
// reads, immediately before the publisher obtains the MDBX write lock.
type arrivingCapture struct {
	kv.RwDB
	enqueue func() error
}

func (d arrivingCapture) Update(ctx context.Context, f func(kv.RwTx) error) error {
	if err := d.enqueue(); err != nil {
		return err
	}
	return d.RwDB.Update(ctx, f)
}

func TestRepairTail(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	s := readHistoricalRPC(t)
	s.seed(t, path)
	client := s.client(t)
	func() {
		db, err := OpenExclusive(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		for _, limit := range []uint64{0, 9} {
			_, err = RepairTail(ctx, db, client, limit)
			require.ErrorContains(t, err, "limit")
		}
		_, err = RepairTail(ctx, interruptedWrite{db}, client, 1)
		require.ErrorIs(t, err, context.Canceled)
		s.checkInterrupted(t, db, "ingest")
		sibling := s.Headers[1]
		sibling.Hash[3] ^= 1
		p := s.proof(t, 1)
		late := arrivingCapture{db, func() error { return Enqueue(ctx, db, sibling, &p, nil) }}
		n, err := RepairTail(ctx, late, client, 1)
		require.NoError(t, err)
		require.Equal(t, uint64(launchHeight+1), n)
		require.ErrorIs(t, Enqueue(ctx, db, sibling, &p, nil), ErrRetiredCapture)
		r, err := InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Equal(t, uint64(1), r.Pending)
		p = s.proof(t, 2)
		late.enqueue = func() error { return Enqueue(ctx, db, s.Headers[2], &p, nil) }
		n, err = RepairTail(ctx, late, client, 1)
		require.ErrorIs(t, err, ErrCaptureGap)
		require.Equal(t, uint64(launchHeight+1), n)
		r, err = InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Nil(t, r.SavedNextHash)
		require.Equal(t, uint64(2), r.Pending)
		_, err = Advance(ctx, db, client, 2)
		require.NoError(t, err)
	}()
	s.verify(t, path)
}
