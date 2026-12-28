package stagedsync

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/internal/vbkarchive"
)

type pausedArchive struct {
	kv.RwDB
	started chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func (db *pausedArchive) Update(ctx context.Context, f func(kv.RwTx) error) error {
	db.once.Do(func() { close(db.started) })
	select {
	case <-db.resume:
		return db.RwDB.Update(ctx, f)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func checkCaptureWriter(t *testing.T, headers []vbkarchive.Header, captures []*accountCapture) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db, err := vbkarchive.Open(ctx, t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	gate := &pausedArchive{RwDB: db, started: make(chan struct{}), resume: make(chan struct{})}
	w := newCaptureWriter(ctx, gate)
	defer func() { cancel(); _ = w.Close() }()
	w.receive(captures[0], nil)
	select {
	case <-gate.started:
	case <-time.After(5 * time.Second):
		t.Fatal("archive writer did not start")
	}
	for range 16 {
		require.True(t, w.ready(captures[1].number))
		w.receive(captures[1], nil)
	}
	require.False(t, w.ready(captures[2].number))
	require.ErrorContains(t, w.Err(), "queue full")
	close(gate.resume)
	require.ErrorContains(t, w.Close(), "queue full")
	require.False(t, w.ready(captures[2].number))
	last, err := vbkarchive.Advance(ctx, db, captureClient(t, headers), 3)
	require.ErrorIs(t, err, vbkarchive.ErrCaptureGap)
	require.Equal(t, uint64(headers[1].Number), last)

	failed := newCaptureWriter(ctx, db)
	cause := errors.New("observer failed")
	failed.receive(nil, cause)
	require.False(t, failed.ready(captures[2].number))
	require.ErrorIs(t, failed.Close(), cause)

	invalid := newCaptureWriter(ctx, db)
	bad := *captures[2]
	bad.root[0] ^= 1
	invalid.receive(&bad, nil)
	require.Error(t, invalid.Close())

	canceled, stop := context.WithCancel(ctx)
	stalled := &pausedArchive{RwDB: db, started: make(chan struct{}), resume: make(chan struct{})}
	blocked := newCaptureWriter(canceled, stalled)
	blocked.receive(captures[2], nil)
	select {
	case <-stalled.started:
	case <-time.After(5 * time.Second):
		stop()
		t.Fatal("archive writer did not start")
	}
	stop()
	require.ErrorIs(t, blocked.Close(), context.Canceled)
}
