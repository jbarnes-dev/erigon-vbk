package stagedsync

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc"
)

// Pause the next writer before opening its transaction. The poll is free
// to save its canonical block and complete checkpoint cleanup meanwhile.
type lateCaptureDB struct {
	kv.RwDB
	hold    chan struct{}
	started chan struct{}
	resume  chan struct{}
}

func (db *lateCaptureDB) Update(ctx context.Context, fn func(kv.RwTx) error) error {
	select {
	case <-db.hold:
		close(db.started)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-db.resume:
		}
	default:
	}
	return db.RwDB.Update(ctx, fn)
}

func TestCaptureLateSibling(t *testing.T) {
	for _, v := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(v.name, func(t *testing.T) {
			setAheadFlags(t, false)
			t.Cleanup(statecfg.SetCommitmentV3(v.v3))
			testCaptureLateSibling(t)
		})
	}
}

func testCaptureLateSibling(t *testing.T) {
	target := vbkarchive.CaptureTarget()
	fx, a, b := captureReorgBranches(t, target)
	old, chain := relinkCaptureBlocks(fx, a), relinkCaptureBlocks(fx, b)
	var records []*accountCapture
	sink := &accountObserver{address: target, receive: func(c *accountCapture, err error) {
		require.NoError(t, err)
		records = append(records, c)
	}}
	for _, blocks := range [][]*types.Block{a, b} {
		verdict, err := fx.execBlocks(t, blocks, fromBlockStart, stages.ModeApplyingBlocks, sink)
		require.NoError(t, err)
		require.Nil(t, verdict)
	}
	require.Len(t, records, 12)
	winning := records[6:]
	path := t.TempDir()
	source := &stalledFinality{captureChain: chain, started: make(chan struct{}), resume: make(chan struct{})}
	server := rpc.NewServer(1, false, false, false, log.New(), 0)
	defer server.Stop()
	require.NoError(t, server.RegisterName("eth", source))
	client := rpc.DialInProc(server, log.New())
	defer client.Close()
	func() {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		archive, err := vbkarchive.Open(ctx, path)
		require.NoError(t, err)
		defer archive.Close()
		db := &lateCaptureDB{RwDB: archive, hold: make(chan struct{}, 1), started: make(chan struct{}), resume: make(chan struct{})}
		session, err := newCaptureSession(ctx, db, client)
		require.NoError(t, err)
		defer session.Close()
		resumeRPC := sync.OnceFunc(func() { close(source.resume) })
		resumeWriter := sync.OnceFunc(func() { close(db.resume) })
		defer resumeRPC()
		defer resumeWriter()
		for _, c := range winning[:4] {
			session.observer.receive(c, nil)
		}
		result := make(chan error, 1)
		go func() { _, err := session.Advance(ctx, 4); result <- err }()
		select {
		case <-source.started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		db.hold <- struct{}{}
		session.observer.receive(records[3], nil)
		select {
		case <-db.started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		for _, c := range winning[4:] {
			session.observer.receive(c, nil)
		}
		resumeRPC()
		select {
		case err := <-result:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		status, err := vbkarchive.InspectRecovery(ctx, db)
		require.NoError(t, err)
		require.Equal(t, winning[3].number, status.Checkpoint)
		require.Zero(t, status.Pending)
		resumeWriter()
		last, err := session.Advance(ctx, 2)
		require.NoError(t, err)
		require.Equal(t, winning[5].number, last)
		require.NoError(t, session.Close())
	}()
	checkCaptureReorgProofs(t, path, client, old, chain)
}
