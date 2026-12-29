package stagedsync

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc"
)

// CaptureSlot connects a pipeline to a capture session once its owner starts
// the archive. The zero value leaves the pipeline detached.
type CaptureSlot struct {
	mu      sync.Mutex
	session atomic.Pointer[captureSession]
}

// Start borrows db and client until Close returns. The writer has its own
// lifetime so cancellation of execution still permits an orderly drain.
func (s *CaptureSlot) Start(db kv.RwDB, client *rpc.Client) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.session.Load() != nil {
		return errors.New("capture already started")
	}
	session, err := newCaptureSession(context.Background(), db, client)
	if err != nil {
		return err
	}
	s.session.Store(session)
	return nil
}

// Advance publishes finalized captures outside execution.
func (s *CaptureSlot) Advance(ctx context.Context, limit uint64) (uint64, error) {
	session := s.session.Load()
	if session == nil {
		return 0, errors.New("capture is inactive")
	}
	return session.Advance(ctx, limit)
}

// Err reports the active writer's terminal error.
func (s *CaptureSlot) Err() error {
	if session := s.session.Load(); session != nil {
		return session.writer.Err()
	}
	return nil
}

// Close detaches capture, cancels finality polling, and drains the writer.
// The owner must stop execution before calling Close.
func (s *CaptureSlot) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if session := s.session.Swap(nil); session != nil {
		return session.Close()
	}
	return nil
}

// captureSession borrows the archive and trusted RPC client. The owner stops
// execution before Close and joins Close before recovery or closing either
// resource. Advance is caller-driven and must run outside execution.
type captureSession struct {
	db        kv.RwDB
	client    *rpc.Client
	writer    *captureWriter
	polls     context.Context
	stopPolls context.CancelFunc
	gate      chan struct{}
	observer  *accountObserver
}

func newCaptureSession(ctx context.Context, db kv.RwDB, client *rpc.Client) (*captureSession, error) {
	if db == nil || client == nil {
		return nil, errors.New("capture requires archive and finality client")
	}
	status, err := vbkarchive.InspectRecovery(ctx, db)
	if err != nil {
		return nil, err
	}
	if status.Scan != nil {
		return nil, errors.New("finish archive scan before capture")
	}
	if status.PendingFull {
		return nil, vbkarchive.ErrPendingFull
	}
	polls, stop := context.WithCancel(ctx)
	w := newCaptureWriter(ctx, db)
	target := vbkarchive.CaptureTarget()
	observer := &accountObserver{
		address: target,
		enabled: func(n uint64) bool {
			return vbkarchive.Supports(target, n) && polls.Err() == nil && w.active()
		},
		ready:   w.ready,
		receive: w.receive,
	}
	return &captureSession{
		db: db, client: client, writer: w, observer: observer,
		polls: polls, stopPolls: stop, gate: make(chan struct{}, 1),
	}, nil
}

// Advance serializes publication and waits for the prefix accepted before
// this poll. A finality gap is retryable. A writer error requires a restart.
func (s *captureSession) Advance(ctx context.Context, limit uint64) (uint64, error) {
	select {
	case s.gate <- struct{}{}:
		defer func() { <-s.gate }()
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-s.polls.Done():
		return 0, s.polls.Err()
	}
	if err := s.polls.Err(); err != nil {
		return 0, err
	}
	poll, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(s.polls, cancel)
	defer stop()
	if err := s.writer.Flush(poll); err != nil {
		return 0, err
	}
	return vbkarchive.Advance(poll, s.db, s.client, limit)
}

// Close interrupts finality RPCs, drains accepted captures and joins both
// paths. Canceling the parent context instead is an abort, not a drain.
func (s *captureSession) Close() error {
	s.stopPolls()
	err := s.writer.Close()
	s.gate <- struct{}{}
	<-s.gate
	return err
}
