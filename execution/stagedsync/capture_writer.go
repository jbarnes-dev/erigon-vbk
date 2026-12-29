package stagedsync

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/internal/vbkarchive"
)

// The calculator is the sole producer. Never hold mu during archive I/O.
// Once intake stops, recover from the durable checkpoint before starting again.
type captureWriter struct {
	mu                  sync.Mutex
	err                 error
	closed              bool
	queue               chan *accountCapture
	done                chan struct{}
	accepted, processed uint64
	changed             chan struct{} // shared by flush waiters until the next notification
}

func newCaptureWriter(ctx context.Context, db kv.RwDB) *captureWriter {
	w := &captureWriter{queue: make(chan *accountCapture, captureCapacity), done: make(chan struct{})}
	go w.run(ctx, db)
	return w
}

func (w *captureWriter) stopLocked(err error) {
	if err != nil {
		w.err = errors.Join(w.err, err)
	}
	if !w.closed {
		w.closed = true
		w.notifyLocked()
		close(w.queue)
	}
}

func (w *captureWriter) ready(height uint64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.closed && len(w.queue) == cap(w.queue) {
		w.stopLocked(fmt.Errorf("capture queue full at block %d", height))
	}
	return !w.closed
}

// receive transfers ownership of the proof and storage words to the writer.
func (w *captureWriter) receive(c *accountCapture, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return
	}
	if err != nil {
		w.stopLocked(err)
		return
	}
	select {
	case w.queue <- c:
		w.accepted++
	default:
		w.stopLocked(fmt.Errorf("capture queue full at block %d", c.number))
	}
}

func (w *captureWriter) run(ctx context.Context, db kv.RwDB) {
	defer func() {
		w.mu.Lock()
		if ctx.Err() != nil && w.err == nil {
			w.stopLocked(ctx.Err())
		}
		w.mu.Unlock()
		// On abort or write failure release buffered proofs even if a stopped
		// observer is still referenced by an execution configuration.
		for range w.queue {
		}
		close(w.done)
	}()
	for {
		var err error
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case c, ok := <-w.queue:
			if !ok {
				return
			}
			h := vbkarchive.Header{Number: hexutil.Uint64(c.number), Hash: c.hash, ParentHash: c.parent, StateRoot: c.root}
			err = vbkarchive.Enqueue(ctx, db, h, c.proof, c.words)
			// A competing block can arrive after the poll's flush snapshot
			// and lose the race to checkpoint publication. There is no work
			// left for this capture. All other conflicts remain terminal.
			if err == nil || errors.Is(err, vbkarchive.ErrRetiredCapture) {
				err = nil
				w.mu.Lock()
				w.processed++
				w.notifyLocked()
				w.mu.Unlock()
			} else {
				err = fmt.Errorf("enqueue block %d: %w", c.number, err)
			}
		}
		if err != nil {
			w.mu.Lock()
			w.stopLocked(err)
			w.mu.Unlock()
			return
		}
	}
}

func (w *captureWriter) notifyLocked() {
	if w.changed != nil {
		close(w.changed)
		w.changed = nil
	}
}

// Flush waits for the accepted prefix at entry. Later captures cannot
// extend the wait. Canceling a waiter does not cancel archive writes.
func (w *captureWriter) Flush(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	through := w.accepted
	for w.processed < through && w.err == nil {
		if w.changed == nil {
			w.changed = make(chan struct{})
		}
		changed := w.changed
		w.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		case <-w.done:
		}
		w.mu.Lock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return w.err
}

func (w *captureWriter) active() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return !w.closed
}

func (w *captureWriter) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

// Close drains accepted captures unless a write failed or the context ended.
// Stop the calculator first and keep the database open until Close returns.
func (w *captureWriter) Close() error {
	w.mu.Lock()
	w.stopLocked(nil)
	w.mu.Unlock()
	<-w.done
	return w.Err()
}
