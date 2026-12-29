package vbkarchive

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
)

// RecoveryStatus describes one local snapshot. Pending entries are untrusted.
// A saved successor is not published until the checkpoint advances.
type RecoveryStatus struct {
	Checkpoint    uint64           `json:"checkpoint"`
	NextHeight    uint64           `json:"nextHeight"`
	SavedNextHash *common.Hash     `json:"savedNextHash,omitempty"`
	Pending       uint64           `json:"pending"`
	PendingFull   bool             `json:"pendingFull"`
	FirstPending  uint64           `json:"firstPending,omitempty"`
	LastPending   uint64           `json:"lastPending,omitempty"`
	Scan          *BootstrapStatus `json:"scan,omitempty"`
}

// InspectRecovery reads the publication and bootstrap cursors and the two
// queue endpoints. Never walk the full queue, including on older archives.
func InspectRecovery(ctx context.Context, db kv.RoDB) (RecoveryStatus, error) {
	var status RecoveryStatus
	err := db.View(ctx, func(tx kv.Tx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		last, err := checkpoint(tx)
		if err != nil {
			return err
		}
		status.Checkpoint = uint64(last.Number)
		if status.Checkpoint == math.MaxUint64 {
			return errors.New("archive checkpoint overflow")
		}
		if status.Checkpoint != 0 {
			if _, err = checkedRecord(tx, last); err != nil {
				return fmt.Errorf("checkpoint: %w", err)
			}
		}
		status.NextHeight = max(uint64(launchHeight), status.Checkpoint+1)
		next, err := load(tx, status.NextHeight)
		if err != nil {
			return err
		}
		if next != nil {
			if status.Checkpoint != 0 && next.Header.ParentHash != last.Hash {
				return errors.New("saved successor parent conflict")
			}
			if _, err = checkedRecord(tx, next.Header); err != nil {
				return fmt.Errorf("saved successor: %w", err)
			}
			status.SavedNextHash = &next.Header.Hash
		}
		cursor, err := readScan(tx)
		if err != nil {
			return err
		}
		if cursor.Last.Number != 0 {
			if cursor.Last.Number <= last.Number || next == nil {
				return errors.New("inconsistent bootstrap progress")
			}
			if _, err = checkedRecord(tx, cursor.Last); err != nil {
				return fmt.Errorf("bootstrap cursor: %w", err)
			}
			status.Scan = &BootstrapStatus{Target: uint64(cursor.Tip.Number) - 1, Verified: uint64(cursor.Last.Number), Finalized: status.Checkpoint}
		}
		count, err := tx.Count(pending)
		if err != nil || count == 0 {
			return err
		}
		status.Pending = uint64(count)
		status.PendingFull = count >= maxPending
		c, err := tx.Cursor(pending)
		if err != nil {
			return err
		}
		defer c.Close()
		endpoint := func(key []byte, _ []byte, err error) (uint64, error) {
			if err != nil {
				return 0, err
			}
			if len(key) != 8+len(common.Hash{}) || binary.BigEndian.Uint64(key) < status.NextHeight {
				return 0, errors.New("invalid pending queue endpoint")
			}
			return binary.BigEndian.Uint64(key), nil
		}
		status.FirstPending, err = endpoint(c.First())
		if err != nil {
			return err
		}
		status.LastPending, err = endpoint(c.Last())
		return err
	})
	if err != nil {
		return RecoveryStatus{}, err
	}
	return status, nil
}
