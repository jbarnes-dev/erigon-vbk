package vbkarchive

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/rpc"
)

var bootstrapKey = []byte("bootstrap")

type BootstrapStatus struct {
	Target    uint64 `json:"target"`
	Verified  uint64 `json:"verified"`
	Finalized uint64 `json:"finalized"`
}

type scan struct {
	Last Header
	Tip  Header
}

func readScan(tx kv.Tx) (scan, error) {
	var s scan
	data, err := tx.GetOne(progress, bootstrapKey)
	if err != nil || data == nil {
		return s, err
	}
	if decodeErr := json.Unmarshal(data, &s); decodeErr != nil {
		return s, decodeErr
	}
	if s.Last.Number < launchHeight || s.Tip.Number <= s.Last.Number || s.Tip.Number-s.Last.Number < 2 {
		return s, errors.New("invalid bootstrap cursor")
	}
	return s, nil
}

// Bootstrap verifies an offline backfill in bounded batches. Only a complete
// chain to the pinned finalized successor may publish a checkpoint.
func Bootstrap(ctx context.Context, db kv.RwDB, client *rpc.Client, limit uint64) (BootstrapStatus, error) {
	return bootstrap(ctx, db, client, limit, scanOptions{})
}

// Recover permits pending candidates while verifying a backfilled range.
// Keep intake stopped until the replacement checkpoint is committed.
func Recover(ctx context.Context, db kv.RwDB, client *rpc.Client, limit uint64) (BootstrapStatus, error) {
	return bootstrap(ctx, db, client, limit, scanOptions{recoverPending: true})
}

type scanOptions struct {
	recoverPending bool
	fill           bool
	incremental    bool
}

// SyncBatch fills and verifies the next contiguous offline batch under
// exclusive ownership. Only the final batch publishes the pinned target.
// Interrupted writes ahead of the scan cursor are checked again on replay.
func SyncBatch(ctx context.Context, db kv.RwDB, client *rpc.Client, limit uint64, incremental bool) (BootstrapStatus, error) {
	return bootstrap(ctx, db, client, limit, scanOptions{fill: true, incremental: incremental})
}

func bootstrap(ctx context.Context, db kv.RwDB, client *rpc.Client, limit uint64, opts scanOptions) (BootstrapStatus, error) {
	var status BootstrapStatus
	if limit == 0 || limit > 4096 {
		return status, errors.New("bootstrap limit must be 1 to 4096")
	}
	var base Header
	var saved scan
	if err := db.View(ctx, func(tx kv.Tx) error {
		var err error
		base, err = checkpoint(tx)
		if err != nil {
			return err
		}
		saved, err = readScan(tx)
		if err != nil || !opts.fill {
			return err
		}
		queued, countErr := tx.Count(pending)
		if countErr != nil {
			return countErr
		}
		if queued != 0 {
			return errors.New("sync requires an empty pending queue")
		}
		for _, boundary := range []Header{base, saved.Last} {
			if boundary.Number != 0 {
				if _, checkErr := checkedRecord(tx, boundary); checkErr != nil {
					return checkErr
				}
			}
		}
		return nil
	}); err != nil {
		return status, err
	}
	tip, err := finalizedHeader(ctx, client)
	if err != nil {
		return status, err
	}
	last := base
	if saved.Last.Number != 0 {
		if saved.Last.Number <= base.Number || tip.Number < saved.Tip.Number {
			return status, errors.New("bootstrap finality regressed")
		}
		anchor, lookupErr := getHeader(ctx, client, uint64(saved.Tip.Number))
		if lookupErr != nil {
			return status, lookupErr
		}
		if anchor != saved.Tip || (tip.Number == anchor.Number && tip != anchor) {
			return status, errors.New("bootstrap anchor conflict")
		}
		if tip.Number-anchor.Number == 1 && tip.ParentHash != anchor.Hash {
			return status, errors.New("bootstrap finalized parent conflict")
		}
		last, tip = saved.Last, saved.Tip
	}
	status = BootstrapStatus{Target: uint64(tip.Number) - 1, Verified: uint64(last.Number), Finalized: uint64(base.Number)}
	if last.Number != 0 {
		current, lookupErr := getHeader(ctx, client, uint64(last.Number))
		if lookupErr != nil {
			return status, lookupErr
		}
		if current != last {
			return status, errors.New("bootstrap cursor conflict")
		}
	}
	start := max(uint64(launchHeight), uint64(last.Number)+1)
	if start > uint64(tip.Number) || (start == uint64(tip.Number) && last.Number == 0) {
		return status, errors.New("bootstrap requires a finalized successor")
	}
	count := min(limit, uint64(tip.Number)-start)
	headers := make([]Header, 0, count)
	parent := last
	for i := range count {
		h, lookupErr := getHeader(ctx, client, start+i)
		if lookupErr != nil {
			return status, lookupErr
		}
		if h.ParentHash == (common.Hash{}) || (parent.Number != 0 && h.ParentHash != parent.Hash) {
			return status, fmt.Errorf("bootstrap parent conflict at %d", h.Number)
		}
		headers = append(headers, h)
		parent = h
	}
	complete := parent.Number+1 == tip.Number
	if complete && tip.ParentHash != parent.Hash {
		return status, errors.New("bootstrap finalized parent conflict")
	}
	if opts.fill {
		for i, h := range headers {
			var successor *Header
			if i+1 < len(headers) {
				successor = &headers[i+1]
			} else if complete {
				successor = &tip
			}
			if captureErr := captureHeader(ctx, client, db, h, opts.incremental, successor, nil); captureErr != nil {
				return status, fmt.Errorf("sync height %d: %w", h.Number, captureErr)
			}
		}
		// Ingestion may take minutes. Recheck the pinned successor after
		// the final batch before making any part of the scan visible.
		if complete {
			current, lookupErr := getHeader(ctx, client, uint64(tip.Number))
			if lookupErr != nil {
				return status, lookupErr
			}
			if current != tip {
				return status, errors.New("sync finalized successor changed")
			}
		}
	}
	err = db.Update(ctx, func(tx kv.RwTx) error {
		current, readErr := checkpoint(tx)
		if readErr != nil {
			return readErr
		}
		cursor, readErr := readScan(tx)
		if readErr != nil {
			return readErr
		}
		if current != base || cursor != saved {
			return errors.New("bootstrap progress changed")
		}
		if base.Number != 0 && base != last {
			if _, baseErr := checkedRecord(tx, base); baseErr != nil {
				return baseErr
			}
		}
		queued, readErr := tx.Count(pending)
		if readErr != nil {
			return readErr
		}
		if queued != 0 && !opts.recoverPending {
			return errors.New("bootstrap requires an empty pending queue")
		}
		if last.Number != 0 {
			headers = append(headers, last)
		}
		for _, h := range headers {
			if cancelErr := ctx.Err(); cancelErr != nil {
				return cancelErr
			}
			r, loadErr := load(tx, uint64(h.Number))
			if loadErr != nil {
				return loadErr
			}
			if r == nil {
				return fmt.Errorf("block %d is not archived", h.Number)
			}
			if r.Header != h {
				return fmt.Errorf("archived header conflict at %d", h.Number)
			}
			if _, proofErr := accountProof(tx, r); proofErr != nil {
				return proofErr
			}
			if storageErr := checkInventory(tx, r); storageErr != nil {
				return storageErr
			}
		}
		if complete {
			if queued != 0 {
				if retireErr := retireCovered(ctx, tx, uint64(parent.Number)); retireErr != nil {
					return retireErr
				}
			}
			if deleteErr := tx.Delete(progress, bootstrapKey); deleteErr != nil {
				return deleteErr
			}
			data, encodeErr := json.Marshal(parent)
			if encodeErr != nil {
				return encodeErr
			}
			return tx.Put(progress, []byte("finalized"), data)
		}
		data, encodeErr := json.Marshal(scan{Last: parent, Tip: tip})
		if encodeErr != nil {
			return encodeErr
		}
		return tx.Put(progress, bootstrapKey, data)
	})
	if err == nil {
		status.Verified = uint64(parent.Number)
		if complete {
			status.Finalized = status.Verified
		}
	}
	return status, err
}

// Older archives may have more candidates than the current admission limit.
// Remove only the verified prefix without collecting their keys in memory.
func retireCovered(ctx context.Context, tx kv.RwTx, through uint64) error {
	c, err := tx.RwCursor(pending)
	if err != nil {
		return err
	}
	defer c.Close()
	for {
		if cancelErr := ctx.Err(); cancelErr != nil {
			return cancelErr
		}
		key, _, readErr := c.First()
		if readErr != nil || key == nil {
			return readErr
		}
		if len(key) != 8+len(common.Hash{}) || binary.BigEndian.Uint64(key) < launchHeight {
			return errors.New("invalid pending key")
		}
		if binary.BigEndian.Uint64(key) > through {
			return nil
		}
		if deleteErr := c.DeleteCurrent(); deleteErr != nil {
			return deleteErr
		}
	}
}
