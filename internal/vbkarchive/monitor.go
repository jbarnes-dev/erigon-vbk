package vbkarchive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/rpc"
)

type HealthStatus struct {
	Checkpoint uint64 `json:"checkpoint"`
	Finalized  uint64 `json:"finalized"`
	Lag        uint64 `json:"lag"`
	Pending    uint64 `json:"pending"`
}

// Health checks the published checkpoint and preflights one advancement.
// No read transaction stays open while waiting for RPC.
func Health(ctx context.Context, db kv.RoDB, client *rpc.Client, maxLag uint64) (HealthStatus, error) {
	var status HealthStatus
	var last Header
	if err := db.View(ctx, func(tx kv.Tx) error {
		var err error
		last, err = checkpoint(tx)
		if err != nil {
			return err
		}
		status.Checkpoint = uint64(last.Number)
		cursor, err := readScan(tx)
		if err != nil {
			return err
		}
		if cursor.Last.Number != 0 {
			return fmt.Errorf("bootstrap in progress at %d", cursor.Last.Number)
		}
		if last.Number == 0 {
			return errors.New("no finalized checkpoint")
		}
		return nil
	}); err != nil {
		return status, err
	}
	tip, err := finalizedHeader(ctx, client)
	if err != nil {
		return status, err
	}
	status.Finalized = uint64(tip.Number)
	if tip.Number >= last.Number {
		status.Lag = status.Finalized - status.Checkpoint
		if status.Lag > maxLag {
			return status, fmt.Errorf("finality lag %d exceeds %d", status.Lag, maxLag)
		}
	}
	path, err := finalityPath(ctx, client, last, tip)
	if err != nil {
		return status, err
	}
	err = db.View(ctx, func(tx kv.Tx) error {
		current, readErr := checkpoint(tx)
		if readErr != nil {
			return readErr
		}
		if current != last {
			return errors.New("checkpoint changed during health check")
		}
		active, readErr := tx.Has(progress, bootstrapKey)
		if readErr != nil {
			return readErr
		}
		if active {
			return errors.New("bootstrap in progress")
		}
		count, readErr := tx.Count(pending)
		if readErr != nil {
			return readErr
		}
		status.Pending = uint64(count)
		if count >= maxPending {
			return ErrPendingFull
		}
		if _, readErr = checkedRecord(tx, last); readErr != nil {
			return readErr
		}
		if len(path) == 0 {
			return nil
		}
		next := path[len(path)-1]
		saved, readErr := tx.Has(heights, dbutils.EncodeBlockNumber(uint64(next.Number)))
		if readErr != nil {
			return readErr
		}
		if saved {
			_, readErr = checkedRecord(tx, next)
			return readErr
		}
		queued, readErr := readCandidate(tx, next)
		if readErr != nil {
			return readErr
		}
		if neighborErr := checkNeighbors(tx, next); neighborErr != nil {
			return neighborErr
		}
		_, readErr = prepareCapture(tx, next, queued.Header, &queued.Proof, queued.Words)
		return readErr
	})
	return status, err
}

func checkedRecord(tx kv.Tx, h Header) (*record, error) {
	r, err := load(tx, uint64(h.Number))
	if err != nil {
		return nil, err
	}
	if r == nil {
		return nil, fmt.Errorf("block %d is not archived", h.Number)
	}
	if r.Header != h {
		return nil, errors.New("archived header conflict")
	}
	if pathErr := checkInventory(tx, r); pathErr != nil {
		return nil, pathErr
	}
	r.Proof, err = accountProof(tx, r)
	return r, err
}

// Shadow compares sampled heights, including unpublished historical backfill.
// A match says nothing about coverage outside the requested range.
func Shadow(ctx context.Context, db kv.RoDB, client *rpc.Client, first, last uint64, keys []common.Hash) error {
	if first < launchHeight || last < first || last-first >= 128 || len(keys) > 64 {
		return errors.New("expected 1 to 128 deployed heights and at most 64 keys")
	}
	tip, err := finalizedHeader(ctx, client)
	if err != nil {
		return err
	}
	if last > uint64(tip.Number) {
		return errors.New("shadow range exceeds finalized height")
	}
	var previous common.Hash
	for i := range last - first + 1 {
		n := first + i
		h, lookupErr := getHeader(ctx, client, n)
		if lookupErr != nil {
			return lookupErr
		}
		if (i > 0 && h.ParentHash != previous) || (h.Number == tip.Number && h != tip) {
			return fmt.Errorf("canonical header conflict at %d", n)
		}
		if compareErr := compareProof(ctx, db, client, h, keys); compareErr != nil {
			return fmt.Errorf("block %d: %w", n, compareErr)
		}
		previous = h.Hash
	}
	return nil
}

func compareProof(ctx context.Context, db kv.RoDB, client *rpc.Client, h Header, keys []common.Hash) error {
	var local []byte
	if err := db.View(ctx, func(tx kv.Tx) error {
		r, err := checkedRecord(tx, h)
		if err != nil {
			return err
		}
		if pathErr := addStorageProofs(ctx, tx, &r.Proof, keys); pathErr != nil {
			return pathErr
		}
		local, err = json.Marshal(r.Proof)
		return err
	}); err != nil {
		return err
	}
	var got, want map[string]any
	if err := json.Unmarshal(local, &got); err != nil {
		return err
	}
	n := uint64(h.Number)
	if keys == nil {
		keys = []common.Hash{}
	}
	if err := client.CallContext(ctx, &want, "eth_getProof", delegator, keys, hexutil.EncodeUint64(n)); err != nil {
		return err
	}
	again, err := getHeader(ctx, client, n)
	if err != nil {
		return err
	}
	if again != h {
		return errors.New("header changed during comparison")
	}
	return compareProofFields(got, want)
}

func compareProofFields(got, want map[string]any) error {
	// Compare JSON fields so an omitted zero quantity cannot decode as a match.
	for field, value := range got {
		if field == "address" {
			address, _ := want[field].(string)
			if strings.EqualFold(address, delegator.Hex()) {
				continue
			}
		}
		if !reflect.DeepEqual(value, want[field]) {
			return fmt.Errorf("proof mismatch in %s", field)
		}
	}
	return nil
}
