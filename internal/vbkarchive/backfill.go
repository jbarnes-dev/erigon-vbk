package vbkarchive

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

type entry struct {
	Key   *common.Hash
	Value common.Hash
}

type storagePage struct {
	Storage map[common.Hash]entry
	NextKey *common.Hash
}

func (page storagePage) add(slots map[common.Hash]common.Hash, cursor common.Hash) error {
	next := page.NextKey
	if page.Storage == nil || len(page.Storage) > 1024 || (next != nil && (next.Cmp(cursor) <= 0 || len(page.Storage) == 0)) {
		return errors.New("invalid storage page")
	}
	for hash, item := range page.Storage {
		k := item.Key
		if k == nil || k.Cmp(cursor) < 0 || (next != nil && k.Cmp(*next) >= 0) || crypto.Keccak256Hash(k[:]) != hash {
			return errors.New("expected Erigon raw slot pagination")
		}
		if _, exists := slots[hash]; exists || item.Value == (common.Hash{}) {
			return errors.New("duplicate or empty slot")
		}
		slots[hash] = item.Value
	}
	return nil
}

func getHeader(ctx context.Context, c *rpc.Client, n uint64) (Header, error) {
	var h Header
	if err := c.CallContext(ctx, &h, "eth_getHeaderByNumber", hexutil.EncodeUint64(n)); err != nil {
		return h, err
	}
	if uint64(h.Number) != n || h.Hash == (common.Hash{}) || h.StateRoot == (common.Hash{}) {
		return h, fmt.Errorf("missing or wrong header at %d", n)
	}
	return h, nil
}

func inventory(ctx context.Context, c *rpc.Client, h Header, pinned *Header) (map[common.Hash]common.Hash, error) {
	// Index zero in the successor gives the state before its first user transaction.
	next, err := getHeader(ctx, c, uint64(h.Number)+1)
	if err != nil {
		return nil, err
	}
	if pinned != nil && next != *pinned {
		return nil, errors.New("finalized successor changed")
	}
	if next.ParentHash != h.Hash {
		return nil, errors.New("successor parent mismatch")
	}
	slots := make(map[common.Hash]common.Hash)
	var cursor common.Hash
	for range 128 {
		var page storagePage
		if err := c.CallContext(ctx, &page, "debug_storageRangeAt", next.Hash, 0, delegator, cursor, 1024); err != nil {
			return nil, err
		}
		if err := page.add(slots, cursor); err != nil {
			return nil, err
		}
		if page.NextKey == nil {
			return slots, nil
		}
		cursor = *page.NextKey
	}
	return nil, errors.New("storage exceeds 128 pages")
}

// captureHeader verifies the account against the caller's pinned header
// and rechecks canonicality before saving any new data.
func captureHeader(ctx context.Context, c *rpc.Client, db kv.RwDB, h Header, incremental bool, successor *Header, publish func(kv.RwTx) error) error {
	n := uint64(h.Number)
	var old *record
	var healthy bool
	if err := db.View(ctx, func(tx kv.Tx) error {
		var err error
		old, err = load(tx, n)
		if err != nil || old == nil {
			return err
		}
		if old.Header != h {
			return errors.New("stored header differs from source")
		}
		data, err := tx.GetOne(versions, old.Proof.StorageHash[:])
		if err != nil || len(data) != 1 || data[0] != 1 {
			return err
		}
		if _, err = accountProof(tx, old); err == nil {
			_, err = nodeReader(tx)(old.Proof.StorageHash[:])
		}
		if _, damaged := errors.AsType[*damagedNode](err); damaged {
			return nil
		}
		healthy = err == nil
		return err
	}); err != nil {
		return err
	}
	if healthy {
		if publish != nil {
			return errors.New("live gap already saved")
		}
		return nil
	}
	var p accounts.AccProofResult
	if err := c.CallContext(ctx, &p, "eth_getProof", delegator, []string{}, hexutil.EncodeUint64(n)); err != nil {
		return err
	}
	if err := checkAccount(h, &p); err != nil {
		return err
	}
	var previous *record
	var known bool
	if err := db.View(ctx, func(tx kv.Tx) error {
		var err error
		if old != nil {
			return nil
		}
		known, err = knownVersion(tx, p.StorageHash)
		if err == nil && !known && incremental {
			previous, err = load(tx, n-1)
		}
		return err
	}); err != nil {
		return err
	}
	var batch map[common.Hash][]byte
	if previous != nil {
		if previous.Header.Hash != h.ParentHash {
			return errors.New("archived parent mismatch")
		}
		writes, err := traceWrites(ctx, c, h)
		if err != nil {
			return err
		}
		// Removing a leaf can collapse a branch and require an unexpanded sibling.
		if !hasDeletion(writes) {
			batch, err = updateBatch(ctx, db, previous.Proof.StorageHash, p.StorageHash, writes)
			if err != nil {
				return err
			}
			fmt.Fprintf(os.Stderr, "incremental %d slots=%d nodes=%d\n", n, len(writes), len(batch))
		}
	}
	if !known && batch == nil {
		fmt.Fprintf(os.Stderr, "inventory %d\n", n)
		slots, err := inventory(ctx, c, h, successor)
		if err != nil {
			return err
		}
		batch, err = storageNodes(p.StorageHash, slots)
		if err != nil {
			return err
		}
	}
	again, err := getHeader(ctx, c, n)
	if err != nil {
		return err
	}
	if again != h {
		return errors.New("header changed during capture")
	}
	return saveAndPublish(ctx, db, h, p, batch, publish)
}

func Backfill(ctx context.Context, db kv.RwDB, url string, start, end uint64, incremental bool) error {
	c, err := rpc.DialHTTP(url, log.New())
	if err != nil {
		return err
	}
	defer c.Close()
	return backfill(ctx, db, c, start, end, incremental)
}

func backfill(ctx context.Context, db kv.RwDB, c *rpc.Client, start, end uint64, incremental bool) error {
	_, err := runBackfill(ctx, db, c, start, end, incremental)
	return err
}

// Count the contiguous prefix including revalidated heights so a failed
// measurement can report progress even if its stats scan was canceled.
func runBackfill(ctx context.Context, db kv.RwDB, c *rpc.Client, start, end uint64, incremental bool) (uint64, error) {
	finalized, err := finalizedHeader(ctx, c)
	if err != nil {
		return 0, err
	}
	if start < launchHeight || start > end || end >= uint64(finalized.Number) {
		return 0, errors.New("require deployed delegator and finalized successor")
	}
	for n := start; n <= end; n++ {
		h, err := getHeader(ctx, c, n)
		if err != nil {
			return n - start, fmt.Errorf("block %d: %w", n, err)
		}
		var successor *Header
		if n+1 == uint64(finalized.Number) {
			if finalized.ParentHash != h.Hash {
				return n - start, fmt.Errorf("block %d: finalized parent mismatch", n)
			}
			successor = &finalized
		}
		if err := captureHeader(ctx, c, db, h, incremental, successor, nil); err != nil {
			return n - start, fmt.Errorf("block %d: %w", n, err)
		}
		fmt.Fprintf(os.Stderr, "covered %d\n", n)
	}
	return end - start + 1, nil
}
