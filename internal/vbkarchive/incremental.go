package vbkarchive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/commitment/witness"
	"github.com/erigontech/erigon/rpc"
)

type traceState map[common.Address]struct {
	Storage map[common.Hash]common.Hash `json:"storage"`
}

type stateDiff struct {
	Pre  traceState `json:"pre"`
	Post traceState `json:"post"`
}

type traceRow struct {
	Hash   common.Hash     `json:"txHash"`
	Result *stateDiff      `json:"result"`
	Error  json.RawMessage `json:"error"`
}

func netWrites(rows []traceRow) (map[common.Hash]common.Hash, error) {
	first := make(map[common.Hash]common.Hash)
	last := make(map[common.Hash]common.Hash)
	for i, row := range rows {
		d := row.Result
		if len(row.Error) != 0 || d == nil || d.Pre == nil || d.Post == nil {
			return nil, fmt.Errorf("invalid trace at transaction %d", i)
		}
		// Diff mode omits zero values, including the post-state of a cleared slot.
		pre, post := d.Pre[delegator].Storage, d.Post[delegator].Storage
		touched := make(map[common.Hash]struct{}, len(pre)+len(post))
		for slot := range pre {
			touched[slot] = struct{}{}
		}
		for slot := range post {
			touched[slot] = struct{}{}
		}
		for slot := range touched {
			if prev, ok := last[slot]; !ok {
				first[slot] = pre[slot]
			} else if prev != pre[slot] {
				return nil, fmt.Errorf("inconsistent pre-state at transaction %d", i)
			}
			last[slot] = post[slot]
		}
	}
	out := make(map[common.Hash]common.Hash)
	for slot, value := range last {
		if first[slot] != value {
			out[crypto.Keccak256Hash(slot[:])] = value
		}
	}
	return out, nil
}

func traceWrites(ctx context.Context, c *rpc.Client, h Header) (map[common.Hash]common.Hash, error) {
	var block struct {
		Hash         common.Hash   `json:"hash"`
		Transactions []common.Hash `json:"transactions"`
	}
	if err := c.CallContext(ctx, &block, "eth_getBlockByHash", h.Hash, false); err != nil {
		return nil, err
	}
	if block.Hash != h.Hash || block.Transactions == nil {
		return nil, errors.New("missing transaction list")
	}
	opts := map[string]any{
		"tracer":       "prestateTracer",
		"timeout":      "15s",
		"tracerConfig": map[string]bool{"diffMode": true, "disableCode": true},
	}
	var rows []traceRow
	if err := c.CallContext(ctx, &rows, "debug_traceBlockByHash", h.Hash, opts); err != nil {
		return nil, err
	}
	if rows == nil || len(rows) != len(block.Transactions) {
		return nil, errors.New("incomplete block trace")
	}
	for i, row := range rows {
		if row.Hash != block.Transactions[i] {
			return nil, fmt.Errorf("transaction hash mismatch at index %d", i)
		}
	}
	return netWrites(rows)
}

func hasDeletion(writes map[common.Hash]common.Hash) bool {
	for _, value := range writes {
		if value == (common.Hash{}) {
			return true
		}
	}
	return false
}

func applyUpdates(read func([]byte) ([]byte, error), before, after common.Hash, writes map[common.Hash]common.Hash) (map[common.Hash][]byte, error) {
	seen := make(map[common.Hash]bool)
	var paths [][]byte
	for key, value := range writes {
		if value == (common.Hash{}) {
			return nil, errors.New("deletion requires full storage inventory")
		}
		path, _, err := witness.ProofFromReader(read, before[:], key[:])
		if err != nil {
			return nil, err
		}
		for _, node := range path {
			hash := crypto.Keccak256Hash(node)
			if !seen[hash] {
				seen[hash] = true
				paths = append(paths, node)
			}
		}
	}
	tree, err := trie.RLPDecodeStorage(paths)
	if err != nil {
		return nil, err
	}
	if tree.Hash() != before {
		return nil, errors.New("prior storage root mismatch")
	}
	for key, value := range writes {
		if _, resolved := tree.Get(key[:]); !resolved {
			return nil, fmt.Errorf("unresolved storage path %s", key)
		}
		tree.Update(key[:], bytes.TrimLeft(value[:], "\x00"))
	}
	if got := tree.Hash(); got != after {
		return nil, fmt.Errorf("incremental storage root mismatch: got %s, want %s", got, after)
	}
	encoded, err := tree.RLPEncode()
	if err != nil {
		return nil, err
	}
	batch := make(map[common.Hash][]byte)
	for _, node := range encoded {
		hash := crypto.Keccak256Hash(node)
		if !seen[hash] && (len(node) >= 32 || hash == after) {
			batch[hash] = node
		}
	}
	return batch, nil
}

func updateBatch(ctx context.Context, db kv.RoDB, before, after common.Hash, writes map[common.Hash]common.Hash) (map[common.Hash][]byte, error) {
	var batch map[common.Hash][]byte
	err := db.View(ctx, func(tx kv.Tx) error {
		ok, err := knownVersion(tx, before)
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("missing parent storage inventory")
		}
		batch, err = applyUpdates(nodeReader(tx), before, after, writes)
		return err
	})
	return batch, err
}
