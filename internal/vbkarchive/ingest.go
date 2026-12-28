package vbkarchive

import (
	"context"
	"errors"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// IngestFinalized accepts a provisional capture only against an independently
// supplied canonical header at the same height. The caller establishes finality.
// Run on the archive writer after execution releases the block.
func IngestFinalized(ctx context.Context, db kv.RwDB, finalized, candidate Header, proof *accounts.AccProofResult, words map[common.Hash]common.Hash) error {
	var batch map[common.Hash][]byte
	if err := db.View(ctx, func(tx kv.Tx) error {
		var err error
		batch, err = prepareCapture(tx, finalized, candidate, proof, words)
		return err
	}); err != nil {
		return err
	}
	return save(ctx, db, candidate, *proof, batch)
}

func prepareCapture(tx kv.Tx, finalized, candidate Header, proof *accounts.AccProofResult, words map[common.Hash]common.Hash) (map[common.Hash][]byte, error) {
	if candidate != finalized || candidate.ParentHash == (common.Hash{}) {
		return nil, errors.New("capture does not match finalized header")
	}
	if proof == nil {
		return nil, errors.New("missing captured proof")
	}
	if err := checkAccount(candidate, proof); err != nil {
		return nil, err
	}
	n := uint64(candidate.Number)
	var previous *record
	if n > launchHeight {
		parent, err := load(tx, n-1)
		if err != nil {
			return nil, err
		}
		if parent == nil || parent.Header.Hash != candidate.ParentHash {
			return nil, errors.New("missing or conflicting archive parent")
		}
		if pathErr := checkInventory(tx, parent); pathErr != nil {
			return nil, pathErr
		}
		previous = parent
	}
	known, err := knownVersion(tx, proof.StorageHash)
	if err != nil {
		return nil, err
	}
	switch {
	case known:
		_, err = nodeReader(tx)(proof.StorageHash[:])
		return nil, err
	case hasDeletion(words):
		return nil, errors.New("deletion requires full storage inventory")
	case previous == nil:
		return storageNodes(proof.StorageHash, words)
	case len(words) == 0:
		return nil, errors.New("missing storage writes for unknown root")
	default:
		return applyUpdates(nodeReader(tx), previous.Proof.StorageHash, proof.StorageHash, words)
	}
}

// RepairInventory checks a complete inventory against a trusted finalized
// header before restoring nodes or filling a gap left by a deletion.
func RepairInventory(ctx context.Context, db kv.RwDB, h Header, proof *accounts.AccProofResult, slots map[common.Hash]common.Hash) error {
	if proof == nil || hasDeletion(slots) {
		return errors.New("expected account proof and occupied slots")
	}
	if err := checkAccount(h, proof); err != nil {
		return err
	}
	batch, err := storageNodes(proof.StorageHash, slots)
	if err != nil {
		return err
	}
	return save(ctx, db, h, *proof, batch)
}
