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
	if candidate != finalized || candidate.ParentHash == (common.Hash{}) {
		return errors.New("capture does not match finalized header")
	}
	if proof == nil {
		return errors.New("missing captured proof")
	}
	if err := checkAccount(candidate, proof); err != nil {
		return err
	}
	n := uint64(candidate.Number)
	var previous *record
	var known bool
	err := db.View(ctx, func(tx kv.Tx) error {
		if n > launchHeight {
			parent, err := load(tx, n-1)
			if err != nil {
				return err
			}
			if parent == nil || parent.Header.Hash != candidate.ParentHash {
				return errors.New("missing or conflicting archive parent")
			}
			ok, versionErr := knownVersion(tx, parent.Proof.StorageHash)
			if versionErr != nil {
				return versionErr
			}
			if !ok {
				return errors.New("missing parent storage inventory")
			}
			previous = parent
		}
		var err error
		known, err = knownVersion(tx, proof.StorageHash)
		return err
	})
	if err != nil {
		return err
	}
	var batch map[common.Hash][]byte
	switch {
	case known:
		// The verified account already points to an archived storage version.
	case hasDeletion(words):
		return errors.New("deletion requires full storage inventory")
	case previous == nil:
		// Only the deployment block may bootstrap from captured words.
		batch, err = storageNodes(proof.StorageHash, words)
	case len(words) == 0:
		return errors.New("missing storage writes for unknown root")
	default:
		batch, err = updateBatch(ctx, db, previous.Proof.StorageHash, proof.StorageHash, words)
	}
	if err != nil {
		return err
	}
	return save(ctx, db, candidate, *proof, batch)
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
