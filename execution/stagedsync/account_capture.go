package stagedsync

import (
	"context"
	"errors"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/vbkarchive"
)

type accountObserver struct {
	address common.Address
	ready   func(uint64) bool
	receive func(*accountCapture, error)
}

// Only owned data may leave the calculator. A capture is provisional and its
// storage words must reproduce the proof's storage root before archival.
type accountCapture struct {
	number uint64
	hash   common.Hash
	parent common.Hash
	root   common.Hash
	proof  *accounts.AccProofResult
	words  map[common.Hash]common.Hash
}

func (cc *commitmentCalculator) captureAccount(ctx context.Context, t commitTarget, target common.Address) (*accountCapture, error) {
	vm := cc.asOfReader.cur
	if vm == nil {
		return nil, errors.New("account capture: no block version map")
	}
	sdc := cc.doms.GetCommitmentContext()
	var proof *accounts.AccProofResult
	var err error
	if sdc.HasPendingUpdate() {
		proof, err = sdc.CapturePendingAccountProof(ctx, cc.roTx, t.blockNum, t.blockHash, t.stateRoot, target)
	} else {
		proof, err = sdc.CaptureAccountProof(ctx, cc.roTx, t.blockNum, t.stateRoot, target)
	}
	if err != nil {
		return nil, err
	}
	words, err := captureStorageWords(vm, t.lastTxNum, target)
	if err != nil {
		return nil, err
	}
	return &accountCapture{
		number: t.blockNum,
		hash:   t.blockHash,
		parent: t.parentHash,
		root:   t.stateRoot,
		proof:  proof,
		words:  words,
	}, nil
}

// Read only this block's cells. Falling through to the base would include
// untouched slots. Keep zero words so the archive can detect deletions.
func captureStorageWords(vm *state.VersionMap, lastTxNum uint64, target common.Address) (map[common.Hash]common.Hash, error) {
	addr := accounts.InternAddress(target)
	keys, ok := vm.StorageKeysLimit(addr, vbkarchive.MaxCaptureWords)
	if !ok {
		return nil, vbkarchive.ErrCaptureTooLarge
	}
	if len(keys) == 0 {
		return nil, nil
	}
	view := vm.View(lastTxNum, nil)
	words := make(map[common.Hash]common.Hash, len(keys))
	for _, key := range keys {
		if value, ok := view.GetStorage(addr, key); ok {
			slot := key.Value()
			words[crypto.Keccak256Hash(slot[:])] = value.Bytes32()
		}
	}
	return words, nil
}
