package stagedsync

import (
	"context"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/vbkarchive"
)

type accountObserver struct {
	address common.Address
	enabled func(uint64) bool // side-effect free, before building a provisional proof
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

// Execution supplies the parent after compute-ahead. Only accept the result
// for the request that installed the current BAL reader.
func (pb *pendingBlock) matchesVerifiedBAL(r *blockResult) bool {
	return pb != nil && pb.verifiedAhead && !r.isPartial && r.Header != nil &&
		pb.req.blockHash == r.BlockHash && pb.req.stateRoot == r.StateRoot && pb.req.lastTxNum == r.lastTxNum
}

func (cc *commitmentCalculator) observeAccount(ctx context.Context, t commitTarget) {
	o := cc.observer
	if o.ready == nil || o.ready(t.blockNum) {
		o.receive(cc.captureAccount(ctx, t, o.address))
	}
}

func (cc *commitmentCalculator) captureAccount(ctx context.Context, t commitTarget, target common.Address) (*accountCapture, error) {
	sdc := cc.doms.GetCommitmentContext()
	reader, ok := sdc.StateReader().(*asOfStateReader)
	if !ok || reader.cur == nil || reader.curTxNum != t.lastTxNum {
		return nil, errors.New("account capture: no block version map")
	}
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
	words, err := captureStorageWords(reader.cur, t.lastTxNum, target)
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

const captureCapacity = 16

// The calculator can finish before the apply loop checks receipts and the
// block access list. Only the calculator writes this buffer. ExecV3 releases
// it after both consumers stop and the entire batch passes validation.
type captureBatch struct {
	enabled func(uint64) bool
	records []*accountCapture
	err     error
}

func (b *captureBatch) observer(address common.Address, config *chain.Config) *accountObserver {
	return &accountObserver{
		address: address,
		ready: func(height uint64) bool {
			// The apply loop skips genesis and only checks receipt roots
			// from Byzantium onward. A batch may cross that boundary.
			if height == 0 || !config.IsByzantium(height) || (b.enabled != nil && !b.enabled(height)) {
				return false
			}
			if b.err == nil && len(b.records) == captureCapacity {
				b.err = fmt.Errorf("capture batch full at block %d", height)
			}
			return b.err == nil
		},
		receive: func(c *accountCapture, err error) {
			if err != nil {
				b.err = err
				return
			}
			b.records = append(b.records, c)
		},
	}
}

// A successful execution batch can still be rolled back by the caller.
// Released records remain provisional until canonical finality.
func (b *captureBatch) release(o *accountObserver, last uint64) {
	if b.err != nil {
		o.receive(nil, b.err)
		return
	}
	for _, c := range b.records {
		if c.number > last {
			o.receive(nil, fmt.Errorf("capture block %d beyond applied block %d", c.number, last))
			return
		}
	}
	for _, c := range b.records {
		if o.ready != nil && !o.ready(c.number) {
			return
		}
		o.receive(c, nil)
	}
}
