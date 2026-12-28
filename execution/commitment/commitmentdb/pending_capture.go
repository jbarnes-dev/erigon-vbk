package commitmentdb

import (
	"bytes"
	"context"
	"errors"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/v2/branch"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// CapturePendingAccountProof borrows the calculator's pinned view until return.
// The caller must own the fold and keep its pending writes stable throughout.
func (sdc *SharedDomainsCommitmentContext) CapturePendingAccountProof(ctx context.Context, tx kv.TemporalTx, block uint64, hash, root common.Hash, address common.Address) (*accounts.AccProofResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p := sdc.PeekPendingUpdate()
	if p == nil || p.BlockNum != block || hash == (common.Hash{}) || p.BlockHash != hash {
		return nil, errors.New("account capture: pending block mismatch")
	}
	source := sdc.StateReader()
	if source == nil {
		return nil, errors.New("account capture: missing pinned state reader")
	}
	return sdc.captureAccountProof(ctx, tx, block, root, address, &pendingProofReader{source, p})
}

type pendingProofReader struct {
	StateReader
	pending *commitment.PendingCommitmentUpdate
}

func (r *pendingProofReader) Clone(tx kv.TemporalTx) StateReader {
	return &pendingProofReader{r.StateReader.Clone(tx), r.pending}
}

func (r *pendingProofReader) CloneForWorker(ctx context.Context, tx kv.TemporalTx) StateReader {
	return &pendingProofReader{r.StateReader.CloneForWorker(ctx, tx), r.pending}
}

func (r *pendingProofReader) Read(d kv.Domain, key []byte, stepSize uint64) ([]byte, kv.Step, error) {
	if d != kv.CommitmentDomain {
		return r.StateReader.Read(d, key, stepSize)
	}
	p := r.pending
	var step kv.Step
	if stepSize > 0 {
		step = kv.Step(p.TxNum / stepSize)
	}
	// Only a few path keys are requested. Avoid copying every branch in the block.
	if p.Deltas != nil {
		for _, part := range p.Deltas {
			for i := range part {
				if bytes.Equal(part[i].Key, key) {
					return part[i].Data, step, nil
				}
			}
		}
	} else {
		for _, upd := range p.Deferred {
			if !bytes.Equal(upd.Prefix, key) {
				continue
			}
			// Merge into fresh scratch space. A shallow copy can still alias
			// the pooled encoder buffer used by the executor's later flush.
			tmp := commitment.DeferredBranchUpdate{Raw: upd.Raw, Prev: upd.Prev, RawWrite: upd.RawWrite}
			if err := commitment.MergeDeferredUpdate(&tmp, branch.NewHexBranchMerger(512)); err != nil {
				return nil, 0, err
			}
			if tmp.Encoded != nil {
				return tmp.Encoded, step, nil
			}
		}
	}
	return r.StateReader.Read(d, key, stepSize)
}
