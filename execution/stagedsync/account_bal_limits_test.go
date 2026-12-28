package stagedsync

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types"
)

// multiBlockSource normally supplies no BAL to the commitment calculator.
// Return the same list as the sidecar used for execution validation.
type captureBALSource struct {
	*multiBlockSource
	dispatched chan struct{}
}

func (s captureBALSource) next(ctx context.Context) (*types.Block, types.BlockAccessList, uint64, bool, error) {
	b, _, n, ok, err := s.multiBlockSource.next(ctx)
	if err != nil || !ok {
		return nil, nil, n, ok, err
	}
	// The dispatcher requests block 4 only after sending block 3 to
	// both the execution and commitment queues.
	if n == 4 && s.dispatched != nil {
		close(s.dispatched)
	}
	list := b.BlockAccessList()
	return b, list, n, true, nil
}

// Hold execution until a request beyond the byte cut is in flight.
type captureDispatchEngine struct {
	rules.Engine
	dispatched <-chan struct{}
}

func (e *captureDispatchEngine) Finalize(config *chain.Config, h *types.Header, ibs *state.IntraBlockState,
	uncles []*types.Header, receipts types.Receipts, withdrawals []*types.Withdrawal,
	reader rules.ChainReader, syscall rules.SystemCall, skipReceipts bool, logger log.Logger,
) (types.FlatRequests, error) {
	if h.Number.Uint64() == 1 {
		select {
		case <-e.dispatched:
		case <-time.After(5 * time.Second):
			return nil, errors.New("timed out waiting for block 3 dispatch")
		}
	}
	return e.Engine.Finalize(config, h, ibs, uncles, receipts, withdrawals, reader, syscall, skipReceipts, logger)
}

// All blocks run the same system contracts. The only storage change is
// NUMBER at slot zero, so use the assembler's first BAL as a template.
func captureBALBlocks(t *testing.T) (*resumeBALFixture, []*types.Block) {
	t.Helper()
	fx, blocks := captureLimitBlocks(t, 6)
	fx.config.AmsterdamTime = common.NewUint64(blocks[0].Time())
	first := fx.assembleBlock(t, nil, blocks[0].Coinbase())
	require.Equal(t, blocks[0].Root(), first.Root())
	parent := fx.genesis
	for i, b := range blocks {
		list := first.BlockAccessList().Copy()
		n := b.NumberU64()
		changed := false
		for j := range list {
			account := &list[j]
			if account.Address != params.BeaconRootsAddress.Value() {
				continue
			}
			require.Len(t, account.StorageChanges, 1)
			slot := account.StorageChanges[0]
			require.Equal(t, common.Hash{}, slot.Slot.Value())
			require.Len(t, slot.Changes, 1)
			require.Zero(t, slot.Changes[0].Index)
			slot.Changes[0].Value.SetUint64(n)
			changed = true
		}
		require.True(t, changed)
		h := b.Header()
		h.ParentHash = parent.Hash()
		h.SlotNumber = common.NewUint64(n)
		h.RequestsHash = first.Header().RequestsHash
		hash := list.Hash()
		h.BlockAccessListHash = &hash
		sidecar := types.NewBlockAccessListSidecar(list)
		require.NoError(t, sidecar.ValidateForBlock(h.GasLimit, 0))
		parent = b.WithSeal(h).WithBlockAccessListSidecar(sidecar)
		blocks[i] = parent
	}
	return fx, blocks
}

func TestCaptureBALByteBudget(t *testing.T) {
	previousStop := dbg.StopAfterBlock
	t.Cleanup(func() { dbg.StopAfterBlock = previousStop })
	dbg.StopAfterBlock = 0
	for _, variant := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(variant.name, func(t *testing.T) {
			setAheadFlags(t, true)
			t.Cleanup(statecfg.SetCommitmentV3(variant.v3))
			dbg.BatchCommitments = true
			fx, blocks := captureBALBlocks(t)
			t.Run("normal budget", func(t *testing.T) {
				runCaptureCycles(t, fx, blocks, 0, []captureCycle{{to: 6, firstProof: 1}})
			})
			t.Run("stop and resume", func(t *testing.T) {
				runCaptureCycles(t, fx, blocks, 0, []captureCycle{
					{to: 2, firstProof: 1, tinyBudget: true},
					{to: 6, firstProof: 3},
				})
			})
			t.Run("defer invalid suffix", func(t *testing.T) {
				runCaptureCycles(t, fx, blocks, 0, []captureCycle{
					{to: 2, firstProof: 1, tinyBudget: true, wrongRoot: 3},
					{wrongRoot: 3},
					{to: 6, firstProof: 3},
				})
			})
		})
	}
}
