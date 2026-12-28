package stagedsync

import (
	"errors"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/types"
)

func TestCaptureAfterParallelValidation(t *testing.T) {
	setAheadFlags(t, true)
	fx := newResumeBALFixture(t)
	bad := fx.block.Header()
	bad.ReceiptHash[0] ^= 1
	for _, tc := range []struct {
		name   string
		block  *types.Block
		reject string
	}{
		{"valid", fx.block, ""},
		{"receipt", fx.block.WithSeal(bad), "receiptHash mismatch"},
		{"access list", fx.phantomAccountBlock(t), "block access list mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, fx.block.Root(), tc.block.Root())
			var got []*accountCapture
			var captureErr error
			sink := &accountObserver{address: common.HexToAddress("0x0000000000000000000000000000000000000b22"), receive: func(c *accountCapture, err error) {
				captureErr = err
				got = append(got, c)
			}}
			verdict, err := fx.execBlocks(t, []*types.Block{tc.block}, fromBlockStart, stages.ModeApplyingBlocks, sink)
			require.NoError(t, err)
			require.NoError(t, captureErr)
			if tc.reject != "" {
				require.ErrorContains(t, verdict, tc.reject)
				require.Equal(t, tc.block.Hash(), verdict.Hash)
				require.Empty(t, got)
				return
			}
			require.Nil(t, verdict)
			require.Len(t, got, 1)
			c := got[0]
			require.Equal(t, tc.block.Hash(), c.hash)
			require.Equal(t, fx.genesis.Hash(), c.parent)
			require.NoError(t, trie.VerifyAccountProof(tc.block.Root(), c.proof))
			require.Equal(t, common.Hash{31: 8}, c.words[crypto.Keccak256Hash(make([]byte, 32))])
		})
	}
}

func TestCaptureFailureIsProvisional(t *testing.T) {
	setAheadFlags(t, true)
	fx := newResumeBALFixture(t)
	var failures []error
	sink := &accountObserver{address: common.Address{0xff}, receive: func(c *accountCapture, err error) {
		require.Nil(t, c)
		failures = append(failures, err)
	}}
	verdict, err := fx.execBlocks(t, []*types.Block{fx.block}, fromBlockStart, stages.ModeForkValidation, sink)
	require.NoError(t, err)
	require.Nil(t, verdict)
	require.Empty(t, failures)
	verdict, err = fx.execBlocks(t, []*types.Block{fx.phantomAccountBlock(t)}, fromBlockStart, stages.ModeApplyingBlocks, sink)
	require.NoError(t, err)
	require.ErrorContains(t, verdict, "block access list mismatch")
	require.Empty(t, failures)
	verdict, err = fx.execBlocks(t, []*types.Block{fx.block}, fromBlockStart, stages.ModeApplyingBlocks, sink)
	require.NoError(t, err)
	require.Nil(t, verdict)
	require.Len(t, failures, 1)
	require.Error(t, failures[0])
}

// Delay the middle verdict until execution reaches the suffix.
type suffixEngine struct {
	rules.Engine
	done chan struct{}
}

func (e *suffixEngine) Finalize(config *chain.Config, header *types.Header, ibs *state.IntraBlockState,
	uncles []*types.Header, receipts types.Receipts, withdrawals []*types.Withdrawal,
	chainReader rules.ChainReader, syscall rules.SystemCall, skipReceiptsEval bool, logger log.Logger,
) (types.FlatRequests, error) {
	requests, err := e.Engine.Finalize(config, header, ibs, uncles, receipts, withdrawals, chainReader, syscall, skipReceiptsEval, logger)
	if header.Number.Uint64() == 3 && err == nil {
		close(e.done)
	}
	return requests, err
}

func (e *suffixEngine) ValidateBlockPostExecution(cfg *chain.Config, h *types.Header, gas, blob uint64, receipts, bloom bool, rs types.Receipts, txs types.Transactions, l log.Logger) error {
	if h.Number.Uint64() == 2 {
		select {
		case <-e.done:
		case <-time.After(5 * time.Second):
			return errors.New("suffix execution timeout")
		}
	}
	return e.Engine.ValidateBlockPostExecution(cfg, h, gas, blob, receipts, bloom, rs, txs, l)
}

func TestCaptureRejectedBatch(t *testing.T) {
	setAheadFlags(t, false)
	fx := newResumeBALFixture(t)
	fx.config.AmsterdamTime = nil
	// Empty post-merge blocks without the beacon contract preserve the genesis root.
	delete(fx.alloc, params.BeaconRootsAddress.Value())
	genesis, genesisState, err := genesiswrite.GenesisToBlock(&types.Genesis{Config: fx.config, GasLimit: 30000000, Alloc: fx.alloc})
	require.NoError(t, err)
	genesisState.Close()
	fx.genesis = genesis
	fx.senders = nil
	target := common.HexToAddress("0x0000000000000000000000000000000000000a11")
	var blocks []*types.Block
	parent := genesis
	for n := uint64(1); n <= 3; n++ {
		h := fx.block.Header()
		h.BlockAccessListHash, h.SlotNumber = nil, nil
		h.Number = *uint256.NewInt(n)
		h.ParentHash, h.Root = parent.Hash(), parent.Root()
		h.Time = parent.Time() + 12
		h.BaseFee = misc.CalcBaseFee(fx.config, parent.Header())
		h.GasUsed = 0
		parent = types.NewBlock(h, nil, nil, nil, []*types.Withdrawal{}, nil)
		blocks = append(blocks, parent)
	}
	var got []*accountCapture
	var captureErr error
	sink := &accountObserver{address: target, receive: func(c *accountCapture, err error) { got = append(got, c); captureErr = err }}
	verdict, err := fx.execBlocks(t, blocks, fromBlockStart, stages.ModeApplyingBlocks, sink)
	require.NoError(t, err)
	require.Nil(t, verdict)
	require.NoError(t, captureErr)
	require.Len(t, got, 3)
	for i, c := range got {
		require.Equal(t, blocks[i].Hash(), c.hash)
		require.NoError(t, trie.VerifyAccountProof(blocks[i].Root(), c.proof))
	}
	got = nil

	bad := blocks[1].Header()
	bad.ReceiptHash[0] ^= 1
	blocks[1] = blocks[1].WithSeal(bad)
	suffix := blocks[2].Header()
	suffix.ParentHash = blocks[1].Hash()
	blocks[2] = blocks[2].WithSeal(suffix)
	fx.engine = &suffixEngine{Engine: fx.engine, done: make(chan struct{})}
	verdict, err = fx.execBlocks(t, blocks, fromBlockStart, stages.ModeApplyingBlocks, sink)
	require.NoError(t, err)
	require.ErrorContains(t, verdict, "receiptHash mismatch")
	require.Equal(t, blocks[1].Hash(), verdict.Hash)
	require.Empty(t, got)
}

func TestCaptureBatchLimits(t *testing.T) {
	for _, tc := range []struct {
		name    string
		count   int
		last    uint64
		failure string
	}{
		{"full", captureCapacity, captureCapacity, ""},
		{"overflow", captureCapacity + 1, captureCapacity + 1, "capture batch full"},
		{"beyond boundary", 2, 1, "beyond applied block"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var batch captureBatch
			observer := batch.observer(common.Address{}, chain.TestChainOsakaConfig)
			for i := 1; i <= tc.count; i++ {
				n := uint64(i)
				if observer.ready(n) {
					observer.receive(&accountCapture{number: n}, nil)
				}
			}
			require.LessOrEqual(t, len(batch.records), captureCapacity)
			var got []uint64
			var failure error
			batch.release(&accountObserver{receive: func(c *accountCapture, err error) {
				if err != nil {
					failure = err
					return
				}
				got = append(got, c.number)
			}}, tc.last)
			if tc.failure != "" {
				require.ErrorContains(t, failure, tc.failure)
				require.Empty(t, got)
				return
			}
			require.NoError(t, failure)
			require.Len(t, got, tc.count)
			for i, n := range got {
				require.Equal(t, uint64(i+1), n)
			}
		})
	}
}
