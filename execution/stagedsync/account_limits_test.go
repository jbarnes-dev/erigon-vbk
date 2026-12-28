package stagedsync

import (
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/datadir"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/rawdb/rawtemporaldb"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/protocol/misc"
	"github.com/erigontech/erigon/execution/protocol/params"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/state/genesiswrite"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
)

// The block-start system call stores NUMBER at slot zero. Build reference
// roots independently from the allocation, without using the execution DB.
func captureLimitBlocks(t *testing.T, count int) (*resumeBALFixture, []*types.Block) {
	t.Helper()
	fx := newResumeBALFixture(t)
	fx.config.AmsterdamTime = nil
	fx.senders = nil
	target := params.BeaconRootsAddress.Value()
	contract := fx.alloc[target]
	contract.Code = []byte{byte(vm.NUMBER), byte(vm.PUSH1), 0, byte(vm.SSTORE), byte(vm.STOP)}
	fx.alloc[target] = contract
	reference := func() *types.Block {
		block, s, err := genesiswrite.GenesisToBlock(&types.Genesis{Config: fx.config, GasLimit: 30_000_000, Alloc: fx.alloc})
		require.NoError(t, err)
		s.Close()
		return block
	}
	fx.genesis = reference()
	parent := fx.genesis
	blocks := make([]*types.Block, count)
	for i := range blocks {
		n := uint64(i + 1)
		contract.Storage = map[common.Hash]common.Hash{{}: uint256.NewInt(n).Bytes32()}
		fx.alloc[target] = contract
		h := fx.block.Header()
		h.BlockAccessListHash, h.SlotNumber = nil, nil
		h.Number.SetUint64(n)
		h.ParentHash, h.Root = parent.Hash(), reference().Root()
		h.Time = parent.Time() + 12
		h.BaseFee = misc.CalcBaseFee(fx.config, parent.Header())
		h.GasUsed = 0
		parent = types.NewBlock(h, nil, nil, nil, []*types.Withdrawal{}, nil)
		blocks[i] = parent
	}
	contract.Storage = nil
	fx.alloc[target] = contract
	return fx, blocks
}

func TestCaptureExecutionLimits(t *testing.T) {
	for _, variant := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(variant.name, func(t *testing.T) {
			setAheadFlags(t, false)
			t.Cleanup(statecfg.SetCommitmentV3(variant.v3))
			dbg.BatchCommitments = false
			fx, blocks := captureLimitBlocks(t, 2*captureCapacity+3)
			for _, limit := range []int{captureCapacity, captureCapacity + 1, 2*captureCapacity + 1} {
				t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
					runCaptureLimit(t, fx, blocks, limit)
				})
			}
			t.Run("mid-block resume", func(t *testing.T) {
				dbg.BALDrivenCommitment = true
				defer func() { dbg.BALDrivenCommitment = false }()
				partial := newResumeBALFixture(t)
				target := common.HexToAddress("0x0000000000000000000000000000000000000b22")
				for _, point := range []resumePoint{fromBlockStart, afterBlockInit, afterTx0, beforeBlockEnd} {
					var got []*accountCapture
					sink := &accountObserver{address: target, receive: func(c *accountCapture, err error) {
						require.NoError(t, err)
						got = append(got, c)
					}}
					verdict, err := partial.execBlocks(t, []*types.Block{partial.block}, point, stages.ModeApplyingBlocks, sink)
					require.NoError(t, err)
					require.Nil(t, verdict)
					if point == fromBlockStart {
						require.Len(t, got, 1)
						require.NoError(t, trie.VerifyAccountProof(partial.block.Root(), got[0].proof))
					} else {
						require.Empty(t, got, "resume point %d", point)
					}
				}
			})
			t.Run("invalid suffix", func(t *testing.T) {
				bad := slices.Clone(blocks)
				last := len(bad) - 1
				header := bad[last].Header()
				header.ReceiptHash[0] ^= 1
				bad[last] = bad[last].WithSeal(header)
				callbacks := 0
				sink := &accountObserver{address: params.BeaconRootsAddress.Value(), receive: func(*accountCapture, error) { callbacks++ }}
				verdict, err := fx.execBlocks(t, bad, fromBlockStart, stages.ModeApplyingBlocks, sink)
				require.NoError(t, err)
				require.ErrorContains(t, verdict, "receiptHash mismatch")
				require.Equal(t, bad[last].Hash(), verdict.Hash)
				require.Zero(t, callbacks)
			})
			t.Run("receipt boundary", func(t *testing.T) {
				// Only the final 16 blocks have receipt-root checks enabled.
				mixed := *fx
				mixed.config = fx.config.Copy()
				skip := len(blocks) - captureCapacity
				mixed.config.ByzantiumBlock = common.NewUint64(uint64(skip + 1))
				var got []*accountCapture
				sink := &accountObserver{address: params.BeaconRootsAddress.Value(), receive: func(c *accountCapture, err error) {
					require.NoError(t, err)
					got = append(got, c)
				}}
				verdict, err := mixed.execBlocks(t, blocks, fromBlockStart, stages.ModeApplyingBlocks, sink)
				require.NoError(t, err)
				require.Nil(t, verdict)
				require.Len(t, got, captureCapacity)
				for i, c := range got {
					require.Equal(t, blocks[i+skip].Hash(), c.hash)
					require.NoError(t, trie.VerifyAccountProof(blocks[i+skip].Root(), c.proof))
				}
			})
		})
	}
}

// Each cycle should capture every height from firstProof through to, unless
// that set overflows the observer. Execution can start before firstProof.
type captureCycle struct {
	to, firstProof uint64
	tinyBudget     bool
	wrongRoot      uint64 // inject a bad root here. Set to=0 for a rejected cycle.
}

func TestCaptureByteBudget(t *testing.T) {
	previousStop := dbg.StopAfterBlock
	t.Cleanup(func() { dbg.StopAfterBlock = previousStop })
	dbg.StopAfterBlock = 0
	for _, variant := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(variant.name, func(t *testing.T) {
			setAheadFlags(t, false)
			t.Cleanup(statecfg.SetCommitmentV3(variant.v3))
			fx, blocks := captureLimitBlocks(t, 12)
			// With a two-block reorg depth, changesets start at height 10.
			// The coalesced prefix has a single verified root at height 9.
			for _, tc := range []struct {
				name       string
				batch, bal bool
				cycles     []captureCycle
			}{
				{"normal budget", true, false, []captureCycle{{to: 12, firstProof: 9}}},
				{"normal budget with BAL flag", true, true, []captureCycle{{to: 12, firstProof: 9}}},
				{"normal budget per block", false, false, []captureCycle{{to: 12, firstProof: 1}}},
				{"reject and retry", true, false, []captureCycle{{wrongRoot: 9}, {to: 12, firstProof: 9}}},
				{"coalesced", true, false, []captureCycle{{to: 1, firstProof: 1, tinyBudget: true}, {to: 12, firstProof: 9}}},
				{"catch up without BAL sidecar", true, true, []captureCycle{{to: 2, firstProof: 2, tinyBudget: true}, {to: 12, firstProof: 9}}},
				{"per block", false, false, []captureCycle{{to: 1, firstProof: 1, tinyBudget: true}, {to: 12, firstProof: 2}}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					dbg.BatchCommitments, dbg.BALDrivenCommitment = tc.batch, tc.bal
					runCaptureCycles(t, fx, blocks, 0, tc.cycles)
				})
			}
		})
	}
}

func runCaptureLimit(t *testing.T, fx *resumeBALFixture, blocks []*types.Block, limit int) {
	t.Helper()
	var cycles []captureCycle
	for from := uint64(1); from <= uint64(len(blocks)); from += uint64(limit) {
		cycles = append(cycles, captureCycle{to: min(from+uint64(limit)-1, uint64(len(blocks))), firstProof: from})
	}
	runCaptureCycles(t, fx, blocks, uint(limit), cycles)
}

func runCaptureCycles(t *testing.T, fx *resumeBALFixture, blocks []*types.Block, limit uint, cycles []captureCycle) {
	t.Helper()
	ctx := t.Context()
	target := params.BeaconRootsAddress.Value()
	key := dbutils.GenerateStoragePlainKey(target, common.Hash{})
	slot := crypto.Keccak256Hash(make([]byte, 32))
	db := newResumeTestDB(t)
	fx.seed(t, db, fromBlockStart)
	headers := map[uint64]*types.Header{0: fx.genesis.Header()}
	require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
		for _, b := range blocks {
			n := b.NumberU64()
			headers[n] = b.Header()
			// Each empty block has only its start and end tasks.
			if err := rawdbv3.TxNums.Append(tx, n, 2*n+1); err != nil {
				return err
			}
		}
		return nil
	}))
	cfg := fx.executionConfig(t, db, datadir.New(t.TempDir()), blocks[0])
	cfg.syncCfg.LoopBlockLimit = limit
	if dbg.BatchCommitments {
		cfg.syncCfg.MaxReorgDepth = 2
		cfg.syncCfg.KeepExecutionProofs = false
		cfg.syncCfg.AlwaysGenerateChangesets = false
	}
	normalBudget := cfg.batchSize
	end := uint64(len(blocks))
	run := func(from uint64, cycle captureCycle) {
		t.Helper()
		to := cycle.to
		rw, err := db.BeginTemporalRw(ctx)
		require.NoError(t, err)
		defer rw.Rollback()
		logger := log.New()
		domains, err := execctx.NewSharedDomains(ctx, rw, logger, execctx.WithParaTrieDB(db))
		require.NoError(t, err)
		defer domains.Close()
		lastTx, lastBlock, err := domains.SeekCommitment(ctx, rw)
		require.NoError(t, err)
		require.Equal(t, from-1, lastBlock)
		require.Equal(t, 2*from-1, lastTx)
		input, maxTx, offset, start, err := restoreTxNum(ctx, &cfg, rw, lastTx, end)
		require.NoError(t, err)
		require.Equal(t, from, start)
		require.Equal(t, 2*from, input)
		require.Equal(t, 2*end+1, maxTx)
		require.Zero(t, offset)
		domains.SetTxNum(input)
		cfg.batchSize = normalBudget
		if limit == 0 && from == 1 {
			// Charge the receipt metadata for the preceding empty block before
			// dispatch. The cut then cannot depend on apply goroutine timing.
			var receipts rawtemporaldb.ReceiptWriter
			require.NoError(t, receipts.AppendMetadata(domains.AsPutDel(rw), 0, 0, 0, lastTx))
		}
		if cycle.tinyBudget {
			cfg.batchSize = 1
			require.Greater(t, domains.Size(), cfg.batchSize.Bytes())
		}
		var captures []*accountCapture
		var failures []error
		cfg.capture = &accountObserver{address: target, receive: func(c *accountCapture, err error) {
			if err != nil {
				require.Nil(t, c)
				failures = append(failures, err)
				return
			}
			captures = append(captures, c)
		}}
		rng := execRange{blockNum: start, initialTxNum: lastTx, inputTxNum: input, maxBlockNum: end}
		src := &multiBlockSource{blocks: blocks[start-1:], headers: headers}
		if cycle.wrongRoot != 0 {
			invalidateCaptureRoot(src, start, cycle.wrongRoot)
		}
		var source blockSource = src
		runCfg := cfg
		withBAL := blocks[0].BlockAccessListSidecar() != nil
		if withBAL {
			balSrc := captureBALSource{multiBlockSource: src}
			if cycle.tinyBudget {
				balSrc.dispatched = make(chan struct{})
				runCfg.engine = &captureDispatchEngine{Engine: cfg.engine, dispatched: balSrc.dispatched}
			}
			source = balSrc
		}
		before := ComputedAheadCountForTest()
		out, err := ExecV3(ctx, runCfg, domains, rw, stages.ModeApplyingBlocks, true, "limit", rng, source, logger)
		require.NoError(t, err)
		if withBAL && to != 0 {
			ahead := ComputedAheadCountForTest() - before
			if cycle.tinyBudget {
				require.GreaterOrEqual(t, src.i, 4)
				require.Equal(t, int64(2), ahead)
			} else {
				// Heights 1–3 precede the changeset window. Inside the
				// window scheduling can select the incremental path.
				require.GreaterOrEqual(t, ahead, 4-int64(from))
			}
		}
		if to == 0 {
			require.NotNil(t, out.verdict)
			require.ErrorIs(t, out.verdict, ErrWrongTrieRoot)
			require.Equal(t, cycle.wrongRoot, out.verdict.Number)
			require.Equal(t, src.blocks[cycle.wrongRoot-start].Hash(), out.verdict.Hash)
			require.Nil(t, out.exhausted)
			require.Empty(t, captures)
			require.Empty(t, failures)
			return
		}
		require.Nil(t, out.verdict)
		require.Equal(t, to, out.lastCommittedBlockNum)
		if to < end {
			require.NotNil(t, out.exhausted)
			require.Equal(t, from, out.exhausted.From)
			require.Equal(t, to, out.exhausted.To)
		} else {
			require.Nil(t, out.exhausted)
		}
		require.GreaterOrEqual(t, cycle.firstProof, from)
		require.LessOrEqual(t, cycle.firstProof, to)
		if to-cycle.firstProof+1 > captureCapacity {
			require.Empty(t, captures)
			require.Len(t, failures, 1)
			require.ErrorContains(t, failures[0], fmt.Sprintf("capture batch full at block %d", cycle.firstProof+captureCapacity))
		} else {
			require.Empty(t, failures)
			require.Len(t, captures, int(to-cycle.firstProof+1))
			for i, c := range captures {
				n := cycle.firstProof + uint64(i)
				b := blocks[n-1]
				require.Equal(t, n, c.number)
				require.Equal(t, b.Hash(), c.hash)
				require.Equal(t, b.ParentHash(), c.parent)
				require.Equal(t, b.Root(), c.root)
				require.Equal(t, target, c.proof.Address)
				require.NoError(t, trie.VerifyAccountProof(b.Root(), c.proof))
				require.Equal(t, common.Hash(uint256.NewInt(n).Bytes32()), c.words[slot])
			}
		}
		require.NoError(t, domains.Flush(ctx, out.applyTx))
		value, _, err := out.applyTx.GetLatest(kv.StorageDomain, key, kv.GetLatestOptions{})
		require.NoError(t, err)
		require.Equal(t, uint256.NewInt(to).Bytes(), value)
		require.NoError(t, out.applyTx.Commit())
	}
	from := uint64(1)
	for _, cycle := range cycles {
		run(from, cycle)
		if cycle.to != 0 {
			from = cycle.to + 1
		}
	}
	ro, err := db.BeginTemporalRo(ctx)
	require.NoError(t, err)
	defer ro.Rollback()
	value, _, err := ro.GetLatest(kv.StorageDomain, key, kv.GetLatestOptions{})
	require.NoError(t, err)
	require.Equal(t, uint256.NewInt(end).Bytes(), value)
	domains, err := execctx.NewSharedDomains(ctx, ro, log.New(), execctx.WithParaTrieDB(db))
	require.NoError(t, err)
	defer domains.Close()
	lastTx, lastBlock, err := domains.SeekCommitment(ctx, ro)
	require.NoError(t, err)
	require.Equal(t, end, lastBlock)
	require.Equal(t, 2*end+1, lastTx)
	_, maxTx, _, _, err := restoreTxNum(ctx, &cfg, ro, lastTx, end)
	require.NoError(t, err)
	require.Zero(t, maxTx)
}

func invalidateCaptureRoot(src *multiBlockSource, start, height uint64) {
	// Keep the suffix parent-linked and the original range intact for retry.
	src.blocks = slices.Clone(src.blocks)
	src.headers = maps.Clone(src.headers)
	for i := height - start; i < uint64(len(src.blocks)); i++ {
		header := src.blocks[i].Header()
		if header.Number.Uint64() == height {
			header.Root[0] ^= 1
		} else {
			header.ParentHash = src.blocks[i-1].Hash()
		}
		src.blocks[i] = src.blocks[i].WithSeal(header)
		src.headers[start+i] = src.blocks[i].Header()
	}
}
