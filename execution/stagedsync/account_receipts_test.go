package stagedsync

import (
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/vm"
)

func TestCaptureReceiptChecks(t *testing.T) {
	for _, tc := range []struct {
		name    string
		config  vm.Config
		enabled bool
	}{
		{"checked", vm.Config{}, true},
		{"no receipts", vm.Config{NoReceipts: true}, false},
		{"stateless", vm.Config{StatelessExec: true}, false},
	} {
		t.Run(tc.name, func(t *testing.T) { testCaptureReceipts(t, tc.config, tc.enabled) })
	}
}

// The rules package reads the debug override once at process startup.
func TestCaptureReceiptOverride(t *testing.T) {
	if os.Getenv("EXEC_SKIP_RECEIPT_CHECK") != "true" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.v", "-test.run=^TestCaptureReceiptOverride$")
		cmd.Env = append(os.Environ(), "EXEC_SKIP_RECEIPT_CHECK=true")
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
		require.Contains(t, string(output), "--- PASS: TestCaptureReceiptOverride")
		return
	}
	testCaptureReceipts(t, vm.Config{}, false)
}

func testCaptureReceipts(t *testing.T, config vm.Config, enabled bool) {
	t.Helper()
	for _, variant := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(variant.name, func(t *testing.T) {
			setAheadFlags(t, true)
			t.Cleanup(statecfg.SetCommitmentV3(variant.v3))
			fx := newResumeBALFixture(t)
			fx.vmConfig = config
			receipt, bloom := fx.block.Header(), fx.block.Header()
			receipt.ReceiptHash[0] ^= 1
			bloom.Bloom[0] ^= 1
			target := common.HexToAddress("0x0000000000000000000000000000000000000b22")
			var receiptErr, bloomErr string
			if enabled {
				receiptErr, bloomErr = "receiptHash mismatch", "invalid bloom"
			}
			for _, tc := range []struct {
				name    string
				block   *types.Block
				address common.Address
				reject  string
			}{
				{"valid", fx.block, target, ""},
				{"missing account", fx.block, common.Address{0xff}, ""},
				{"receipt", fx.block.WithSeal(receipt), target, receiptErr},
				{"bloom", fx.block.WithSeal(bloom), target, bloomErr},
				{"BAL", fx.phantomAccountBlock(t), target, "block access list mismatch"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					require.Equal(t, fx.block.Root(), tc.block.Root())
					var ready, received int
					var proof *accountCapture
					var failure error
					sink := &accountObserver{
						address: tc.address,
						ready:   func(uint64) bool { ready++; return true },
						receive: func(c *accountCapture, err error) {
							received++
							proof, failure = c, err
						},
					}
					verdict, err := fx.execBlocks(t, []*types.Block{tc.block}, fromBlockStart, stages.ModeApplyingBlocks, sink)
					require.NoError(t, err)
					if tc.reject != "" {
						require.ErrorContains(t, verdict, tc.reject)
					} else {
						require.Nil(t, verdict)
					}
					switch {
					case !enabled || tc.reject != "":
						require.Zero(t, ready)
						require.Zero(t, received)
					case tc.address != target:
						require.Zero(t, ready)
						require.Equal(t, 1, received)
						require.Nil(t, proof)
						require.Error(t, failure)
					default:
						require.NoError(t, failure)
						require.Equal(t, 1, ready)
						require.Equal(t, 1, received)
						require.NotNil(t, proof)
						require.Equal(t, tc.block.Hash(), proof.hash)
						require.NoError(t, trie.VerifyAccountProof(tc.block.Root(), proof.proof))
					}
				})
			}
		})
	}
}

func TestCaptureReceiptBoundary(t *testing.T) {
	config := chain.TestChainOsakaConfig.Copy()
	var batch captureBatch
	observer := batch.observer(common.Address{}, config)
	require.False(t, observer.ready(0))
	config.ByzantiumBlock = common.NewUint64(2)
	require.False(t, observer.ready(1))
	require.True(t, observer.ready(2))
	require.True(t, observer.ready(3))
}
