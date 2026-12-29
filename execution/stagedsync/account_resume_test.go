package stagedsync

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
)

func TestCapturePartialResume(t *testing.T) {
	for _, variant := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(variant.name, func(t *testing.T) {
			setAheadFlags(t, true)
			t.Cleanup(statecfg.SetCommitmentV3(variant.v3))
			dbg.BatchCommitments = false
			observer := common.HexToAddress("0x0000000000000000000000000000000000000b22")
			target := common.HexToAddress("0x0000000000000000000000000000000000000a11")
			fx := newResumeBALFixtureAt(t, observer)
			// Each block reads the balance, adds one and records the new balance
			// in the observer contract. Slot zero must advance from 8 to 9 to 10.
			blocks := fx.assembleResumeChain(t, fx.block.Coinbase(),
				fx.block.Transactions(),
				fx.resumeTransactions(t, observer, target, 3),
				fx.resumeTransactions(t, observer, target, 6),
			)
			require.Equal(t, fx.block.Hash(), blocks[0].Hash())
			for _, tc := range []struct {
				name                       string
				point                      resumePoint
				files, incremental, reject bool
			}{
				{"full", fromBlockStart, false, false, false},
				{"init", afterBlockInit, false, false, false},
				{"tx0", afterTx0, false, false, false},
				{"incremental", afterTx0, false, true, false},
				{"invalid suffix", afterTx0, false, false, true},
				{"end", beforeBlockEnd, false, false, false},
				{"files", afterTx0, true, false, false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					dbg.BALDrivenCommitment = !tc.incremental
					input := blocks
					if tc.reject {
						input = slices.Clone(blocks)
						h := blocks[2].Header()
						h.ReceiptHash[0] ^= 1
						input[2] = blocks[2].WithSeal(h)
					}
					fixture := *fx
					fixture.fromStateFiles = tc.files
					var got []*accountCapture
					sink := &accountObserver{address: observer, receive: func(c *accountCapture, err error) {
						require.NoError(t, err)
						got = append(got, c)
					}}
					verdict, err := fixture.execBlocks(t, input, tc.point, stages.ModeApplyingBlocks, sink)
					require.NoError(t, err)
					if tc.reject {
						require.ErrorContains(t, verdict, "receiptHash mismatch")
						require.Equal(t, input[2].Hash(), verdict.Hash)
						require.Empty(t, got)
						return
					}
					require.Nil(t, verdict)
					want := blocks
					if tc.point != fromBlockStart {
						want = blocks[1:]
					}
					require.Len(t, got, len(want))
					for i, b := range want {
						c := got[i]
						require.Equal(t, b.NumberU64(), c.number)
						require.Equal(t, b.Hash(), c.hash)
						require.Equal(t, b.ParentHash(), c.parent)
						require.Equal(t, b.Root(), c.root)
						require.Equal(t, observer, c.proof.Address)
						require.NoError(t, trie.VerifyAccountProof(b.Root(), c.proof))
						require.Equal(t, common.Hash{31: byte(7 + c.number)}, c.words[crypto.Keccak256Hash(make([]byte, 32))])
					}
				})
			}
		})
	}
}
