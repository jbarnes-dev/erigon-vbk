package stagedsync

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/dbg"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/state/changeset"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestCaptureAccountProofCalculator(t *testing.T) {
	for _, tc := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			testCalculatorCapture(t, tc.v3, false)
			t.Run("capture-error", func(t *testing.T) { testCalculatorCapture(t, tc.v3, true) })
		})
	}
}

func testCalculatorCapture(t *testing.T, v3, failFirst bool) {
	ctx := t.Context()
	_, refTx, ref := setupStepTest(t)
	db, tx, sd := setupStepTest(t)
	for n := uint64(0); n <= 2; n++ {
		require.NoError(t, rawdbv3.TxNums.Append(refTx, n, n))
		require.NoError(t, rawdbv3.TxNums.Append(tx, n, n))
	}
	ref.SetDeferCommitmentUpdates(false)
	sd.SetDeferCommitmentUpdates(true)
	sdc := sd.GetCommitmentContext()
	// Block 1 computes in isolation. Block 2 owns a hash-routed changeset.
	cc, out := newAheadCalculator(t, sd, db, 2)
	cc.forcePerBlockCompute = true
	target := common.HexToAddress("0x71518580f36FeCEFfE0721F06bA4703218cD7F63")
	var first *accounts.AccProofResult
	var firstRoot common.Hash
	for n := uint64(1); n <= 2; n++ {
		hash := common.Hash{byte(n)}
		cs := &changeset.StateChangeSet{}
		if n == 2 {
			sd.SavePastChangesetAccumulator(hash, n, cs)
		}
		ws := newWS()
		v := state.Version{TxIndex: 0}
		// Change only other accounts in block 2. The delegator still needs a new path.
		for i := range byte(16) {
			a := common.Address{i}
			if i == 0 {
				if n == 2 {
					continue
				}
				a = target
			}
			acc := accounts.Account{Nonce: n, Balance: *uint256.NewInt(n + uint64(i)), CodeHash: accounts.EmptyCodeHash}
			data := accounts.SerialiseV3(&acc)
			require.NoError(t, ref.DomainPut(kv.AccountsDomain, refTx, a[:], data, n, nil))
			require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, a[:], data, n, nil))
			addr := accounts.InternAddress(a)
			ws.nonce(addr, v, n).bal(addr, v, acc.Balance).codeHash(addr, v, acc.CodeHash)
		}
		raw, err := ref.ComputeCommitment(ctx, refTx, true, n, n, "", nil)
		require.NoError(t, err)
		root := common.BytesToHash(raw)
		want, err := ref.GetCommitmentContext().CaptureAccountProof(ctx, refTx, n, root, target)
		require.NoError(t, err)

		var observed *accounts.AccProofResult
		cc.observer = &accountObserver{address: target, receive: func(c *accountCapture, err error) {
			require.NoError(t, err)
			require.Nil(t, observed)
			require.Equal(t, n, c.number)
			require.Equal(t, hash, c.hash)
			require.Equal(t, root, c.root)
			require.Empty(t, c.words)
			require.NotNil(t, cc.asOfReader.cur)
			observed = c.proof
		}}
		var captureErr error
		if failFirst && n == 1 {
			cc.observer = &accountObserver{address: common.Address{0xff}, receive: func(c *accountCapture, err error) {
				require.Nil(t, c)
				captureErr = err
			}}
		}
		cc.handleMessage(ctx, recordTx(newRawViewVM(n), n, hash, n, &chain.Rules{}, ws.build()))
		cc.handleMessage(ctx, &blockResult{BlockNum: n, BlockHash: hash, StateRoot: root, lastTxNum: n})
		require.NoError(t, cc.computeErr)
		require.Equal(t, n, cc.lastComputedBlock)
		if len(out) > 0 {
			res := <-out
			require.NoError(t, res.err)
			t.Fatalf("unexpected publication for block %d", res.blockNum)
		}
		if failFirst && n == 1 {
			require.ErrorContains(t, captureErr, "absent")
			first, firstRoot = want, root
			continue
		}
		require.Equal(t, want, observed)
		t.Logf("block=%d pending=%t observed=%d nodes", n, sdc.HasPendingUpdate(), len(observed.AccountProof))
		if n == 1 {
			require.False(t, sdc.HasPendingUpdate())
		} else {
			pending := sdc.PeekPendingUpdate()
			require.NotNil(t, pending)
			require.Equal(t, v3, pending.Deltas != nil)
			if !v3 {
				require.NotEmpty(t, pending.Deferred)
			}
			_, wrong := sdc.CapturePendingAccountProof(ctx, tx, n, common.Hash{0xff}, root, target)
			require.ErrorContains(t, wrong, "pending block mismatch")
			require.Equal(t, hash, pending.BlockHash)
			_, err = sdc.CaptureAccountProof(ctx, tx, n, root, target)
			require.ErrorContains(t, err, "pending")
			require.Same(t, pending, sdc.PeekPendingUpdate())
			// Simulate the executor's flush before observing the saved state.
			require.NoError(t, sd.FlushPendingUpdates(tx))
			require.Positive(t, cs.Diffs[kv.CommitmentDomain].Len())
		}
		before := cs.Diffs[kv.CommitmentDomain].Len()
		got, err := sdc.CaptureAccountProof(ctx, tx, n, root, target)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.Equal(t, observed, got)
		require.Equal(t, before, cs.Diffs[kv.CommitmentDomain].Len())
		if n == 1 {
			first, firstRoot = observed, root
			continue
		}
		require.NotEqual(t, firstRoot, root)
		require.Equal(t, first.StorageHash, got.StorageHash)
		require.NotEqual(t, first.AccountProof, got.AccountProof)
		require.NoError(t, trie.VerifyAccountProof(firstRoot, first))
	}
}

func TestCaptureAccountProofCalculatorSkipsUnverified(t *testing.T) {
	for _, tc := range []struct {
		name    string
		partial bool
		v3      bool
	}{{"legacy/wrong-root", false, false}, {"legacy/partial", true, false}, {"v3/wrong-root", false, true}, {"v3/partial", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			ctx := t.Context()
			db, tx, sd := setupStepTest(t)
			cc, out := newAheadCalculator(t, sd, db, 5)
			cc.forcePerBlockCompute = true
			cc.observer = &accountObserver{receive: func(*accountCapture, error) {
				t.Fatal("unverified block reached capture")
			}}
			a := common.Address{1}
			hash := common.Hash{2}
			acc := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(7), CodeHash: accounts.EmptyCodeHash}
			require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, a[:], accounts.SerialiseV3(&acc), 1, nil))
			writes := nonceBalanceWrites(accounts.InternAddress(a), acc.Nonce, acc.Balance)
			cc.handleMessage(ctx, recordTx(newRawViewVM(1), 1, hash, 1, &chain.Rules{}, writes))
			cc.handleMessage(ctx, newTestBlockResult(1, hash, 1, tc.partial))
			require.NoError(t, cc.computeErr)
			require.Equal(t, uint64(1), cc.lastComputedBlock)
			if tc.partial {
				require.Empty(t, out)
			} else {
				require.Len(t, out, 1)
				require.ErrorIs(t, (<-out).err, ErrWrongTrieRoot)
			}
		})
	}
}

func TestCaptureSkipsPartialBatch(t *testing.T) {
	for _, tc := range []struct {
		name   string
		window uint64
	}{{"boundary", 2}, {"on request", 3}} {
		t.Run(tc.name, func(t *testing.T) {
			setAheadFlags(t, false)
			dbg.BatchCommitments = true
			ctx := t.Context()
			db, tx, sd := setupStepTest(t)
			_, refTx, ref := setupStepTest(t)
			ref.SetDeferCommitmentUpdates(false)
			target := common.Address{1}
			acc := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(7), CodeHash: accounts.EmptyCodeHash}
			data := accounts.SerialiseV3(&acc)
			require.NoError(t, ref.DomainPut(kv.AccountsDomain, refTx, target[:], data, 1, nil))
			raw, err := ref.ComputeCommitment(ctx, refTx, true, 1, 1, "", nil)
			require.NoError(t, err)
			sd.SetDeferCommitmentUpdates(true)
			require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, target[:], data, 1, nil))
			cc, out := newAheadCalculator(t, sd, db, tc.window)
			cc.observer = &accountObserver{address: target, receive: func(*accountCapture, error) { t.Fatal("partial batch reached capture") }}
			hash := common.Hash{2}
			writes := nonceBalanceWrites(accounts.InternAddress(target), acc.Nonce, acc.Balance)
			cc.handleMessage(ctx, recordTx(newRawViewVM(1), 1, hash, 1, &chain.Rules{}, writes))
			result := newTestBlockResult(1, hash, 1, true)
			result.StateRoot = common.BytesToHash(raw)
			cc.handleMessage(ctx, result)
			if tc.window == 3 {
				require.False(t, cc.hasComputed)
				cc.handleMessage(ctx, &commitComputeRequest{})
				require.Len(t, out, 1)
				require.Equal(t, raw, (<-out).rootHash)
			}
			require.True(t, cc.hasComputed)
			require.NoError(t, cc.computeErr)
			require.Empty(t, out)
		})
	}
}
