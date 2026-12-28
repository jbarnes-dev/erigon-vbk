package stagedsync

import (
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/state"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func TestCaptureAccountProofWithLaterWrite(t *testing.T) {
	for _, tc := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			ctx := t.Context()
			_, tx, sd := setupStepTest(t)
			for n := uint64(0); n <= 2; n++ {
				require.NoError(t, rawdbv3.TxNums.Append(tx, n, n))
			}
			target := common.HexToAddress("0x71518580f36FeCEFfE0721F06bA4703218cD7F63")
			addr := accounts.InternAddress(target)
			acc := accounts.Account{Nonce: 1, Balance: *uint256.NewInt(7), CodeHash: accounts.EmptyCodeHash}
			first := accounts.SerialiseV3(&acc)
			require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, target[:], first, 1, nil))
			root, err := sd.ComputeCommitment(ctx, tx, true, 1, 1, "", nil)
			require.NoError(t, err)
			require.NoError(t, sd.FlushPendingUpdates(tx))
			sdc := sd.GetCommitmentContext()
			want, err := sdc.CaptureAccountProof(ctx, tx, 1, common.BytesToHash(root), target)
			require.NoError(t, err)

			// The apply loop can move ahead while the calculator still owns block 1.
			vm := newRawViewVM(1)
			v := state.Version{TxIndex: 0}
			vm.FlushWrites(newWS().nonce(addr, v, acc.Nonce).bal(addr, v, acc.Balance).codeHash(addr, v, acc.CodeHash).build(), true)
			acc.Nonce++
			second := accounts.SerialiseV3(&acc)
			require.NoError(t, sd.DomainPut(kv.AccountsDomain, tx, target[:], second, 2, first))
			latest, _, err := sd.GetLatest(kv.AccountsDomain, tx, target[:])
			require.NoError(t, err)
			require.Equal(t, second, latest)
			require.NotEqual(t, first, latest)

			reader := &asOfStateReader{
				sd: sd, roTx: tx, txNum: 2, dr: state.NewLayeredDomainReader(sd, tx, nil),
				cur: vm, curTxNum: 1,
			}
			pinned, _, err := reader.Read(kv.AccountsDomain, target[:], 16)
			require.NoError(t, err)
			require.Equal(t, first, pinned)
			sdc.SetStateReader(reader)
			defer sdc.SetStateReader(nil)
			got, err := sdc.CaptureAccountProof(ctx, tx, 1, common.BytesToHash(root), target)
			require.NoError(t, err)
			require.Equal(t, want, got)
			require.Same(t, reader, sdc.StateReader())
			require.Same(t, vm, reader.cur)
		})
	}
}
