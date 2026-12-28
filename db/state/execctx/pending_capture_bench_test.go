package execctx_test

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/rawdbv3"
	"github.com/erigontech/erigon/db/state/execctx"
	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/commitmentdb"
	"github.com/erigontech/erigon/execution/types/accounts"
)

func BenchmarkPendingAccountProof(b *testing.B) {
	for _, tc := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		for _, writes := range []int{32, 512, 8192} {
			for _, mode := range []string{"pending", "flushed"} {
				b.Run(fmt.Sprintf("%s/writes=%d/%s", tc.name, writes, mode), func(b *testing.B) {
					b.Cleanup(statecfg.SetCommitmentV3(tc.v3))
					benchmarkPendingCapture(b, writes, tc.v3, mode == "pending")
				})
			}
		}
	}
}

func benchmarkPendingCapture(b *testing.B, writes int, v3, pending bool) {
	ctx := b.Context()
	db := newTestDb(b, 100)
	tx, err := db.BeginTemporalRw(ctx)
	require.NoError(b, err)
	defer tx.Rollback()
	for n := uint64(0); n <= 2; n++ {
		require.NoError(b, rawdbv3.TxNums.Append(tx, n, n))
	}
	sd, err := execctx.NewSharedDomains(ctx, tx, log.New(), execctx.WithSequentialCommitment())
	require.NoError(b, err)
	defer sd.Close()
	sdc := sd.GetCommitmentContext()
	target := common.HexToAddress("0x71518580f36FeCEFfE0721F06bA4703218cD7F63")
	hash := common.Hash{2}
	// Keep the target and trie shape fixed. Only the number of other accounts
	// changing in block 2 varies between workloads.
	put := func(n uint64, count int) {
		data := accounts.SerialiseV3(&accounts.Account{Nonce: n})
		for i := 1; i <= count; i++ {
			var addr common.Address
			binary.BigEndian.PutUint64(addr[len(addr)-8:], uint64(i))
			require.NoError(b, sd.DomainPut(kv.AccountsDomain, tx, addr[:], data, n, nil))
		}
	}
	sd.SetDeferCommitmentUpdates(false)
	require.NoError(b, sd.DomainPut(kv.AccountsDomain, tx, target[:], accounts.SerialiseV3(&accounts.Account{Nonce: 1}), 1, nil))
	put(1, 8192)
	_, err = sd.ComputeCommitment(ctx, tx, true, 1, 1, "", nil)
	require.NoError(b, err)
	sd.SetDeferCommitmentUpdates(true)
	put(2, writes)
	raw, err := sd.ComputeCommitment(ctx, tx, true, 2, 2, "", nil)
	require.NoError(b, err)
	root := common.BytesToHash(raw)
	p := sdc.PeekPendingUpdate()
	require.NotNil(b, p)
	p.BlockHash = hash
	entries := len(p.Deferred)
	for _, part := range p.Deltas {
		entries += len(part)
	}
	require.Positive(b, entries)
	require.Equal(b, v3, sdc.Trie().Variant() == commitment.VariantCommitmentV3)
	require.Equal(b, v3, p.Deltas != nil)
	sdc.SetStateReader(commitmentdb.NewLatestStateReader(tx, sd, commitmentdb.LatestStateReaderOptions{}))
	defer sdc.SetStateReader(nil)
	before := func() (*accounts.AccProofResult, error) {
		return sdc.CapturePendingAccountProof(ctx, tx, 2, hash, root, target)
	}
	after := func() (*accounts.AccProofResult, error) {
		return sdc.CaptureAccountProof(ctx, tx, 2, root, target)
	}
	want, err := before()
	require.NoError(b, err)
	flushAndCheck := func() {
		require.Same(b, p, sdc.PeekPendingUpdate())
		require.NoError(b, sd.FlushPendingUpdates(tx))
		got, err := after()
		require.NoError(b, err)
		require.Equal(b, want, got)
	}
	capture := before
	if !pending {
		flushAndCheck()
		capture = after
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := capture(); err != nil {
			b.Fatal(err)
		}
	}
	if pending {
		flushAndCheck()
	}
	b.ReportMetric(float64(entries), "entries/block")
	b.ReportMetric(float64(len(want.AccountProof)), "nodes/op")
}
