package jsonrpc

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/state/statecfg"
	"github.com/erigontech/erigon/execution/chain"
	"github.com/erigontech/erigon/execution/commitment"
)

func BenchmarkCaptureAccountProof(b *testing.B) {
	for _, tc := range []struct {
		name string
		v3   bool
	}{{"legacy", false}, {"v3", true}} {
		b.Run(tc.name, func(b *testing.B) {
			b.Cleanup(statecfg.SetCommitmentV3(tc.v3))
			m, _, contract, _ := chainWithDeployedContractAndConfig(b, chain.TestChainBerlinConfig)
			api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
			ctx := b.Context()
			tx, err := m.DB.BeginTemporalRo(ctx)
			require.NoError(b, err)
			defer tx.Rollback()
			const height = 6
			header, err := api._blockReader.HeaderByNumber(ctx, tx, height)
			require.NoError(b, err)
			require.NotNil(b, header)
			domains, err := newSnapshotCommitmentDomains(ctx, tx, m.Log)
			require.NoError(b, err)
			defer domains.Close()
			sdc := domains.GetCommitmentContext()
			require.Equal(b, tc.v3, sdc.Trie().Variant() == commitment.VariantCommitmentV3)

			// Warm the path once so setup and the first read stay outside the timer.
			proof, err := sdc.CaptureAccountProof(ctx, tx, height, header.Root, contract)
			require.NoError(b, err)
			size := 0
			for _, node := range proof.AccountProof {
				size += len(node)
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := sdc.CaptureAccountProof(ctx, tx, height, header.Root, contract); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(len(proof.AccountProof)), "nodes/op")
			b.ReportMetric(float64(size), "proof-bytes/op")
		})
	}
}
