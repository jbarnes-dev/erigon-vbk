package jsonrpc

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/rpc"
)

func TestCaptureAccountProofMatchesLatest(t *testing.T) {
	runCommitmentV3Tests(t, func(t *testing.T, v3 bool) {
		m, _, contract, _ := chainWithDeployedContract(t)
		requireCommitmentVariant(t, m, v3)
		ctx := t.Context()
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
			return rawdb.WriteDBCommitmentHistoryEnabled(tx, false)
		}))
		api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
		_, err := api.GetProof(ctx, contract, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(1)))
		requirePrunedProofError(t, err)
		want, err := api.GetProof(ctx, contract, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber)))
		require.NoError(t, err)

		tx, err := m.DB.BeginTemporalRo(ctx)
		require.NoError(t, err)
		defer tx.Rollback()
		const height = 6
		header, err := api._blockReader.HeaderByNumber(ctx, tx, height)
		require.NoError(t, err)
		require.NotNil(t, header)
		domains, err := newSnapshotCommitmentDomains(ctx, tx, m.Log)
		require.NoError(t, err)
		defer domains.Close()
		got, err := domains.GetCommitmentContext().CaptureAccountProof(ctx, tx, height, header.Root, contract)
		require.NoError(t, err)
		require.Equal(t, want, got)
	})
}
