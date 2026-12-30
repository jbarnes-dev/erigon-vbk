package jsonrpc

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/prune"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

type archiveFinality struct{ header vbkarchive.Header }

func (archiveFinality) ChainId() hexutil.Uint64                      { return 1 }
func (f archiveFinality) GetHeaderByNumber(string) vbkarchive.Header { return f.header }

// Give a historical header a synthetic head and disable native commitment history.
func archiveProofChain(t *testing.T, h *types.Header) (*execmoduletester.ExecModuleTester, *types.Header, *types.Header) {
	t.Helper()
	ctx := t.Context()
	n := h.Number.Uint64()
	successor := types.CopyHeader(h)
	successor.Number.SetUint64(n + 1)
	successor.ParentHash = h.Hash()
	head := types.CopyHeader(successor)
	head.Number.SetUint64(n + 2)
	head.ParentHash = successor.Hash()
	side := types.CopyHeader(h)
	side.Time++
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(chainspec.MainnetGenesisBlock()), execmoduletester.WithoutSystemContracts())
	require.Equal(t, chainspec.Mainnet.GenesisHash, m.Genesis.Hash())
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		for _, header := range []*types.Header{h, successor, head} {
			if writeErr := rawdb.WriteHeader(tx, header); writeErr != nil {
				return writeErr
			}
			if writeErr := rawdb.WriteCanonicalHash(tx, header.Hash(), header.Number.Uint64()); writeErr != nil {
				return writeErr
			}
		}
		if writeErr := rawdb.WriteHeader(tx, side); writeErr != nil {
			return writeErr
		}
		rawdb.WriteForkchoiceHead(tx, head.Hash())
		rawdb.WriteForkchoiceFinalized(tx, h.Hash())
		if writeErr := rawdb.WriteDBCommitmentHistoryEnabled(tx, false); writeErr != nil {
			return writeErr
		}
		return stages.SaveStageProgress(tx, stages.Execution, n+2)
	}))
	return m, successor, side
}

func TestGetProofArchive(t *testing.T) {
	ctx := t.Context()
	var f struct {
		Header vbkarchive.Header
		Proof  accounts.AccProofResult
		Slots  map[common.Hash]common.Hash
	}
	data, err := os.ReadFile("../../internal/vbkarchive/testdata/launch.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &f))
	// Keep the real launch state root and use a synthetic chain around it.
	n := uint64(f.Header.Number)
	h := &types.Header{Number: *uint256.NewInt(n), ParentHash: f.Header.ParentHash, Root: f.Header.StateRoot}
	f.Header.Hash = h.Hash()
	m, successor, side := archiveProofChain(t, h)
	api := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
	addr := f.Proof.Address
	number := bnhPtr(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(n)))
	_, err = api.GetProof(ctx, addr, nil, number)
	requirePrunedProofError(t, err)
	path := t.TempDir()
	func() {
		db, openErr := vbkarchive.Open(ctx, path)
		require.NoError(t, openErr)
		defer db.Close()
		require.NoError(t, vbkarchive.RepairInventory(ctx, db, f.Header, &f.Proof, f.Slots))
		server := rpc.NewServer(1, false, false, false, log.New(), 0)
		defer server.Stop()
		require.NoError(t, server.RegisterName("eth", archiveFinality{f.Header}))
		client := rpc.DialInProc(server, log.New())
		defer client.Close()
		last, advanceErr := vbkarchive.Advance(ctx, db, client, 1)
		require.NoError(t, advanceErr)
		require.Equal(t, n, last)
	}()
	ro, err := vbkarchive.OpenReadOnly(ctx, path)
	require.NoError(t, err)
	defer ro.Close()
	api.proofArchive = ro
	full := common.Hash{31: 5}
	keys := StorageKeys{{5}, {3, 231}, full[:], {0, 5}}
	for _, sel := range []*rpc.BlockNumberOrHash{number, bnhPtr(rpc.BlockNumberOrHashWithHash(h.Hash(), true)), bnhPtr(rpc.BlockNumberOrHashWithHash(h.Hash(), false)), bnhPtr(rpc.BlockNumberOrHashWithNumber(rpc.FinalizedBlockNumber))} {
		p, proofErr := api.GetProof(ctx, addr, keys, sel)
		require.NoError(t, proofErr)
		require.Equal(t, f.Proof.AccountProof, p.AccountProof)
		require.NoError(t, trie.VerifyAccountProof(h.Root, p))
		require.Len(t, p.StorageProof, len(keys))
		for i, s := range p.StorageProof {
			want := f.Proof.StorageProof[0]
			if i == 1 {
				want = f.Proof.StorageProof[1]
			}
			want.Key = []string{"0x5", "0x3e7", full.Hex(), "0x5"}[i]
			require.Equal(t, want, s)
			require.NoError(t, trie.VerifyStorageProof(p.StorageHash, s))
		}
	}

	t.Run("native latest", func(t *testing.T) {
		chain, bank, _, _ := chainWithDeployedContract(t)
		native := newEthApiForTest(newBaseApiForTest(chain), chain.DB, nil, nil)
		latest := bnhPtr(rpc.BlockNumberOrHashWithNumber(rpc.LatestBlockNumber))
		want, nativeErr := native.GetProof(ctx, bank, nil, latest)
		require.NoError(t, nativeErr)
		require.NotNil(t, want)
		native.proofArchive = ro
		got, nativeErr := native.GetProof(ctx, bank, nil, latest)
		require.NoError(t, nativeErr)
		require.Equal(t, want, got)
		_, strictErr := native.resolveProof(ctx, bank, nil, latest, true)
		require.ErrorContains(t, strictErr, "no published archive proof")
	})
	t.Run("loopback", func(t *testing.T) {
		local := newEthApiForTest(newBaseApiForTest(m), m.DB, nil, nil)
		testArchiveHTTPLoopback(t, local, ro, addr, n, f.Proof)
	})

	t.Run("wire encoding", func(t *testing.T) {
		server := rpc.NewServer(1, false, false, false, log.New(), 0)
		defer server.Stop()
		require.NoError(t, server.RegisterName("eth", api))
		client := rpc.DialInProc(server, log.New())
		defer client.Close()
		var got accounts.AccProofResult
		require.NoError(t, client.CallContext(ctx, &got, "eth_getProof", addr, []string{"0x5", full.Hex(), "0x005", "0x3e7"}, rpc.BlockNumberOrHashWithHash(h.Hash(), true)))
		require.Len(t, got.StorageProof, 4)
		for i, k := range []string{"0x5", full.Hex(), "0x5", "0x3e7"} {
			require.Equal(t, k, got.StorageProof[i].Key)
		}
		var accountOnly json.RawMessage
		require.NoError(t, client.CallContext(ctx, &accountOnly, "eth_getProof", addr, []string{}, hexutil.EncodeUint64(n)))
		require.Contains(t, string(accountOnly), `"storageProof":[]`)
	})
	t.Run("reject invalid requests", func(t *testing.T) {
		for _, canonical := range []bool{false, true} {
			p, lookupErr := api.GetProof(ctx, addr, nil, bnhPtr(rpc.BlockNumberOrHashWithHash(side.Hash(), canonical)))
			require.Nil(t, p)
			require.ErrorAs(t, lookupErr, &rpchelper.NonCanonicalHashError{})
		}
		p, lookupErr := api.GetProof(ctx, addr, nil, bnhPtr(rpc.BlockNumberOrHashWithNumber(rpc.PendingBlockNumber)))
		require.Nil(t, p)
		require.ErrorIs(t, lookupErr, errPendingStateNotSupported)
		for _, invalid := range []StorageKeys{make(StorageKeys, maxGetProofKeys+1), {{1}, make(hexutil.Bytes, 33)}} {
			p, lookupErr = api.GetProof(ctx, addr, invalid, number)
			require.Nil(t, p)
			var coded rpc.Error
			require.ErrorAs(t, lookupErr, &coded)
			require.Equal(t, rpc.ErrCodeInvalidParams, coded.ErrorCode())
		}
	})
	miss := func(t *testing.T, address common.Address, sel *rpc.BlockNumberOrHash) {
		t.Helper()
		got, lookupErr := api.GetProof(ctx, address, nil, sel)
		require.Nil(t, got)
		requirePrunedProofError(t, lookupErr)
	}
	t.Run("other account", func(t *testing.T) { miss(t, common.Address{42}, number) })
	t.Run("wrong network", func(t *testing.T) {
		cfg := api._chainConfig.Load()
		fork := cfg.Copy()
		fork.ChainID = uint256.NewInt(2)
		api._chainConfig.Store(fork)
		defer api._chainConfig.Store(cfg)
		miss(t, addr, number)
		api._chainConfig.Store(cfg)
		genesis := api._genesis.Load()
		api._genesis.Store(types.NewBlockWithHeader(h, nil))
		defer api._genesis.Store(genesis)
		miss(t, addr, number)
	})
	t.Run("state floor", func(t *testing.T) {
		old := api._pruneMode.Load()
		defer api._pruneMode.Store(old)
		api._pruneMode.Store(&prune.Mode{Initialised: true, History: prune.Distance(1)})
		got, floorErr := api.GetProof(ctx, addr, nil, number)
		require.Nil(t, got)
		requirePrunedProofError(t, floorErr)
		require.ErrorContains(t, floorErr, "history is available")
	})
	setFinalized := func(hash common.Hash) {
		t.Helper()
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error { rawdb.WriteForkchoiceFinalized(tx, hash); return nil }))
	}
	t.Run("finality and checkpoint", func(t *testing.T) {
		defer setFinalized(h.Hash())
		for _, hash := range []common.Hash{{}, side.Hash(), m.Genesis.Hash()} {
			setFinalized(hash)
			miss(t, addr, number)
		}
		setFinalized(successor.Hash())
		miss(t, addr, bnhPtr(rpc.BlockNumberOrHashWithNumber(rpc.BlockNumber(n+1))))
	})
	t.Run("published conflict", func(t *testing.T) {
		pinned, openErr := api.db.BeginTemporalRo(ctx)
		require.NoError(t, openErr)
		defer pinned.Rollback()
		done := make(chan error, 1)
		go func() {
			done <- m.DB.Update(ctx, func(tx kv.RwTx) error {
				rawdb.WriteForkchoiceFinalized(tx, side.Hash())
				return rawdb.WriteCanonicalHash(tx, side.Hash(), n)
			})
		}()
		require.NoError(t, <-done)
		oldProof, oldErr := api.archivedProof(ctx, pinned, addr, nil, n, h.Hash())
		require.NoError(t, oldErr)
		require.Equal(t, f.Proof.AccountProof, oldProof.AccountProof)
		p, lookupErr := api.GetProof(ctx, addr, nil, number)
		require.Nil(t, p)
		require.ErrorContains(t, lookupErr, "archived header conflict")
	})
}

type archiveHTTPStatus struct{}

func (archiveHTTPStatus) Status() string { return "ready" }

func testArchiveHTTPLoopback(t *testing.T, api *APIImpl, archive kv.RoDB, address common.Address, number uint64, proof accounts.AccProofResult) {
	t.Helper()
	ctx := t.Context()
	url, stop, err := startArchiveRPC(ctx, 0, api, archive, archiveHTTPStatus{}, log.New())
	require.NoError(t, err)
	t.Cleanup(stop)
	require.Regexp(t, "^http://127[.]0[.]0[.]1:[0-9]+$", url)
	client, err := rpc.DialContext(ctx, url, log.New())
	require.NoError(t, err)
	defer client.Close()
	var result accounts.AccProofResult
	require.NoError(t, client.CallContext(ctx, &result, "eth_getProof", address, []string{"0x5"}, hexutil.EncodeUint64(number)))
	require.Equal(t, proof.AccountProof, result.AccountProof)
	want := proof.StorageProof[0]
	want.Key = "0x5"
	require.Equal(t, want, result.StorageProof[0])
	var local accounts.AccProofResult
	require.NoError(t, client.CallContext(ctx, &local, "vbk_getArchivedProof", address, []string{"0x5"}, hexutil.EncodeUint64(number)))
	require.Equal(t, result, local)
	require.ErrorContains(t, client.CallContext(ctx, &local, "vbk_getArchivedProof", common.Address{42}, []string{}, hexutil.EncodeUint64(number)), "no published archive proof")
	var coded rpc.Error
	require.ErrorAs(t, client.CallContext(ctx, &result, "eth_getProof", common.Address{42}, []string{}, hexutil.EncodeUint64(number)), &coded)
	require.Equal(t, 4444, coded.ErrorCode())

	var status string
	require.NoError(t, client.CallContext(ctx, &status, "vbk_status"))
	require.Equal(t, "ready", status)
	require.ErrorAs(t, client.CallContext(ctx, nil, "eth_blockNumber"), &coded)
	require.Equal(t, -32601, coded.ErrorCode())
	stop()
	require.Error(t, client.CallContext(ctx, &status, "vbk_status"))
}
