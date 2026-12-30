package eth

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"testing"
	"time"

	"github.com/holiman/uint256"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/exec"
	"github.com/erigontech/erigon/execution/execmodule/execmoduletester"
	"github.com/erigontech/erigon/execution/protocol/rules"
	"github.com/erigontech/erigon/execution/stagedsync/stages"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/vbkarchive"
	sentrycomp "github.com/erigontech/erigon/node/components/sentry"
	"github.com/erigontech/erigon/node/ethconfig"
	"github.com/erigontech/erigon/rpc"
	"github.com/erigontech/erigon/rpc/jsonrpc"
	"github.com/erigontech/erigon/rpc/rpccfg"
)

func TestVBKConfig(t *testing.T) {
	logger := log.New()
	off, err := configureArchive(&ethconfig.Config{}, nil, common.Hash{}, logger)
	require.NoError(t, err)
	require.Nil(t, off.slot())
	for _, cfg := range []ethconfig.Config{
		{VBKProofPort: 9123},
		{VBKArchive: t.TempDir()},
		{VBKArchive: "relative", VBKProofPort: 9123},
		{VBKArchive: t.TempDir(), VBKProofPort: 65536},
		{VBKArchive: t.TempDir(), VBKProofPort: -1},
	} {
		_, err = configureArchive(&cfg, chainspec.Mainnet.Config, chainspec.Mainnet.GenesisHash, logger)
		require.Error(t, err)
	}
	cfg := &ethconfig.Config{VBKArchive: t.TempDir(), VBKProofPort: 9123}
	_, err = configureArchive(cfg, chainspec.Mainnet.Config, common.Hash{}, logger)
	require.Error(t, err)
	_, err = configureArchive(cfg, nil, chainspec.Mainnet.GenesisHash, logger)
	require.Error(t, err)
	s, err := configureArchive(cfg, chainspec.Mainnet.Config, chainspec.Mainnet.GenesisHash, logger)
	require.NoError(t, err)
	require.ErrorIs(t, s.start(t.Context()), os.ErrNotExist)
	entries, err := os.ReadDir(cfg.VBKArchive)
	require.NoError(t, err)
	require.Empty(t, entries)
}

type tailProof struct {
	height uint64
	proof  *accounts.AccProofResult
}

func (p tailProof) GetProof(_ context.Context, addr common.Address, keys jsonrpc.StorageKeys, block *rpc.BlockNumberOrHash) (*accounts.AccProofResult, error) {
	if addr != vbkarchive.CaptureTarget() || len(keys) != 0 || block == nil || block.BlockNumber == nil || uint64(*block.BlockNumber) != p.height {
		return nil, errors.New("unexpected recovery request")
	}
	return p.proof, nil
}

type shadowReference struct {
	header vbkarchive.Header
	proof  accounts.AccProofResult
}

func (s shadowReference) ChainId() hexutil.Uint64                    { return 1 }
func (s shadowReference) GetHeaderByNumber(string) vbkarchive.Header { return s.header }
func (s shadowReference) GetProof(address common.Address, keys []common.Hash, block rpc.BlockNumberOrHash) (accounts.AccProofResult, error) {
	if block.BlockHash == nil || *block.BlockHash != s.header.Hash || !block.RequireCanonical || address != s.proof.Address || len(keys) != 2 {
		return accounts.AccProofResult{}, errors.New("unexpected native proof request")
	}
	return s.proof, nil
}

// The node has already executed two heights beyond the durable checkpoint.
// Recover the missing first successor and publish the queued second one.
func TestVBKService(t *testing.T) {
	ctx := t.Context()
	var f struct {
		Header vbkarchive.Header
		Proof  accounts.AccProofResult
		Slots  map[common.Hash]common.Hash
	}
	data, err := os.ReadFile("../../internal/vbkarchive/testdata/launch.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &f))
	referenceProof := f.Proof
	f.Proof.StorageProof = nil
	n := uint64(f.Header.Number)
	m := execmoduletester.New(t, execmoduletester.WithGenesisSpec(chainspec.MainnetGenesisBlock()), execmoduletester.WithoutSystemContracts())
	headers := []vbkarchive.Header{}
	require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error {
		parent := f.Header.ParentHash
		for i := n; i <= n+3; i++ {
			h := &types.Header{Number: *uint256.NewInt(i), ParentHash: parent, Root: f.Header.StateRoot}
			if e := rawdb.WriteHeader(tx, h); e != nil {
				return e
			}
			if e := rawdb.WriteCanonicalHash(tx, h.Hash(), i); e != nil {
				return e
			}
			headers = append(headers, vbkarchive.Header{Hash: h.Hash(), Number: hexutil.Uint64(i), ParentHash: parent, StateRoot: h.Root})
			parent = h.Hash()
		}
		rawdb.WriteForkchoiceHead(tx, parent)
		rawdb.WriteForkchoiceFinalized(tx, headers[0].Hash)
		if e := rawdb.WriteDBCommitmentHistoryEnabled(tx, false); e != nil {
			return e
		}
		return stages.SaveStageProgress(tx, stages.Execution, n+3)
	}))
	logger := log.New()
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	cfg := &ethconfig.Config{VBKArchive: t.TempDir(), VBKProofPort: listener.Addr().(*net.TCPAddr).Port}
	makeService := func() *archiveService {
		s, e := configureArchive(cfg, chainspec.Mainnet.Config, m.Genesis.Hash(), logger)
		require.NoError(t, e)
		s.source = archiveSource{m.DB, m.BlockReader, tailProof{n + 1, &f.Proof}}
		base := jsonrpc.NewBaseApi(nil, m.StateCache, m.BlockReader, m.Engine, &rpccfg.BaseApiConfig{Dirs: m.Dirs})
		s.proof = jsonrpc.NewEthAPI(base, m.DB, nil, nil, nil, &rpccfg.EthApiConfig{}, logger)
		return s
	}
	db, err := vbkarchive.OpenExclusive(ctx, cfg.VBKArchive)
	require.NoError(t, err)
	db.Close()
	require.ErrorContains(t, makeService().start(ctx), "no finalized checkpoint")
	func() {
		db, e := vbkarchive.OpenExclusive(ctx, cfg.VBKArchive)
		require.NoError(t, e)
		defer db.Close()
		server := rpc.NewServer(1, false, false, false, logger, 0)
		defer server.Stop()
		require.NoError(t, server.RegisterName("eth", archiveReads{makeService()}))
		client := rpc.DialInProc(server, logger)
		defer client.Close()
		require.NoError(t, vbkarchive.RepairInventory(ctx, db, headers[0], &f.Proof, f.Slots))
		_, e = vbkarchive.Advance(ctx, db, client, 1)
		require.NoError(t, e)
		require.NoError(t, vbkarchive.Enqueue(ctx, db, headers[2], &f.Proof, nil))
	}()
	setFinalized := func(hash common.Hash) {
		require.NoError(t, m.DB.Update(ctx, func(tx kv.RwTx) error { rawdb.WriteForkchoiceFinalized(tx, hash); return nil }))
	}
	setFinalized(common.Hash{1})
	require.ErrorContains(t, makeService().start(ctx), "noncanonical")
	setFinalized(headers[2].Hash)
	require.ErrorContains(t, makeService().start(ctx), "address already in use")
	require.NoError(t, listener.Close())
	endpoint := "http://" + listener.Addr().String()
	for range 2 {
		func() {
			s := makeService()
			require.NoError(t, s.start(ctx))
			defer s.stop()
			client, e := rpc.DialHTTP(endpoint, logger)
			require.NoError(t, e)
			defer client.Close()
			require.Eventually(t, func() bool {
				var status archiveStatus
				return client.CallContext(ctx, &status, "vbk_status") == nil && status.State == "ok" && status.Checkpoint == n+2 && status.Finalized == n+2 && status.Pending == 0 && !status.WriterFailed
			}, 5*time.Second, 20*time.Millisecond)
			var got accounts.AccProofResult
			require.NoError(t, client.CallContext(ctx, &got, "eth_getProof", f.Proof.Address, []string{"0x5"}, hexutil.EncodeUint64(n+1)))
			require.Equal(t, f.Proof.AccountProof, got.AccountProof)
			require.Len(t, got.StorageProof, 1)
			// Compare both loopback routes with a separate reference over the
			// same launch root while the writer still owns its exclusive lock.
			server := rpc.NewServer(1, false, false, false, logger, 0)
			defer server.Stop()
			require.NoError(t, server.RegisterName("eth", shadowReference{headers[2], referenceProof}))
			reference := rpc.DialInProc(server, logger)
			defer reference.Close()
			report, compareErr := vbkarchive.LiveShadow(ctx, reference, client, 0, []common.Hash{{31: 5}, {30: 3, 31: 231}})
			require.NoError(t, compareErr)
			require.Equal(t, n+2, report.Height)
			require.Equal(t, headers[2].Hash, report.Hash)
			require.Equal(t, []string{referenceProof.StorageProof[0].Value.String(), referenceProof.StorageProof[1].Value.String()}, report.Values)
		}()
	}
	// A crash left the next height saved before checkpoint cleanup.
	func() {
		db, e := vbkarchive.OpenExclusive(ctx, cfg.VBKArchive)
		require.NoError(t, e)
		defer db.Close()
		require.NoError(t, vbkarchive.RepairInventory(ctx, db, headers[3], &f.Proof, f.Slots))
	}()
	require.ErrorContains(t, makeService().start(ctx), "saved successor is not finalized")
	setFinalized(headers[3].Hash)
	svc := makeService()
	require.NoError(t, svc.start(ctx))
	status, err := (archiveMonitor{svc}).Status(ctx)
	func() {
		defer svc.stop()
		client, e := rpc.DialHTTP(endpoint, logger)
		require.NoError(t, e)
		defer client.Close()
		var strict accounts.AccProofResult
		require.NoError(t, client.CallContext(ctx, &strict, "vbk_getArchivedProof", f.Proof.Address, []string{"0x5"}, rpc.BlockNumberOrHashWithHash(headers[3].Hash, true)))
		require.Equal(t, f.Proof.AccountProof, strict.AccountProof)
	}()

	require.NoError(t, err)
	require.Equal(t, n+3, status.Checkpoint)
	ro, err := vbkarchive.OpenReadOnly(ctx, cfg.VBKArchive)
	require.NoError(t, err)
	defer ro.Close()
	r, err := vbkarchive.InspectRecovery(ctx, ro)
	require.NoError(t, err)
	require.Equal(t, n+3, r.Checkpoint)
	require.Zero(t, r.Pending)
}

type archiveTestChain struct {
	kv.TemporalRwDB
	closed bool
}

func (d *archiveTestChain) Close() { d.closed = true }

type archiveTestEngine struct{ rules.Engine }

func (archiveTestEngine) Close() error { return nil }

func TestVBKFailedBackendStart(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	db := new(archiveTestChain)
	backend := &Ethereum{
		vbk:       &archiveService{path: t.TempDir()},
		sentryCtx: ctx, sentryCancel: cancel, sentryProvider: &sentrycomp.Provider{},
		config: &ethconfig.Config{}, chainDB: db, engine: archiveTestEngine{}, readAheader: exec.NewBlockReadAheader(),
	}
	require.ErrorIs(t, backend.Start(), os.ErrNotExist)
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.True(t, db.closed)
}
