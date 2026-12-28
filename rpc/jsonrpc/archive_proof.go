package jsonrpc

import (
	"context"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/rawdb"
	"github.com/erigontech/erigon/execution/chain/spec"
	"github.com/erigontech/erigon/execution/types"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc/rpchelper"
)

// A miss resumes the native proof path on the caller's execution snapshot.
// Never resolve finality through an independent RPC request.
func (api *APIImpl) archivedProof(ctx context.Context, tx kv.TemporalTx, address common.Address, keys []StorageKeysInfo, number uint64, hash common.Hash) (*accounts.AccProofResult, error) {
	cfg, genesis, err := api.chainConfigWithGenesis(ctx, tx)
	if err != nil {
		return nil, err
	}
	if cfg == nil || cfg.ChainID == nil || !cfg.ChainID.Eq(chainspec.Mainnet.Config.ChainID) || genesis.Hash() != chainspec.Mainnet.GenesisHash {
		return nil, nil
	}
	finalized := rawdb.ReadForkchoiceFinalized(tx)
	if finalized == (common.Hash{}) {
		return nil, nil
	}
	reader := canonicalViewReader{api._blockReader}
	tip, _, canonical, err := rpchelper.CanonicalBlockNumberByHash(ctx, finalized, tx, reader)
	if err != nil {
		return nil, err
	}
	if !canonical || number > tip {
		return nil, nil
	}
	pinned, found, err := reader.CanonicalHash(ctx, tx, number)
	if err != nil {
		return nil, err
	}
	if !found || pinned != hash {
		return nil, fmt.Errorf("canonical proof header changed at block %d", number)
	}
	header, err := reader.Header(ctx, tx, hash, number)
	if err != nil {
		return nil, err
	}
	if header == nil || !header.Number.IsUint64() || header.Number.Uint64() != number || types.RlpHash(header) != hash {
		return nil, fmt.Errorf("missing or inconsistent proof header at block %d", number)
	}
	h := vbkarchive.Header{Number: hexutil.Uint64(number), Hash: hash, ParentHash: header.ParentHash, StateRoot: header.Root}
	slots := make([]common.Hash, len(keys))
	for i, k := range keys {
		slots[i] = k.Hash
	}
	p, err := vbkarchive.Lookup(ctx, api.proofArchive, address, h, slots)
	if err != nil || p == nil {
		return nil, err
	}
	for i, k := range keys {
		p.StorageProof[i].Key = k.EncodeKey()
	}
	return p, nil
}
