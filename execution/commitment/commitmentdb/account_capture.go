package commitmentdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/commitment/witness"
	"github.com/erigontech/erigon/execution/types/accounts"
)

// CaptureAccountProof reads the latest saved commitment through the caller's
// domain view. Call after applying branch writes and before the next block
// changes the view. The returned proof owns its nodes.
func (sdc *SharedDomainsCommitmentContext) CaptureAccountProof(ctx context.Context, tx kv.TemporalTx, block uint64, root common.Hash, address common.Address) (*accounts.AccProofResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if sdc.HasPendingUpdate() {
		return nil, errors.New("account capture: pending commitment branches")
	}

	return sdc.captureAccountProof(ctx, tx, block, root, address, sdc.StateReader())
}

func (sdc *SharedDomainsCommitmentContext) captureAccountProof(ctx context.Context, tx kv.TemporalTx, block uint64, root common.Hash, address common.Address, source StateReader) (*accounts.AccProofResult, error) {
	// A witness fold consumes its touched keys. Keep those separate from execution.
	variant := sdc.Trie().Variant()
	if variant == commitment.VariantParallelHexPatricia {
		variant = commitment.VariantHexPatriciaTrie
	}
	reader := NewSharedDomainsCommitmentContext(sdc.sharedDomains, commitment.ModeDirect, sdc.tmpDir, commitment.TrieConfig{Variant: variant})
	defer reader.Close()
	// Parallel execution may already have advanced the plain state beyond this block.
	reader.SetStateReader(source)
	_, height, err := reader.SeekCommitment(ctx, tx)
	if err != nil {
		return nil, err
	}
	if height != block {
		return nil, fmt.Errorf("account capture: block mismatch: got %d, want %d", height, block)
	}
	reader.TouchKey(kv.AccountsDomain, string(address[:]), nil)
	nodes, got, err := reader.WitnessNodesByHash(ctx)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(got, root[:]) {
		return nil, fmt.Errorf("account capture: root mismatch at block %d: got %x, want %x", block, got, root)
	}
	path, leaf, err := witness.ProofFromNodes(nodes, got, crypto.Keccak256(address[:]))
	if err != nil {
		return nil, err
	}
	if leaf == nil {
		return nil, fmt.Errorf("account %s absent at block %d", address, block)
	}
	var account accounts.Account
	if err := account.DecodeForHashing(leaf); err != nil {
		return nil, err
	}
	proof := &accounts.AccProofResult{
		Address:      address,
		Balance:      (*hexutil.U256)(new(uint256.Int).Set(&account.Balance)),
		Nonce:        hexutil.Uint64(account.Nonce),
		CodeHash:     account.CodeHash.Value(),
		StorageHash:  account.Root,
		AccountProof: make([]hexutil.Bytes, len(path)),
		StorageProof: []accounts.StorProofResult{},
	}
	for i, node := range path {
		proof.AccountProof[i] = bytes.Clone(node)
	}
	if err := trie.VerifyAccountProof(root, proof); err != nil {
		return nil, fmt.Errorf("account capture at block %d: %w", block, err)
	}
	return proof, nil
}
