package vbkarchive

import (
	"context"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

// CaptureTarget returns the mainnet delegator tracked by this archive.
func CaptureTarget() common.Address { return delegator }

// Supports reports whether a request is in the archive's address and height range.
func Supports(address common.Address, height uint64) bool {
	return address == delegator && height >= launchHeight
}

// Lookup expects a canonical mainnet header resolved by the caller. A nil
// proof without an error means use the normal proof provider. A published
// record that fails verification is an error, never a cache miss.
func Lookup(ctx context.Context, db kv.RoDB, address common.Address, h Header, keys []common.Hash) (*accounts.AccProofResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !Supports(address, uint64(h.Number)) {
		return nil, nil
	}
	if h.Hash == (common.Hash{}) || h.ParentHash == (common.Hash{}) || h.StateRoot == (common.Hash{}) {
		return nil, errors.New("incomplete canonical header")
	}
	var p *accounts.AccProofResult
	err := db.View(ctx, func(tx kv.Tx) error {
		last, err := checkpoint(tx)
		if err != nil {
			return err
		}
		if h.Number > last.Number {
			return nil
		}
		r, err := checkedRecord(tx, h)
		if err != nil {
			return err
		}
		if err := addStorageProofs(ctx, tx, &r.Proof, keys); err != nil {
			return err
		}
		p = &r.Proof
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return p, nil
}

// ValidateLookup checks the diagnostic command bounds before opening MDBX.
func ValidateLookup(height uint64, keyCount int) error {
	if height < launchHeight || keyCount > 64 {
		return errors.New("expected a deployed height and at most 64 keys")
	}
	return nil
}

// LookupWithFallback exercises the routing policy against a trusted Erigon
// endpoint. The boolean identifies a local hit. No RPC runs inside db.View.
func LookupWithFallback(ctx context.Context, db kv.RoDB, client *rpc.Client, n uint64, keys []common.Hash) (*accounts.AccProofResult, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if err := ValidateLookup(n, len(keys)); err != nil {
		return nil, false, err
	}
	tip, err := finalizedHeader(ctx, client)
	if err != nil {
		return nil, false, err
	}
	h, err := getHeader(ctx, client, n)
	if err != nil {
		return nil, false, err
	}
	if h.ParentHash == (common.Hash{}) || tip.ParentHash == (common.Hash{}) {
		return nil, false, errors.New("incomplete canonical header")
	}
	if h.Number == tip.Number && h != tip {
		return nil, false, errors.New("finalized header conflict")
	}
	var proof *accounts.AccProofResult
	if h.Number <= tip.Number {
		proof, err = Lookup(ctx, db, delegator, h, keys)
		if err != nil {
			return nil, false, err
		}
	}
	local := proof != nil
	if !local {
		proof, err = sourceProof(ctx, client, h, keys)
		if err != nil {
			return nil, false, err
		}
	}
	again, err := getHeader(ctx, client, n)
	if err != nil {
		return nil, false, err
	}
	if again != h {
		return nil, false, errors.New("header changed during lookup")
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	return proof, local, nil
}

func sourceProof(ctx context.Context, client *rpc.Client, h Header, keys []common.Hash) (*accounts.AccProofResult, error) {
	if keys == nil {
		keys = []common.Hash{}
	}
	var p accounts.AccProofResult
	if err := client.CallContext(ctx, &p, "eth_getProof", delegator, keys, rpc.BlockNumberOrHashWithHash(h.Hash, true)); err != nil {
		return nil, err
	}
	if err := checkAccount(h, &p); err != nil {
		return nil, fmt.Errorf("source account proof: %w", err)
	}
	if p.StorageProof == nil || len(p.StorageProof) != len(keys) {
		return nil, errors.New("unexpected source storage proof count")
	}
	for i, s := range p.StorageProof {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if s.Key != keys[i].Hex() || s.Value == nil || s.Proof == nil {
			return nil, fmt.Errorf("invalid source storage proof at index %d", i)
		}
		if err := trie.VerifyStorageProof(p.StorageHash, s); err != nil {
			return nil, fmt.Errorf("source storage proof %d: %w", i, err)
		}
	}
	return &p, nil
}
