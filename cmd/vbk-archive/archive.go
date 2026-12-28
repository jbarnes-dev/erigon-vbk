package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/c2h5oh/datasize"
	"github.com/holiman/uint256"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbcfg"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/db/kv/mdbx"
	"github.com/erigontech/erigon/execution/commitment/trie"
	"github.com/erigontech/erigon/execution/commitment/witness"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
)

const (
	nodes    = "Nodes"
	heights  = "Heights"
	versions = "Versions"
)

var delegator = common.HexToAddress("0x71518580f36FeCEFfE0721F06bA4703218cD7F63")

type header struct {
	Number     hexutil.Uint64 `json:"number"`
	Hash       common.Hash    `json:"hash"`
	ParentHash common.Hash    `json:"parentHash"`
	StateRoot  common.Hash    `json:"stateRoot"`
}

type record struct {
	Header header
	Proof  accounts.AccProofResult
}

func openArchive(ctx context.Context, path string) (kv.RwDB, error) {
	return mdbx.New(dbcfg.TemporaryDB, log.New()).Durable().Path(filepath.Join(path, "vbk-mainnet-v1")).
		GrowthStep(16 * datasize.MB).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg {
			return kv.TableCfg{nodes: {}, heights: {}, versions: {}}
		}).Open(ctx)
}

func load(tx kv.Tx, height uint64) (*record, error) {
	data, err := tx.GetOne(heights, dbutils.EncodeBlockNumber(height))
	if err != nil || data == nil {
		return nil, err
	}
	var r record
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, err
	}
	if uint64(r.Header.Number) != height {
		return nil, errors.New("archive height mismatch")
	}
	return &r, nil
}

func checkAccount(h header, p *accounts.AccProofResult) error {
	if h.Number < 18272987 || h.Hash == (common.Hash{}) || p.Address != delegator || p.Balance == nil || p.StorageHash == (common.Hash{}) {
		return errors.New("missing header or delegator account")
	}
	return trie.VerifyAccountProof(h.StateRoot, p)
}

func storageNodes(root common.Hash, slots map[common.Hash]common.Hash) (map[common.Hash][]byte, error) {
	tree := trie.NewInMemoryTrie(nil)
	for key, value := range slots {
		tree.Update(key[:], bytes.TrimLeft(value[:], "\x00"))
	}
	if got := tree.Hash(); got != root {
		return nil, fmt.Errorf("storage root mismatch: got %s, want %s", got, root)
	}
	out := make(map[common.Hash][]byte)
	for key := range slots {
		path, err := tree.Prove(key[:], 0, false)
		if err != nil {
			return nil, err
		}
		for i, node := range path {
			if i == 0 || len(node) >= 32 {
				out[crypto.Keccak256Hash(node)] = node
			}
		}
	}
	return out, nil
}

func save(ctx context.Context, db kv.RwDB, h header, p accounts.AccProofResult, slots map[common.Hash]common.Hash) error {
	if err := checkAccount(h, &p); err != nil {
		return err
	}
	var batch map[common.Hash][]byte
	if slots != nil {
		var err error
		batch, err = storageNodes(p.StorageHash, slots)
		if err != nil {
			return err
		}
	}
	return db.Update(ctx, func(tx kv.RwTx) error {
		n := uint64(h.Number)
		for _, at := range []uint64{n - 1, n, n + 1} {
			r, err := load(tx, at)
			if err != nil {
				return err
			}
			if r == nil {
				continue
			}
			if (at < n && r.Header.Hash != h.ParentHash) || (at == n && r.Header != h) || (at > n && r.Header.ParentHash != h.Hash) {
				return fmt.Errorf("header conflict with archived block %d", at)
			}
		}
		if batch == nil {
			ok, err := tx.Has(versions, p.StorageHash[:])
			if err != nil {
				return err
			}
			if !ok {
				return errors.New("missing storage inventory")
			}
			batch = make(map[common.Hash][]byte)
		} else if err := tx.Put(versions, p.StorageHash[:], []byte{1}); err != nil {
			return err
		}
		for _, node := range p.AccountProof {
			batch[crypto.Keccak256Hash(node)] = node
		}
		for hash, node := range batch {
			if err := tx.Put(nodes, hash[:], node); err != nil {
				return err
			}
		}
		p.AccountProof, p.StorageProof = nil, nil
		data, err := json.Marshal(record{Header: h, Proof: p})
		if err != nil {
			return err
		}
		return tx.Put(heights, dbutils.EncodeBlockNumber(n), data)
	})
}

func prove(ctx context.Context, db kv.RoDB, height uint64, keys []common.Hash) (accounts.AccProofResult, error) {
	var p accounts.AccProofResult
	err := db.View(ctx, func(tx kv.Tx) error {
		r, err := load(tx, height)
		if err != nil {
			return err
		}
		if r == nil {
			return fmt.Errorf("block %d is not archived", height)
		}
		read := func(hash []byte) ([]byte, error) {
			b, err := tx.GetOne(nodes, hash)
			if err != nil || b == nil {
				return nil, err
			}
			if crypto.Keccak256Hash(b) != common.BytesToHash(hash) {
				return nil, fmt.Errorf("corrupt node %x", hash)
			}
			// MDBX owns the original buffer until the read transaction ends.
			return bytes.Clone(b), nil
		}
		p = r.Proof
		accountKey := crypto.Keccak256Hash(delegator[:])
		path, _, err := witness.ProofFromReader(read, r.Header.StateRoot[:], accountKey[:])
		if err != nil {
			return err
		}
		for _, node := range path {
			p.AccountProof = append(p.AccountProof, node)
		}
		if err := checkAccount(r.Header, &p); err != nil {
			return err
		}
		p.StorageProof = make([]accounts.StorProofResult, 0, len(keys))
		for _, key := range keys {
			hash := crypto.Keccak256Hash(key[:])
			path, value, err := witness.ProofFromReader(read, p.StorageHash[:], hash[:])
			if err != nil {
				return err
			}
			var word []byte
			if value != nil {
				if err := rlp.DecodeBytes(value, &word); err != nil {
					return err
				}
			}
			v := new(uint256.Int).SetBytes(word)
			s := accounts.StorProofResult{Key: key.Hex(), Value: (*hexutil.U256)(v), Proof: make([]hexutil.Bytes, 0, len(path))}
			for _, node := range path {
				s.Proof = append(s.Proof, node)
			}
			if err := trie.VerifyStorageProof(p.StorageHash, s); err != nil {
				return err
			}
			p.StorageProof = append(p.StorageProof, s)
		}
		return nil
	})
	return p, err
}

type tableStats struct {
	Entries    uint64 `json:"entries"`
	ValueBytes uint64 `json:"value_bytes"`
	PageBytes  uint64 `json:"page_bytes"`
}

func archiveStats(ctx context.Context, db kv.RoDB) (map[string]tableStats, error) {
	result := make(map[string]tableStats)
	err := db.View(ctx, func(tx kv.Tx) error {
		for _, table := range []string{heights, versions, nodes} {
			size, err := tx.BucketSize(table)
			if err != nil {
				return err
			}
			stats := tableStats{PageBytes: size}
			if err := tx.ForEach(table, nil, func(_, value []byte) error {
				stats.Entries++
				stats.ValueBytes += uint64(len(value))
				return ctx.Err()
			}); err != nil {
				return err
			}
			result[table] = stats
		}
		return nil
	})
	return result, err
}
