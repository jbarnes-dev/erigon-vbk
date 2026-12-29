package vbkarchive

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
	"github.com/erigontech/erigon/common/empty"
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
	launchHeight = 18272987
	nodes        = "Nodes"
	heights      = "Heights"
	versions     = "Versions"
)

var delegator = common.HexToAddress("0x71518580f36FeCEFfE0721F06bA4703218cD7F63")

type Header struct {
	Number     hexutil.Uint64 `json:"number"`
	Hash       common.Hash    `json:"hash"`
	ParentHash common.Hash    `json:"parentHash"`
	StateRoot  common.Hash    `json:"stateRoot"`
}

type record struct {
	Header Header
	Proof  accounts.AccProofResult
}

func Open(ctx context.Context, path string) (kv.RwDB, error) {
	return archiveOptions(path).Open(ctx)
}

// OpenExclusive refuses other processes during offline archive maintenance.
func OpenExclusive(ctx context.Context, path string) (kv.RwDB, error) {
	return archiveOptions(path).Exclusive(true).Open(ctx)
}

func OpenReadOnly(ctx context.Context, path string) (kv.RoDB, error) {
	return archiveOptions(path).Readonly(true).Accede(true).Open(ctx)
}

func archiveOptions(path string) mdbx.MdbxOpts {
	return mdbx.New(dbcfg.TemporaryDB, log.New()).Durable().Path(filepath.Join(path, "vbk-mainnet-v1")).
		GrowthStep(16 * datasize.MB).
		WithTableCfg(func(kv.TableCfg) kv.TableCfg {
			return kv.TableCfg{nodes: {}, heights: {}, versions: {}, pending: {}, progress: {}}
		})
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

func checkAccount(h Header, p *accounts.AccProofResult) error {
	if h.Number < launchHeight || h.Hash == (common.Hash{}) || p.Address != delegator || p.Balance == nil || p.StorageHash == (common.Hash{}) {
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
	// The inventory already expanded the entire trie. Traverse it once
	// instead of generating an overlapping proof for every occupied slot.
	encoded, err := tree.RLPEncode()
	if err != nil {
		return nil, err
	}
	out := make(map[common.Hash][]byte, len(encoded))
	for _, node := range encoded {
		hash := crypto.Keccak256Hash(node)
		if len(node) >= 32 || hash == root {
			out[hash] = node
		}
	}
	return out, nil
}

func checkNeighbors(tx kv.Tx, h Header) error {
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
	return nil
}

func save(ctx context.Context, db kv.RwDB, h Header, p accounts.AccProofResult, batch map[common.Hash][]byte) error {
	return saveAndPublish(ctx, db, h, p, batch, nil)
}

func saveAndPublish(ctx context.Context, db kv.RwDB, h Header, p accounts.AccProofResult, batch map[common.Hash][]byte, publish func(kv.RwTx) error) error {
	if err := checkAccount(h, &p); err != nil {
		return err
	}
	return db.Update(ctx, func(tx kv.RwTx) error {
		n := uint64(h.Number)
		if err := checkNeighbors(tx, h); err != nil {
			return err
		}
		if batch == nil {
			ok, err := knownVersion(tx, p.StorageHash)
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
		if err := tx.Put(heights, dbutils.EncodeBlockNumber(n), data); err != nil {
			return err
		}
		if publish != nil {
			return publish(tx)
		}
		return nil
	})
}

type damagedNode struct{ hash common.Hash }

func (e *damagedNode) Error() string { return fmt.Sprintf("missing or corrupt node %s", e.hash) }

func nodeReader(tx kv.Tx) func([]byte) ([]byte, error) {
	return func(hash []byte) ([]byte, error) {
		b, err := tx.GetOne(nodes, hash)
		key := common.BytesToHash(hash)
		if err != nil || (b == nil && key == empty.RootHash) {
			return nil, err
		}
		if b == nil || crypto.Keccak256Hash(b) != key {
			return nil, &damagedNode{key}
		}
		// MDBX owns the original buffer until the read transaction ends.
		return bytes.Clone(b), nil
	}
}

func accountProof(tx kv.Tx, r *record) (accounts.AccProofResult, error) {
	read := nodeReader(tx)
	p := r.Proof
	accountKey := crypto.Keccak256Hash(delegator[:])
	path, _, err := witness.ProofFromReader(read, r.Header.StateRoot[:], accountKey[:])
	if err != nil {
		return accounts.AccProofResult{}, err
	}
	for _, node := range path {
		p.AccountProof = append(p.AccountProof, node)
	}
	if err := checkAccount(r.Header, &p); err != nil {
		return accounts.AccProofResult{}, err
	}
	return p, nil
}

func Prove(ctx context.Context, db kv.RwDB, height uint64, keys []common.Hash) (accounts.AccProofResult, error) {
	var p accounts.AccProofResult
	var checkingStorage bool
	err := db.View(ctx, func(tx kv.Tx) error {
		r, err := load(tx, height)
		if err != nil {
			return err
		}
		if r == nil {
			return fmt.Errorf("block %d is not archived", height)
		}
		p, err = accountProof(tx, r)
		if err != nil {
			return err
		}
		checkingStorage = true
		if pathErr := addStorageProofs(ctx, tx, &p, keys); pathErr != nil {
			return pathErr
		}
		checkingStorage = false
		return nil
	})
	// Quarantine a version with a broken proof path. Keep all its nodes so
	// full inventory repair can restore it without losing shared history.
	var damaged *damagedNode
	if checkingStorage && errors.As(err, &damaged) && ctx.Err() == nil {
		markErr := db.Update(ctx, func(tx kv.RwTx) error {
			// A writer may have repaired this node since the failed read.
			_, readErr := nodeReader(tx)(damaged.hash[:])
			if !errors.As(readErr, &damaged) {
				return readErr
			}
			if deleteErr := tx.Delete(progress, bootstrapKey); deleteErr != nil {
				return deleteErr
			}
			return tx.Put(versions, p.StorageHash[:], []byte{0})
		})
		return accounts.AccProofResult{}, errors.Join(err, markErr)
	}
	return p, err
}

func addStorageProofs(ctx context.Context, tx kv.Tx, p *accounts.AccProofResult, keys []common.Hash) error {
	read := nodeReader(tx)

	p.StorageProof = make([]accounts.StorProofResult, 0, len(keys))
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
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
}

func knownVersion(tx kv.Tx, root common.Hash) (bool, error) {
	data, err := tx.GetOne(versions, root[:])
	if err != nil || data == nil {
		return false, err
	}
	if len(data) != 1 || data[0] != 1 {
		return false, errors.New("damaged storage version requires verified inventory")
	}
	return true, nil
}

type tableStats struct {
	Entries    uint64 `json:"entries"`
	ValueBytes uint64 `json:"value_bytes"`
	PageBytes  uint64 `json:"page_bytes"`
}

func Stats(ctx context.Context, db kv.RoDB) (map[string]tableStats, error) {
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
