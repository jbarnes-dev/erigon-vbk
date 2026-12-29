package vbkarchive

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/execution/commitment/trie"
)

// Reference implementation used by the original per-slot inventory path.
func proofInventory(slots map[common.Hash]common.Hash) (common.Hash, map[common.Hash][]byte, error) {
	tree := trie.NewInMemoryTrie(nil)
	for k, v := range slots {
		tree.Update(k[:], bytes.TrimLeft(v[:], "\x00"))
	}
	root := tree.Hash()
	out := make(map[common.Hash][]byte)
	for key := range slots {
		path, err := tree.Prove(key[:], 0, false)
		if err != nil {
			return common.Hash{}, nil, err
		}
		for i, node := range path {
			if i == 0 || len(node) >= 32 {
				out[crypto.Keccak256Hash(node)] = node
			}
		}
	}

	return root, out, nil
}

func inventorySample(n int) map[common.Hash]common.Hash {
	slots := make(map[common.Hash]common.Hash, n)
	for i := range n {
		var raw common.Hash
		binary.BigEndian.PutUint64(raw[24:], uint64(i+1))
		slots[crypto.Keccak256Hash(raw[:])] = raw
	}
	return slots
}

func TestInventoryTraversal(t *testing.T) {
	for _, slots := range []map[common.Hash]common.Hash{
		{},
		inventorySample(1),
		inventorySample(2048),
		readBootstrapFixture(t).Slots,
		// Small siblings sharing a long prefix are embedded in the parent.
		{{31: 1}: {31: 1}, {31: 2}: {31: 2}, {0: 1}: {31: 3}},
	} {
		root, want, err := proofInventory(slots)
		require.NoError(t, err)
		got, err := storageNodes(root, slots)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func BenchmarkInventory(b *testing.B) {
	slots := inventorySample(80000)
	root, _, err := proofInventory(slots)
	require.NoError(b, err)
	b.Run("proofs", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _, err := proofInventory(slots)
			require.NoError(b, err)
		}
	})
	b.Run("traversal", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, err := storageNodes(root, slots)
			require.NoError(b, err)
		}
	})
}
