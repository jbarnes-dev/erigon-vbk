package trie

import (
	"encoding/json"
	"os"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
)

func TestVBKStorageUpdates(t *testing.T) {
	var cases []struct {
		Height  uint64
		Before  common.Hash
		After   common.Hash
		Paths   []hexutil.Bytes
		Changes map[common.Hash]hexutil.Bytes
		Added   []common.Hash
	}
	data, err := os.ReadFile("testdata/vbk_updates.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &cases))
	require.Len(t, cases, 2)
	for _, tc := range cases {
		t.Run(strconv.FormatUint(tc.Height, 10), func(t *testing.T) {
			require.Len(t, tc.Changes, 11)
			old := make(map[common.Hash]Node, len(tc.Paths))
			for _, raw := range tc.Paths {
				node, err := decodeTrieNode(raw)
				require.NoError(t, err)
				old[crypto.Keccak256Hash(raw)] = node
			}
			// These leaves contain storage words, so start inside the storage trie.
			root, err := resolveHashNodes(old[tc.Before], old, true)
			require.NoError(t, err)
			tree := NewInMemoryTrie(root)
			require.Equal(t, tc.Before, tree.Hash())
			insertions := 0
			for key, value := range tc.Changes {
				prev, resolved := tree.Get(key[:])
				require.True(t, resolved, "missing path for %s", key)
				require.NotEmpty(t, value)
				require.NotEqual(t, prev, []byte(value))
				if len(prev) == 0 {
					insertions++
				}
				tree.Update(key[:], value)
			}
			require.Equal(t, 4, insertions)
			require.Equal(t, tc.After, tree.Hash())

			encoded, err := tree.RLPEncode()
			require.NoError(t, err)
			added := make([]common.Hash, 0, len(encoded))
			payload := 0
			for _, raw := range encoded {
				hash := crypto.Keccak256Hash(raw)
				if _, exists := old[hash]; !exists && len(raw) >= 32 {
					added = append(added, hash)
					payload += len(raw)
				}
			}
			require.ElementsMatch(t, tc.Added, added)
			t.Logf("prior nodes=%d new nodes=%d encoded bytes=%d", len(old), len(added), payload)
		})
	}
}
