package main

import (
	"bytes"
	"encoding/json"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc"
)

func TestLiveShadowCommand(t *testing.T) {
	var fixture struct {
		Header vbkarchive.Header
		Proof  map[string]any
	}
	data, err := os.ReadFile("../../internal/vbkarchive/testdata/launch.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &fixture))
	h := fixture.Header
	n := uint64(h.Number)
	keys := []common.Hash{{31: 5}, {30: 3, 31: 231}}
	for _, fault := range []string{"", "stale", "writer", "missing", "queue", "unpublished", "wrong_network", "native", "archive", "private", "changed", "missing_field"} {
		t.Run(fault, func(t *testing.T) {
			seen := 0
			handler := func(private bool) http.HandlerFunc {
				return func(w http.ResponseWriter, r *http.Request) {
					var req struct {
						ID     json.RawMessage
						Method string
						Params []json.RawMessage
					}
					if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&req)) {
						return
					}
					var result any
					switch req.Method {
					case "vbk_status":
						assert.True(t, private)
						stamp := time.Now().Unix()
						if fault == "stale" {
							stamp -= 120
						}
						status := map[string]any{"checkpoint": n, "lastPollUnix": stamp, "state": "ok", "pendingFull": fault == "queue", "writerFailed": fault == "writer"}
						if fault == "missing" {
							delete(status, "writerFailed")
						}
						if fault == "unpublished" {
							status["checkpoint"] = n - 1
						}
						result = status
					case "eth_chainId":
						assert.False(t, private)
						result = "0x1"
						if fault == "wrong_network" {
							result = "0x5"
						}
					case "eth_getHeaderByNumber":
						assert.False(t, private)
						seen++
						header := h
						if fault == "changed" && seen == 4 {
							header.Hash[0] ^= 1
						}
						result = header
					case "eth_getProof", "vbk_getArchivedProof":
						strict := req.Method == "vbk_getArchivedProof"
						var selector any = rpc.BlockNumberOrHashWithHash(h.Hash, true)
						if private && !strict {
							selector = hexutil.EncodeUint64(n)
						}
						want, _ := json.Marshal([]any{vbkarchive.CaptureTarget(), keys, selector})
						got, _ := json.Marshal(req.Params)
						assert.JSONEq(t, string(want), string(got))
						proof := maps.Clone(fixture.Proof)
						if fault == "native" && !private || fault == "archive" && strict || fault == "private" && private && !strict {
							proof["balance"] = "0x123"
						}
						if fault == "missing_field" && strict {
							delete(proof, "nonce")
						}
						result = proof
					default:
						t.Errorf("unexpected RPC %s", req.Method)
					}
					w.Header().Set("Content-Type", "application/json")
					assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result}))
				}
			}
			native := httptest.NewServer(handler(false))
			defer native.Close()
			private := httptest.NewServer(handler(true))
			defer private.Close()
			port := strconv.Itoa(private.Listener.Addr().(*net.TCPAddr).Port)
			var out bytes.Buffer
			err := liveShadow(t.Context(), native.URL, []string{port, strconv.FormatUint(n, 10), keys[0].Hex(), keys[1].Hex()}, 5*time.Second, &out)
			if fault != "" {
				require.Error(t, err)
				require.Empty(t, out.String())
				return
			}
			require.NoError(t, err)
			var got vbkarchive.LiveComparison
			require.NoError(t, json.Unmarshal(out.Bytes(), &got))
			require.Equal(t, h.Hash, got.Hash)
			require.Equal(t, n, got.Checkpoint)
			require.Len(t, got.Values, 2)
			out.Reset()
			require.NoError(t, liveShadow(t.Context(), native.URL, []string{port, "checkpoint", keys[0].Hex(), keys[1].Hex()}, 5*time.Second, &out))
			var latest vbkarchive.LiveComparison
			require.NoError(t, json.Unmarshal(out.Bytes(), &latest))
			require.Equal(t, got, latest)
		})
	}
}

func TestLiveShadowArguments(t *testing.T) {
	for _, args := range [][]string{nil, {"0", "checkpoint"}, {"65536", "checkpoint"}, {"12", "0"}, {"5", "checkpoint", "0x05"}} {
		var out bytes.Buffer
		require.Error(t, liveShadow(t.Context(), "", args, time.Second, &out))
		require.Empty(t, out.String())
	}
}
