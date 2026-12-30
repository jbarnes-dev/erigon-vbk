package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/rpc"
)

func TestSyncRetryPolicy(t *testing.T) {
	for _, transient := range []error{
		errSourceSyncing,
		rpc.HTTPError{StatusCode: 429},
		rpc.HTTPError{StatusCode: 503},
		&rpc.CustomError{Code: rpc.ErrCodeServerOverloaded},
		&url.Error{Err: syscall.ECONNRESET}, &url.Error{Err: io.EOF},
		&url.Error{Err: context.DeadlineExceeded},
	} {
		calls := 0
		var log bytes.Buffer
		err := retrySync(t.Context(), 7339, []time.Duration{0, 0}, &log, func() error {
			calls++
			return fmt.Errorf("sync height 22030299: %w", transient)
		})
		require.ErrorContains(t, err, "sync height 22030299")
		require.Equal(t, 3, calls)
		require.Contains(t, log.String(), "sync batch 7339")
		require.Contains(t, log.String(), "retry 2/2")
	}
	for _, terminal := range []error{
		errors.New("proof mismatch: HTTP 503"), errors.New("bootstrap anchor conflict"),
		rpc.HTTPError{StatusCode: 401},
		&rpc.CustomError{Code: -32000, Message: "timeout"},
		errors.New("invalid eth_syncing response"), context.Canceled, io.ErrUnexpectedEOF,
		&url.Error{Err: errors.New("redirect refused")}, syscall.ENOSPC,
	} {
		calls := 0
		err := retrySync(t.Context(), 1, []time.Duration{0}, io.Discard, func() error {
			calls++
			return terminal
		})
		require.Equal(t, terminal, err)
		require.Equal(t, 1, calls)
	}
}

func TestSyncRetryCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	err := retrySync(ctx, 1, []time.Duration{time.Minute}, io.Discard, func() error {
		calls++
		cancel()
		return errSourceSyncing
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, calls)
}

func TestSyncInterruptedResponse(t *testing.T) {
	for _, mode := range []string{"truncated", "timeout", "malformed", "syncing", "overloaded"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct{ ID json.RawMessage }
				if json.NewDecoder(r.Body).Decode(&req) != nil {
					return
				}
				response := map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": false}
				if calls.Add(1) == 1 {
					switch mode {
					case "truncated", "timeout":
						w.Header().Set("Content-Length", "100")
						_, _ = io.WriteString(w, "{")
						if mode == "timeout" {
							w.(http.Flusher).Flush()
							<-r.Context().Done()
						}
						return
					case "malformed":
						_, _ = io.WriteString(w, "{")
						return
					case "syncing":
						response["result"] = map[string]string{"startingBlock": "0x0", "currentBlock": "0x5", "highestBlock": "0x6"}
					case "overloaded":
						delete(response, "result")
						response["error"] = map[string]any{"code": rpc.ErrCodeServerOverloaded, "message": "busy"}
					}
				}
				_ = json.NewEncoder(w).Encode(response)
			}))
			defer srv.Close()
			client, err := rpc.DialHTTPWithClient(srv.URL, &http.Client{Transport: syncTransport{timeout: 500 * time.Millisecond}}, log.New())
			require.NoError(t, err)
			defer client.Close()
			var out bytes.Buffer
			err = retrySync(t.Context(), 7339, []time.Duration{0}, &out, func() error { return checkSource(t.Context(), client) })
			if mode == "malformed" {
				require.Error(t, err)
				require.Empty(t, out.String())
				require.Equal(t, int32(1), calls.Load())
				return
			}
			require.NoError(t, err)
			require.Equal(t, int32(2), calls.Load())
			require.Contains(t, out.String(), "retry 1/1")
		})
	}
}
