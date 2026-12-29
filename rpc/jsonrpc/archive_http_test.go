package jsonrpc

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/rpc"
)

type blockingArchiveStatus struct {
	started  chan struct{}
	canceled chan struct{}
	release  chan struct{}
}

func (s blockingArchiveStatus) Status(ctx context.Context) string {
	close(s.started)
	<-ctx.Done()
	close(s.canceled)
	<-s.release
	return "stopped"
}

func TestArchiveRPCShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	logger := log.New()
	release := make(chan struct{})
	status := blockingArchiveStatus{make(chan struct{}), make(chan struct{}), release}
	_, err := StartArchiveRPC(ctx, 0, &APIImpl{}, nil, status, logger)
	require.ErrorContains(t, err, "invalid archive RPC port")
	url, stop, err := startArchiveRPC(ctx, 0, &APIImpl{}, nil, status, logger)
	require.NoError(t, err)
	t.Cleanup(stop)
	t.Cleanup(func() { close(release) })

	request := func(method, host, origin, body string, code int) {
		t.Helper()
		req, reqErr := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
		require.NoError(t, reqErr)
		if host != "" {
			req.Host = host
		}
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		req.Header.Set("Content-Type", "application/json")
		response, reqErr := http.DefaultClient.Do(req)
		require.NoError(t, reqErr)
		require.NoError(t, response.Body.Close())
		require.Equal(t, code, response.StatusCode)
	}
	const call = `{"jsonrpc":"2.0","method":"vbk_status","id":1}`
	request(http.MethodPost, "example.test", "", call, http.StatusForbidden)
	request(http.MethodPost, "", "http://example.test", call, http.StatusForbidden)
	request(http.MethodGet, "", "", "", http.StatusMethodNotAllowed)
	request(http.MethodPost, "", "", strings.Repeat(" ", archiveRPCMaxBody+1), http.StatusRequestEntityTooLarge)

	client, err := rpc.DialContext(ctx, url, logger)
	require.NoError(t, err)
	defer client.Close()
	requestDone := make(chan error, 1)
	go func() {
		var result string
		requestDone <- client.CallContext(ctx, &result, "vbk_status")
	}()
	select {
	case err = <-requestDone:
		t.Fatalf("RPC handler exited before shutdown: %v", err)
	case <-status.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	request(http.MethodPost, "", "", call, http.StatusServiceUnavailable)
	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("shutdown returned before canceling handler")
	case <-status.canceled:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-stopped:
		t.Fatal("shutdown returned with a handler still running")
	default:
	}
}
