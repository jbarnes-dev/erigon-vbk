package jsonrpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

const archiveRPCMaxBody = 128 << 10

type archiveProofAPI struct {
	api *APIImpl
}

func (a archiveProofAPI) GetProof(ctx context.Context, address common.Address, keys StorageKeys, block *rpc.BlockNumberOrHash) (*accounts.AccProofResult, error) {
	return a.api.GetProof(ctx, address, keys, block)
}

type archiveDiagnostic struct{ api *APIImpl }

// GetArchivedProof is registered only on the dedicated loopback listener.
func (a archiveDiagnostic) GetArchivedProof(ctx context.Context, address common.Address, keys StorageKeys, block rpc.BlockNumberOrHash) (*accounts.AccProofResult, error) {
	return a.api.resolveProof(ctx, address, keys, &block, true)
}

// StartArchiveRPC assigns the archive to a dedicated API instance and serves it
// on IPv4 loopback. Call stop before closing the execution or archive database.
func StartArchiveRPC(ctx context.Context, port int, api *APIImpl, archive kv.RoDB, status any, logger log.Logger) (func(), error) {
	if port <= 0 || port > 65535 {
		return nil, fmt.Errorf("invalid archive RPC port %d", port)
	}
	_, stop, err := startArchiveRPC(ctx, port, api, archive, status, logger)
	return stop, err
}

func startArchiveRPC(ctx context.Context, port int, api *APIImpl, archive kv.RoDB, status any, logger log.Logger) (string, func(), error) {
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	server := rpc.NewServer(1, false, false, true, logger, 0)
	server.SetAllowList(rpc.AllowList{"eth_getProof": {}, "vbk_status": {}, "vbk_getArchivedProof": {}})
	server.SetBatchLimit(8)
	if err := server.RegisterName("eth", archiveProofAPI{api}); err != nil {
		return "", nil, err
	}
	if err := server.RegisterName("vbk", status); err != nil {
		return "", nil, err
	}
	if err := server.RegisterName("vbk", archiveDiagnostic{api}); err != nil {
		return "", nil, err
	}
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp4", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)))
	if err != nil {
		return "", nil, err
	}
	api.proofArchive = archive
	runCtx, cancel := context.WithCancel(ctx)
	addr := listener.Addr().String()
	inflight := make(chan struct{}, 1)
	httpServer := &http.Server{
		BaseContext:       func(net.Listener) context.Context { return runCtx },
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       time.Minute,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Host != addr || len(r.Header.Values("Origin")) != 0 {
				http.Error(w, "invalid host or origin", http.StatusForbidden)
				return
			}
			if r.Method != http.MethodPost {
				w.Header().Set("Allow", http.MethodPost)
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			if r.ContentLength > archiveRPCMaxBody {
				http.Error(w, "request too large", http.StatusRequestEntityTooLarge)
				return
			}
			select {
			case inflight <- struct{}{}:
				defer func() { <-inflight }()
			default:
				http.Error(w, "archive RPC busy", http.StatusServiceUnavailable)
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, archiveRPCMaxBody)
			server.ServeHTTP(w, r)
		}),
	}
	served := make(chan struct{})
	go func() {
		defer close(served)
		if serveErr := httpServer.Serve(listener); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			logger.Error("Archive RPC listener stopped", "err", serveErr)
			cancel()
		}
	}()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-runCtx.Done()
		// Keep waiting after cancellation so the caller can safely close the databases.
		if shutdownErr := httpServer.Shutdown(context.Background()); shutdownErr != nil {
			logger.Warn("Archive RPC shutdown", "err", shutdownErr)
		}
		<-served
		server.Stop()
	}()
	return "http://" + addr, func() {
		cancel()
		<-stopped
	}, nil
}
