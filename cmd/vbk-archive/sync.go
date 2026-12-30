package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/shirou/gopsutil/v4/disk"

	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc"
)

type syncOptions struct {
	timeout, pause time.Duration
	reserve        uint64
	incremental    bool
	retries        int
}

type syncProgress struct {
	vbkarchive.BootstrapStatus
	Started    time.Time `json:"started"`
	ElapsedMS  int64     `json:"elapsed_ms"`
	FreeBefore uint64    `json:"free_bytes_before"`
	Complete   bool      `json:"complete"`
}

func availableSpace(ctx context.Context, path string, reserve uint64) (uint64, error) {
	// The database subdirectory can be a separate mount. On first
	// creation only its parent exists, so check that filesystem instead.
	target := filepath.Join(path, "vbk-mainnet-v1")
	if _, err := os.Stat(target); errors.Is(err, os.ErrNotExist) {
		target = path
	} else if err != nil {
		return 0, err
	}
	usage, err := disk.UsageWithContext(ctx, target)
	if err != nil {
		return 0, err
	}
	if usage.Free>>30 < reserve {
		return 0, fmt.Errorf("sync stopped with %d free bytes below %d GiB reserve", usage.Free, reserve)
	}
	return usage.Free, nil
}

func syncArchive(ctx context.Context, path, url string, args []string, opts syncOptions, out io.Writer) error {
	if len(args) < 1 || len(args) > 2 || opts.timeout <= 0 || opts.pause < 0 || opts.reserve == 0 {
		return errors.New("expected sync LIMIT [BATCHES], positive timeout and reserve, nonnegative pause")
	}
	if opts.retries < 0 || opts.retries > len(syncBackoff) {
		return errors.New("sync-retries must be between 0 and 5")
	}
	limit, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil || limit == 0 || limit > 4096 {
		return errors.New("sync limit must be 1 to 4096")
	}
	batches := uint64(1)
	if len(args) == 2 {
		batches, err = strconv.ParseUint(args[1], 10, 64)
		if err != nil || batches == 0 {
			return errors.New("expected positive batch count")
		}
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if _, err = os.Stat(path); err != nil {
		return fmt.Errorf("sync requires existing parent directory: %w", err)
	}
	_, err = availableSpace(ctx, path, opts.reserve)
	if err != nil {
		return err
	}
	httpClient := &http.Client{Transport: syncTransport{timeout: 30 * time.Second}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	client, err := rpc.DialHTTPWithClient(url, httpClient, log.New())
	if err != nil {
		return err
	}
	defer client.Close()
	db, err := vbkarchive.OpenExclusive(ctx, path)
	if err != nil {
		return fmt.Errorf("open archive exclusively: %w", err)
	}
	defer db.Close()
	enc := json.NewEncoder(out)
	for i := range batches {
		if i > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(opts.pause):
			}
		}
		started := time.Now()
		batch, cancel := context.WithTimeout(ctx, opts.timeout)
		var free uint64
		var status vbkarchive.BootstrapStatus
		err = retrySync(batch, i+1, syncBackoff[:opts.retries], os.Stderr, func() error {
			var spaceErr error
			free, spaceErr = availableSpace(batch, path, opts.reserve)
			if spaceErr != nil {
				return spaceErr
			}
			if err := checkSource(batch, client); err != nil {
				return err
			}
			// Re-enter from the durable cursor, including all canonicality checks.
			var syncErr error
			status, syncErr = vbkarchive.SyncBatch(batch, db, client, limit, opts.incremental)
			return syncErr
		})
		cancel()
		if err != nil {
			return fmt.Errorf("sync batch %d stopped, check recovery-status: %w", i+1, err)
		}
		progress := syncProgress{status, started.UTC(), time.Since(started).Milliseconds(), free, status.Finalized == status.Target}
		if writeErr := enc.Encode(progress); writeErr != nil {
			return writeErr
		}
		if progress.Complete {
			return nil
		}
	}
	return nil
}

// Preserve the origin of a short HTTP body. rpc.Client otherwise returns
// the same untyped read errors that local database or proof readers can emit.
type syncTransport struct{ timeout time.Duration }

func (t syncTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	// Apply the per-request deadline here so the client cannot replace a
	// tagged body read timeout with an unqualified context error.
	ctx, cancel := context.WithTimeout(r.Context(), t.timeout)
	resp, err := http.DefaultTransport.RoundTrip(r.WithContext(ctx))
	if err != nil {
		cancel()
		return nil, err
	}
	resp.Body = syncBody{resp.Body, cancel}
	return resp, nil
}

type syncBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b syncBody) Close() error {
	defer b.cancel()
	return b.ReadCloser.Close()
}

func (b syncBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		return n, &url.Error{Op: "read RPC response", Err: err}
	}
	return n, err
}

var (
	syncBackoff      = [...]time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, time.Minute}
	errSourceSyncing = errors.New("eth_syncing reports source syncing")
)

func checkSource(ctx context.Context, client *rpc.Client) error {
	var raw json.RawMessage
	if err := client.CallContext(ctx, &raw, "eth_syncing"); err != nil {
		return err
	}
	if bytes.Equal(raw, []byte("false")) {
		return nil
	}
	var progress struct {
		StartingBlock, CurrentBlock, HighestBlock *hexutil.Uint64
	}
	if bytes.Equal(raw, []byte("true")) || (json.Unmarshal(raw, &progress) == nil &&
		progress.StartingBlock != nil && progress.CurrentBlock != nil && progress.HighestBlock != nil) {
		return errSourceSyncing
	}
	return errors.New("invalid eth_syncing response")
}

// Only recognize typed source failures. Never infer retryability from RPC
// messages, local database errors or proof validation text.
func transientSource(err error) string {
	if errors.Is(err, errSourceSyncing) {
		return "source syncing"
	}
	if failure, ok := errors.AsType[rpc.Error](err); ok && failure.ErrorCode() == rpc.ErrCodeServerOverloaded {
		return "RPC overloaded"
	}
	if resp, ok := errors.AsType[rpc.HTTPError](err); ok {
		switch resp.StatusCode {
		case 408, 429, 500, 502, 503, 504:
			return fmt.Sprintf("HTTP %d", resp.StatusCode)
		}
	}
	if transport, ok := errors.AsType[*url.Error](err); ok &&
		(transport.Timeout() || errors.Is(transport, syscall.ECONNREFUSED) ||
			errors.Is(transport, syscall.ECONNRESET) || errors.Is(transport, syscall.EPIPE) ||
			errors.Is(transport, io.EOF) || errors.Is(transport, io.ErrUnexpectedEOF)) {
		return "RPC transport failure"
	}
	return ""
}

func retrySync(ctx context.Context, batch uint64, delays []time.Duration, logOut io.Writer, attempt func() error) error {
	for i := 0; ; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := attempt()
		if err == nil || i == len(delays) {
			return err
		}
		reason := transientSource(err)
		if reason == "" {
			return err
		}
		fmt.Fprintf(logOut, "%s sync batch %d: %s, retry %d/%d in %s\n", time.Now().UTC().Format(time.RFC3339), batch, reason, i+1, len(delays), delays[i])
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delays[i]):
		}
	}
}
