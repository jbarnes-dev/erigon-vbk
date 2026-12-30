package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/shirou/gopsutil/v4/disk"

	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc"
)

type syncOptions struct {
	timeout, pause time.Duration
	reserve        uint64
	incremental    bool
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
	free, err := availableSpace(ctx, path, opts.reserve)
	if err != nil {
		return err
	}
	httpClient := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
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
			free, err = availableSpace(ctx, path, opts.reserve)
			if err != nil {
				return err
			}
		}
		started := time.Now()
		batch, cancel := context.WithTimeout(ctx, opts.timeout)
		var syncing json.RawMessage
		err = client.CallContext(batch, &syncing, "eth_syncing")
		if err == nil && !bytes.Equal(syncing, []byte("false")) {
			err = errors.New("source did not report eth_syncing=false")
		}
		var status vbkarchive.BootstrapStatus
		if err == nil {
			status, err = vbkarchive.SyncBatch(batch, db, client, limit, opts.incremental)
		}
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
