package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/internal/vbkarchive"
)

func TestRecoveryStatusCommand(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	var output bytes.Buffer
	run := func(args ...string) error {
		return monitor(ctx, path, "://invalid", append([]string{"recovery-status"}, args...), &output)
	}
	require.ErrorContains(t, run("1"), "takes no arguments")
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	require.Error(t, monitor(short, path, "://invalid", []string{"recovery-status"}, &output))
	_, err := os.Stat(filepath.Join(path, "vbk-mainnet-v1"))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Empty(t, output.String())
	db, err := vbkarchive.Open(ctx, path)
	require.NoError(t, err)
	db.Close()
	require.NoError(t, run())
	require.JSONEq(t, `{"checkpoint":0,"nextHeight":18272987,"pending":0,"pendingFull":false}`, output.String())
}
