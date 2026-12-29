package vbkarchive

import (
	"bytes"
	"context"
	"flag"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/db/kv"
)

// Exit in the child without running any cleanup, including MDBX Close.
// Intercept the actual writes so a transaction layout change fails the test.
const crashExit = 86

type crashDB struct {
	kv.RwDB
	phase string
}

type crashTx struct {
	kv.RwTx
	phase     string
	published bool
	verified  bool
}

func (tx *crashTx) Put(table string, key, value []byte) error {
	if err := tx.RwTx.Put(table, key, value); err != nil {
		return err
	}
	if table == heights && tx.phase == "ingest" {
		os.Exit(crashExit)
	}
	if table == progress && bytes.Equal(key, bootstrapKey) {
		if tx.phase == "cursor" {
			os.Exit(crashExit)
		}
		tx.verified = true
	}
	if table == progress && string(key) == "finalized" {
		if tx.phase == "cleanup" {
			os.Exit(crashExit)
		}
		tx.published = true
	}
	return nil
}

func (db crashDB) Update(ctx context.Context, f func(kv.RwTx) error) error {
	var wrapped *crashTx
	err := db.RwDB.Update(ctx, func(tx kv.RwTx) error {
		wrapped = &crashTx{RwTx: tx, phase: db.phase}
		return f(wrapped)
	})
	if err == nil && wrapped.verified && db.phase == "verified" {
		os.Exit(crashExit)
	}
	if err == nil && wrapped.published && db.phase == "published" {
		os.Exit(crashExit)
	}
	return err
}

func TestAdvanceProcessExit(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	f.Proof.StorageProof = nil
	a := f.Header
	b := Header{Number: a.Number + 1, ParentHash: a.Hash, Hash: common.Hash{2}, StateRoot: a.StateRoot}
	orphan := b
	orphan.Hash = common.Hash{3}
	c := Header{Number: b.Number + 1, ParentHash: b.Hash, Hash: common.Hash{4}, StateRoot: b.StateRoot}
	client := finalityServer(t, c, a, b, c)
	phases := []string{"ingest", "cleanup", "published"}
	if flag.Arg(0) == "vbk-crash-child" {
		require.Equal(t, 3, flag.NArg())
		phase, path := flag.Arg(1), flag.Arg(2)
		require.Contains(t, phases, phase)
		require.NotEmpty(t, path)
		db, err := Open(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		_, err = Advance(ctx, crashDB{db, phase}, client, 1)
		require.NoError(t, err)
		t.Fatal("child missed the selected transaction boundary")
	}
	for _, phase := range phases {
		t.Run(phase, func(t *testing.T) {
			path := t.TempDir()
			func() {
				db, err := Open(ctx, path)
				require.NoError(t, err)
				defer db.Close()
				for _, h := range []Header{a, orphan, c, b} {
					require.NoError(t, Enqueue(ctx, db, h, &f.Proof, f.Slots))
				}
				last, err := Advance(ctx, db, client, 1)
				require.NoError(t, err)
				require.Equal(t, uint64(a.Number), last)
			}()
			crashArchiveChild(t, "TestAdvanceProcessExit", phase, path)
			db, err := Open(ctx, path)
			require.NoError(t, err)
			defer db.Close()
			want := a
			if phase == "published" {
				want = b
			}
			snapshot, err := InspectRecovery(ctx, db)
			require.NoError(t, err)
			require.Equal(t, uint64(want.Number), snapshot.Checkpoint)
			require.Equal(t, uint64(want.Number)+1, snapshot.NextHeight)
			require.Equal(t, uint64(c.Number), snapshot.LastPending)
			require.Equal(t, snapshot.NextHeight, snapshot.FirstPending)
			if phase == "cleanup" {
				require.Equal(t, &b.Hash, snapshot.SavedNextHash)
			} else {
				require.Nil(t, snapshot.SavedNextHash)
			}
			require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
				last, readErr := checkpoint(tx)
				require.NoError(t, readErr)
				require.Equal(t, want, last)
				saved, readErr := load(tx, uint64(b.Number))
				require.NoError(t, readErr)
				if phase == "ingest" {
					require.Nil(t, saved)
				} else {
					require.NotNil(t, saved)
					require.Equal(t, b, saved.Header)
					_, readErr = checkedRecord(tx, b)
					require.NoError(t, readErr)
				}
				for _, h := range []Header{b, orphan, c} {
					found, readErr := tx.Has(pending, candidateKey(h))
					require.NoError(t, readErr)
					require.Equal(t, h == c || phase != "published", found)
				}
				return nil
			}))
			proof, err := Lookup(ctx, db, delegator, b, nil)
			require.NoError(t, err)
			require.Equal(t, phase == "published", proof != nil)
			for range 2 {
				last, advanceErr := Advance(ctx, db, client, 2)
				require.NoError(t, advanceErr)
				require.Equal(t, uint64(c.Number), last)
			}
			status, err := Health(ctx, db, client, 0)
			require.NoError(t, err)
			require.Zero(t, status.Pending)
			for _, h := range []Header{a, b, c} {
				p, lookupErr := Lookup(ctx, db, delegator, h, []common.Hash{{31: 5}})
				require.NoError(t, lookupErr)
				require.NotNil(t, p)
				require.Len(t, p.StorageProof, 1)
			}
			p, err := Lookup(ctx, db, delegator, orphan, nil)
			require.ErrorContains(t, err, "archived header conflict")
			require.Nil(t, p)
		})
	}
}

func crashArchiveChild(t *testing.T, name, phase, path string) {
	t.Helper()
	binary, err := os.Executable()
	require.NoError(t, err)
	childCtx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(childCtx, binary, "-test.run=^"+name+"$", "--", "vbk-crash-child", phase, path)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", out)
	require.Equal(t, crashExit, exit.ExitCode(), "%s", out)
}

func TestCatchUpProcessExit(t *testing.T) {
	ctx := t.Context()
	phases := []string{"ingest", "cleanup", "published"}
	if flag.Arg(0) == "vbk-crash-child" {
		require.Equal(t, 3, flag.NArg())
		phase, path := flag.Arg(1), flag.Arg(2)
		require.Contains(t, phases, phase)
		require.NotEmpty(t, path)
		source := readHistoricalRPC(t)
		db, err := OpenExclusive(ctx, path)
		require.NoError(t, err)
		defer db.Close()
		_, err = CatchUp(ctx, crashDB{db, phase}, source.client(t), 1)
		require.NoError(t, err)
		t.Fatal("child missed the selected transaction boundary")
	}
	for _, phase := range phases {
		t.Run(phase, func(t *testing.T) {
			path := t.TempDir()
			s := readHistoricalRPC(t)
			s.seed(t, path)
			crashArchiveChild(t, "TestCatchUpProcessExit", phase, path)
			func() {
				db, err := OpenExclusive(ctx, path)
				require.NoError(t, err)
				defer db.Close()
				s.checkInterrupted(t, db, phase)
				last, err := CatchUp(ctx, db, s.client(t), 3)
				require.NoError(t, err)
				require.Equal(t, uint64(launchHeight+3), last)
				if phase == "ingest" {
					require.Equal(t, []uint64{launchHeight + 1, launchHeight + 2}, s.requests)
					require.Equal(t, 1, s.pages)
				} else {
					require.Equal(t, []uint64{launchHeight + 2}, s.requests)
					require.Zero(t, s.pages)
				}
			}()
			s.verify(t, path)
		})
	}
}
