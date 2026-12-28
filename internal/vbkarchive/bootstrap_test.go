package vbkarchive

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/execution/types/accounts"
)

type interruptedWrite struct{ kv.RwDB }

func (db interruptedWrite) Update(ctx context.Context, f func(kv.RwTx) error) error {
	return db.RwDB.Update(ctx, func(tx kv.RwTx) error {
		if err := f(tx); err != nil {
			return err
		}
		return context.Canceled
	})
}

type bootstrapFixture struct {
	Header Header
	Slots  map[common.Hash]common.Hash
	Proof  accounts.AccProofResult
}

func readBootstrapFixture(t *testing.T) bootstrapFixture {
	t.Helper()
	var f bootstrapFixture
	raw, err := os.ReadFile("testdata/launch.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, &f))
	return f
}

func TestBootstrap(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	var err error
	a := f.Header
	child := func(h Header) Header {
		return Header{Number: h.Number + 1, Hash: common.Hash{byte(h.Number)}, ParentHash: h.Hash, StateRoot: h.StateRoot}
	}
	b := child(a)
	c := child(b)
	d := child(c)
	client := finalityServer(t, d, a, b, c, d)
	for _, limit := range []uint64{0, 4097} {
		db, openErr := Open(ctx, t.TempDir())
		require.NoError(t, openErr)
		_, limitErr := Bootstrap(ctx, db, client, limit)
		db.Close()
		require.ErrorContains(t, limitErr, "limit")
	}
	path := t.TempDir()
	open := func() kv.RwDB {
		db, openErr := Open(ctx, path)
		require.NoError(t, openErr)
		return db
	}
	check := func(db kv.RwDB, want Header) {
		require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
			got, readErr := checkpoint(tx)
			require.Equal(t, want, got)
			return readErr
		}))
	}
	func() {
		db := open()
		defer db.Close()
		before, statsErr := Stats(ctx, db)
		require.NoError(t, statsErr)
		require.ErrorIs(t, RepairInventory(ctx, interruptedWrite{db}, a, &f.Proof, f.Slots), context.Canceled)
		after, statsErr := Stats(ctx, db)
		require.NoError(t, statsErr)
		require.Equal(t, before, after)
		for _, h := range []Header{a, c} {
			require.NoError(t, RepairInventory(ctx, db, h, &f.Proof, f.Slots))
		}
		_, err = Bootstrap(ctx, db, client, 3)
		require.ErrorContains(t, err, "not archived")
		check(db, Header{})
		bad := d
		bad.ParentHash[0] ^= 1
		_, err = Bootstrap(ctx, db, finalityServer(t, bad, a, b, c, bad), 3)
		require.ErrorContains(t, err, "finalized parent conflict")
		damaged := crypto.Keccak256Hash(f.Proof.StorageProof[0].Proof[1])
		require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error { return tx.Delete(nodes, damaged[:]) }))
		_, err = Bootstrap(ctx, db, client, 1)
		require.NoError(t, err)
		_, err = Prove(ctx, db, uint64(a.Number), []common.Hash{common.HexToHash("0x05")})
		require.ErrorContains(t, err, "missing or corrupt node")
		require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
			cursor, cursorErr := readScan(tx)
			require.Zero(t, cursor)
			return cursorErr
		}))
		_, err = Bootstrap(ctx, db, client, 1)
		require.ErrorContains(t, err, "damaged storage version")
		require.NoError(t, RepairInventory(ctx, db, a, &f.Proof, f.Slots))
		racing := faultDB{RwDB: db, afterView: func() {
			got, scanErr := Bootstrap(ctx, db, client, 1)
			require.NoError(t, scanErr)
			require.Equal(t, uint64(a.Number), got.Verified)
			require.Zero(t, got.Finalized)
		}}
		_, err = Bootstrap(ctx, racing, client, 1)
		require.ErrorContains(t, err, "progress changed")
		check(db, Header{})
	}()
	db := open()
	defer db.Close()
	require.NoError(t, RepairInventory(ctx, db, b, &f.Proof, f.Slots))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = Bootstrap(canceled, db, client, 2)
	require.ErrorIs(t, err, context.Canceled)
	_, err = Bootstrap(ctx, db, finalityServer(t, c, a, b, c), 2)
	require.ErrorContains(t, err, "regressed")
	alt := d
	alt.Hash[1] ^= 1
	_, err = Bootstrap(ctx, db, finalityServer(t, alt, a, b, c, alt), 2)
	require.ErrorContains(t, err, "anchor conflict")
	fork := b
	fork.Hash[0] ^= 1
	_, err = Bootstrap(ctx, db, finalityServer(t, d, a, fork, c, d), 2)
	require.ErrorContains(t, err, "conflict")
	check(db, Header{})
	e := child(d)
	moved := finalityServer(t, e, a, b, c, d, e)
	_, err = Bootstrap(ctx, interruptedWrite{db}, moved, 2)
	require.ErrorIs(t, err, context.Canceled)
	check(db, Header{})
	got, err := Bootstrap(ctx, db, moved, 4096)
	require.NoError(t, err)
	require.Equal(t, uint64(c.Number), got.Finalized)
	check(db, c)
	again, retryErr := Bootstrap(ctx, db, client, 2)
	require.NoError(t, retryErr)
	require.Equal(t, got, again)
	require.NoError(t, Enqueue(ctx, db, d, &f.Proof, nil))
	_, err = Bootstrap(ctx, db, moved, 1)
	require.ErrorContains(t, err, "empty pending queue")
	check(db, c)
	last, err := Advance(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(d.Number), last)
	require.NoError(t, RepairInventory(ctx, db, e, &f.Proof, f.Slots))
	next := child(e)
	end := child(next)
	extended := finalityServer(t, end, d, e, next, end)
	_, err = Bootstrap(ctx, db, extended, 1)
	require.NoError(t, err)
	_, err = Advance(ctx, db, extended, 1)
	require.NoError(t, err)
	require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
		cursor, cursorErr := readScan(tx)
		require.Zero(t, cursor)
		return cursorErr
	}))
}

func TestBootstrapBeyondAdvanceLimit(t *testing.T) {
	ctx := t.Context()
	f := readBootstrapFixture(t)
	chain := make([]Header, 4098)
	chain[0] = f.Header
	for i := 1; i < len(chain); i++ {
		h := chain[i-1]
		h.Number++
		h.ParentHash = h.Hash
		h.Hash = crypto.Keccak256Hash(h.Hash[:])
		chain[i] = h
	}
	tip := chain[len(chain)-1]
	client := finalityServer(t, tip, chain...)
	dir := t.TempDir()
	func() {
		db, err := Open(ctx, dir)
		require.NoError(t, err)
		defer db.Close()
		require.NoError(t, Enqueue(ctx, db, chain[0], &f.Proof, f.Slots))
		require.NoError(t, Enqueue(ctx, db, tip, &f.Proof, nil))
		require.NoError(t, RepairInventory(ctx, db, f.Header, &f.Proof, f.Slots))
		// All synthetic heights share one account path and storage inventory.
		require.NoError(t, db.Update(ctx, func(tx kv.RwTx) error {
			r, loadErr := load(tx, launchHeight)
			if loadErr != nil {
				return loadErr
			}
			for _, h := range chain[1:] {
				r.Header = h
				data, encodeErr := json.Marshal(r)
				if encodeErr != nil {
					return encodeErr
				}
				if putErr := tx.Put(heights, dbutils.EncodeBlockNumber(uint64(h.Number)), data); putErr != nil {
					return putErr
				}
			}
			return nil
		}))
		_, err = Advance(ctx, db, client, 1)
		require.ErrorContains(t, err, "gap exceeds 4096")
		_, err = Bootstrap(ctx, db, client, 4096)
		require.ErrorContains(t, err, "empty pending queue")
		first, err := Recover(ctx, db, client, 4096)
		require.NoError(t, err)
		require.Equal(t, uint64(chain[4095].Number), first.Verified)
		require.Zero(t, first.Finalized)
	}()
	db, err := Open(ctx, dir)
	require.NoError(t, err)
	defer db.Close()
	checkCount := func(want uint64) {
		require.NoError(t, db.View(ctx, func(tx kv.Tx) error {
			count, countErr := tx.Count(pending)
			require.EqualValues(t, want, count)
			return countErr
		}))
	}
	_, err = Recover(ctx, interruptedWrite{db}, client, 1)
	require.ErrorIs(t, err, context.Canceled)
	checkCount(2)
	second, err := Recover(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(tip.Number-1), second.Finalized)
	checkCount(1)
	last, err := Advance(ctx, db, client, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(tip.Number), last)
	checkCount(0)
}
