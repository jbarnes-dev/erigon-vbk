package vbkarchive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/db/kv/dbutils"
	"github.com/erigontech/erigon/execution/commitment/witness"
	"github.com/erigontech/erigon/execution/rlp"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

const (
	MaxCaptureWords = 4096
	maxPending      = 1024
	maxCaptureBytes = 1 << 20
	pending         = "Pending"
	progress        = "Progress"
)

var (
	// ErrRetiredCapture means the checkpoint already covers a different block.
	ErrRetiredCapture  = errors.New("capture conflicts with published block")
	ErrPendingFull     = errors.New("pending queue full")
	ErrCaptureTooLarge = errors.New("capture too large")
	ErrCaptureGap      = errors.New("missing canonical capture")
)

type candidate struct {
	Header Header
	Proof  accounts.AccProofResult
	Words  map[common.Hash]common.Hash
}

func candidateKey(h Header) []byte {
	return append(dbutils.EncodeBlockNumber(uint64(h.Number)), h.Hash[:]...)
}

// Enqueue runs on the archive writer. Competing blocks must coexist until
// finality. Never call it on the execution goroutine.
func Enqueue(ctx context.Context, db kv.RwDB, h Header, proof *accounts.AccProofResult, words map[common.Hash]common.Hash) error {
	if proof == nil || h.ParentHash == (common.Hash{}) {
		return errors.New("missing proof or parent")
	}
	if len(words) > MaxCaptureWords {
		return ErrCaptureTooLarge
	}
	if err := checkAccount(h, proof); err != nil {
		return err
	}
	next := candidate{Header: h, Proof: *proof, Words: words}
	data, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if len(data) > maxCaptureBytes {
		return ErrCaptureTooLarge
	}
	return db.Update(ctx, func(tx kv.RwTx) error {
		stored, loadErr := load(tx, uint64(h.Number))
		if loadErr != nil {
			return loadErr
		}
		if stored != nil {
			if stored.Header == h {
				return nil
			}
			if stored.Header.Hash == h.Hash {
				return errors.New("capture conflicts with archived header")
			}
			if _, err := checkedRecord(tx, stored.Header); err != nil {
				return err
			}
			last, err := checkpoint(tx)
			if err != nil {
				return err
			}
			if last.Number >= h.Number {
				return ErrRetiredCapture
			}
			// Promotion saves the winner before checkpoint cleanup. Preserve
			// competing captures in that window just as before ingestion. A
			// standalone backfill without a queued winner is still a conflict.
			winner, err := readCandidate(tx, stored.Header)
			if errors.Is(err, ErrCaptureGap) {
				return errors.New("capture conflicts with archived header")
			}
			if err != nil {
				return err
			}
			if winner.Header != stored.Header {
				return errors.New("queued winner header mismatch")
			}
		}
		key := candidateKey(h)
		old, readErr := tx.GetOne(pending, key)
		if readErr != nil {
			return readErr
		}
		if old != nil {
			if bytes.Equal(old, data) {
				return nil
			}
			return checkRetry(tx, old, next)
		}
		scanning, scanErr := tx.Has(progress, bootstrapKey)
		if scanErr != nil {
			return scanErr
		}
		if scanning {
			return errors.New("bootstrap in progress")
		}
		count, countErr := tx.Count(pending)
		if countErr != nil {
			return countErr
		}
		if count >= maxPending {
			return ErrPendingFull
		}
		return tx.Put(pending, key, data)
	})
}

// Raw execution can report a redundant write omitted by a BAL. Keep the
// original candidate and require independent evidence for every extra word.
func checkRetry(tx kv.Tx, old []byte, next candidate) error {
	conflict := errors.New("conflicting capture for same hash")
	var prior candidate
	if len(old) > maxCaptureBytes {
		return conflict
	}
	if err := json.Unmarshal(old, &prior); err != nil {
		return err
	}
	words := next.Words
	next.Words = prior.Words
	encoded, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if !bytes.Equal(encoded, old) || len(prior.Words) > MaxCaptureWords {
		return conflict
	}
	if len(words) == 0 && len(prior.Words) == 0 {
		return nil
	}

	root := next.Proof.StorageHash
	known, err := knownVersion(tx, root)
	if err != nil {
		return err
	}
	if !known {
		return conflict
	}
	read := nodeReader(tx)
	check := func(a, b map[common.Hash]common.Hash) error {
		for key, value := range a {
			if other, found := b[key]; found {
				if other != value {
					return conflict
				}
				continue
			}
			_, raw, err := witness.ProofFromReader(read, root[:], key[:])
			if err != nil {
				return err
			}
			var word []byte
			if raw != nil {
				if err := rlp.DecodeBytes(raw, &word); err != nil {
					return err
				}
			}
			if !bytes.Equal(word, bytes.TrimLeft(value[:], "\x00")) {
				return conflict
			}
		}
		return nil
	}
	if err := check(words, prior.Words); err != nil {
		return err
	}
	return check(prior.Words, words)
}

func checkpoint(tx kv.Tx) (Header, error) {
	var h Header
	data, err := tx.GetOne(progress, []byte("finalized"))
	if err != nil || data == nil {
		return h, err
	}
	if decodeErr := json.Unmarshal(data, &h); decodeErr != nil {
		return h, decodeErr
	}
	stored, err := load(tx, uint64(h.Number))
	if err != nil {
		return h, err
	}
	if h.Number < launchHeight || h.ParentHash == (common.Hash{}) || stored == nil || stored.Header != h {
		return h, errors.New("invalid archive checkpoint")
	}
	return h, nil
}

func finalizedHeader(ctx context.Context, client *rpc.Client) (Header, error) {
	var chain hexutil.Uint64
	if err := client.CallContext(ctx, &chain, "eth_chainId"); err != nil {
		return Header{}, err
	}
	if chain != 1 {
		return Header{}, errors.New("expected Ethereum mainnet")
	}
	var tip Header
	if err := client.CallContext(ctx, &tip, "eth_getHeaderByNumber", "finalized"); err != nil {
		return Header{}, err
	}
	if tip.Number < launchHeight || tip.Hash == (common.Hash{}) || tip.StateRoot == (common.Hash{}) {
		return Header{}, errors.New("unavailable finalized header")
	}
	anchor, err := getHeader(ctx, client, uint64(tip.Number))
	if err != nil {
		return Header{}, err
	}
	if anchor != tip {
		return Header{}, errors.New("finalized header conflict")
	}
	return tip, nil
}

// Advance polls trusted mainnet RPC once and processes at most limit consecutive
// heights. The return value is the last durable checkpoint, or zero before launch.
func Advance(ctx context.Context, db kv.RwDB, client *rpc.Client, limit uint64) (uint64, error) {
	return advance(ctx, db, client, limit, noRepair)
}

// CatchUp is an offline operation with exclusive archive ownership. It
// backfills missing candidates only when a finalized successor is available.
// Invalid candidates and damaged records remain errors.
func CatchUp(ctx context.Context, db kv.RwDB, client *rpc.Client, limit uint64) (uint64, error) {
	if limit == 0 || limit > 4096 {
		return 0, errors.New("catch-up limit must be 1 to 4096")
	}
	return advance(ctx, db, client, limit, offlineRepair)
}

type repairMode uint8

const (
	noRepair repairMode = iota
	offlineRepair
	liveRepair
)

// RepairTail fills a small gap for the sole live publisher. Enqueue can
// continue while local history is read. A newly arrived canonical capture
// takes precedence on the next poll, including its usual validation.
func RepairTail(ctx context.Context, db kv.RwDB, client *rpc.Client, limit uint64) (uint64, error) {
	if limit == 0 || limit > 8 {
		return 0, errors.New("live repair limit must be 1 to 8")
	}
	return advance(ctx, db, client, limit, liveRepair)
}

func advance(ctx context.Context, db kv.RwDB, client *rpc.Client, limit uint64, repair repairMode) (uint64, error) {
	if limit == 0 {
		return 0, errors.New("positive advance limit required")
	}
	var last Header
	var n uint64
	var cursor scan
	if err := db.View(ctx, func(tx kv.Tx) error {
		var err error
		last, err = checkpoint(tx)
		if err != nil {
			return err
		}
		n = uint64(last.Number)
		if last.Number != 0 {
			if _, err = checkedRecord(tx, last); err != nil {
				return err
			}
		}
		cursor, err = readScan(tx)
		if err != nil {
			return err
		}
		if repair == liveRepair && n == 0 {
			return errors.New("live repair requires a checkpoint")
		}
		if repair != noRepair && cursor.Last.Number != 0 {
			return errors.New("finish archive scan before catch-up")
		}
		return nil
	}); err != nil {
		return n, err
	}
	tip, err := finalizedHeader(ctx, client)
	if err != nil {
		return n, err
	}
	path, err := finalityPath(ctx, client, last, tip)
	if err != nil {
		return n, err
	}
	// A fully checked path can supersede a partial scan only if it
	// confirms both the verified cursor and its pinned finalized anchor.
	if cursor.Last.Number != 0 {
		if cursor.Last.Number <= last.Number || cursor.Tip.Number > tip.Number {
			return n, errors.New("archive scan finality regressed")
		}
		for _, pin := range []Header{cursor.Last, cursor.Tip} {
			offset := uint64(tip.Number - pin.Number)
			if offset >= uint64(len(path)) || path[offset] != pin {
				return n, errors.New("archive scan header conflict")
			}
		}
	}
	for i := len(path) - 1; i >= 0 && limit > 0; i-- {
		h := path[i]
		promoteErr := promote(ctx, db, last, h, cursor)
		// The path is in reverse order. Never fetch inventory beyond finality.
		if repair != noRepair && i > 0 && errors.Is(promoteErr, ErrCaptureGap) {
			var publish func(kv.RwTx) error
			if repair == liveRepair {
				// No sibling may observe the repaired height before publication.
				publish = func(tx kv.RwTx) error {
					found, err := tx.Has(pending, candidateKey(h))
					if err != nil {
						return err
					}
					if found {
						return ErrCaptureGap
					}
					return publishHeight(tx, last, h, cursor)
				}
			}
			if err := captureHeader(ctx, client, db, h, false, &path[i-1], publish); err != nil {
				return n, fmt.Errorf("backfill height %d: %w", h.Number, err)
			}
			promoteErr = nil
			if publish == nil {
				promoteErr = promote(ctx, db, last, h, cursor)
			}
		}
		if promoteErr != nil {
			return n, fmt.Errorf("height %d: %w", h.Number, promoteErr)
		}
		cursor = scan{}
		last, n = h, uint64(h.Number)
		limit--
	}
	return n, nil
}

func finalityPath(ctx context.Context, client *rpc.Client, last, tip Header) ([]Header, error) {
	n := uint64(last.Number)
	if tip.Number < last.Number {
		return nil, errors.New("finality regressed")
	}
	if n != 0 {
		current, lookupErr := getHeader(ctx, client, n)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if current != last || (tip.Number == last.Number && tip != last) {
			return nil, errors.New("finalized checkpoint conflict")
		}
	}
	// Validate the full link to finality before publishing even one height.
	// Limit the RPC work when a fresh archive needs historical backfill.
	next := max(n+1, uint64(launchHeight))
	if uint64(tip.Number)-max(n, uint64(launchHeight-1)) > 4096 {
		return nil, errors.New("finality gap exceeds 4096 blocks, backfill required")
	}
	parent := tip.ParentHash
	path := []Header{tip}
	for height := uint64(tip.Number); height > next; height-- {
		h, lookupErr := getHeader(ctx, client, height-1)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if h.Hash != parent {
			return nil, fmt.Errorf("canonical header conflict at %d", height-1)
		}
		path = append(path, h)
		parent = h.ParentHash
	}
	if n == uint64(tip.Number) {
		return nil, nil
	}
	if parent == (common.Hash{}) {
		return nil, fmt.Errorf("missing parent at %d", next)
	}
	if n != 0 && parent != last.Hash {
		return nil, errors.New("canonical parent conflict")
	}
	return path, nil
}

func promote(ctx context.Context, db kv.RwDB, last, h Header, cursor scan) error {
	n := uint64(h.Number)
	var queued candidate
	var saved bool
	if err := db.View(ctx, func(tx kv.Tx) error {
		r, err := load(tx, n)
		if err != nil {
			return err
		}
		if r != nil {
			if r.Header != h {
				return errors.New("archived header conflict")
			}
			saved = true
			return nil
		}
		queued, err = readCandidate(tx, h)
		return err
	}); err != nil {
		return err
	}
	// A crash after ingestion leaves a valid height. A retry takes the saved
	// branch above and completes cleanup without requiring another capture.
	if saved {
		if _, err := Prove(ctx, db, n, nil); err != nil {
			return err
		}
	} else {
		if err := IngestFinalized(ctx, db, h, queued.Header, &queued.Proof, queued.Words); err != nil {
			return err
		}
	}
	return db.Update(ctx, func(tx kv.RwTx) error { return publishHeight(tx, last, h, cursor) })
}

func publishHeight(tx kv.RwTx, last, h Header, cursor scan) error {
	n := uint64(h.Number)
	current, err := checkpoint(tx)
	if err != nil {
		return err
	}
	if current != last {
		return errors.New("archive checkpoint changed")
	}
	active, err := readScan(tx)
	if err != nil {
		return err
	}
	if active != cursor {
		return errors.New("archive scan changed during advancement")
	}
	if last.Number != 0 {
		if _, err = checkedRecord(tx, last); err != nil {
			return err
		}
	}
	// A proof reader can quarantine a version between ingestion and cleanup.
	r, err := load(tx, n)
	if err != nil {
		return err
	}
	if r == nil || r.Header != h {
		return errors.New("missing or conflicting archived height")
	}
	if inventoryErr := checkInventory(tx, r); inventoryErr != nil {
		return inventoryErr
	}
	if deleteErr := tx.Delete(progress, bootstrapKey); deleteErr != nil {
		return deleteErr
	}
	it, err := tx.Prefix(pending, dbutils.EncodeBlockNumber(n))
	if err != nil {
		return err
	}
	var keys [][]byte
	for it.HasNext() {
		key, _, nextErr := it.Next()
		if nextErr != nil {
			it.Close()
			return nextErr
		}
		keys = append(keys, bytes.Clone(key))
	}
	it.Close()
	for _, key := range keys {
		if deleteErr := tx.Delete(pending, key); deleteErr != nil {
			return deleteErr
		}
	}
	data, err := json.Marshal(h)
	if err != nil {
		return err
	}
	return tx.Put(progress, []byte("finalized"), data)
}

func checkInventory(tx kv.Tx, r *record) error {
	healthy, err := knownVersion(tx, r.Proof.StorageHash)
	if err != nil {
		return err
	}
	if !healthy {
		return errors.New("missing storage inventory")
	}
	_, err = nodeReader(tx)(r.Proof.StorageHash[:])
	return err
}

func readCandidate(tx kv.Tx, h Header) (candidate, error) {
	var queued candidate
	data, err := tx.GetOne(pending, candidateKey(h))
	if err != nil {
		return queued, err
	}
	if data == nil {
		return queued, ErrCaptureGap
	}
	err = json.Unmarshal(data, &queued)
	return queued, err
}
