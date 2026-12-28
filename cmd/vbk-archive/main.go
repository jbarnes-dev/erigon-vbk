package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/crypto"
	"github.com/erigontech/erigon/common/hexutil"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/db/kv"
	"github.com/erigontech/erigon/execution/types/accounts"
	"github.com/erigontech/erigon/rpc"
)

type entry struct {
	Key   *common.Hash
	Value common.Hash
}

type storagePage struct {
	Storage map[common.Hash]entry
	NextKey *common.Hash
}

func (page storagePage) add(slots map[common.Hash]common.Hash, cursor common.Hash) error {
	next := page.NextKey
	if page.Storage == nil || len(page.Storage) > 1024 || (next != nil && (next.Cmp(cursor) <= 0 || len(page.Storage) == 0)) {
		return errors.New("invalid storage page")
	}
	for hash, item := range page.Storage {
		k := item.Key
		if k == nil || k.Cmp(cursor) < 0 || (next != nil && k.Cmp(*next) >= 0) || crypto.Keccak256Hash(k[:]) != hash {
			return errors.New("expected Erigon raw slot pagination")
		}
		if _, exists := slots[hash]; exists || item.Value == (common.Hash{}) {
			return errors.New("duplicate or empty slot")
		}
		slots[hash] = item.Value
	}
	return nil
}

func getHeader(ctx context.Context, c *rpc.Client, n uint64) (header, error) {
	var h header
	if err := c.CallContext(ctx, &h, "eth_getHeaderByNumber", hexutil.EncodeUint64(n)); err != nil {
		return h, err
	}
	if uint64(h.Number) != n || h.Hash == (common.Hash{}) || h.StateRoot == (common.Hash{}) {
		return h, fmt.Errorf("missing or wrong header at %d", n)
	}
	return h, nil
}

func inventory(ctx context.Context, c *rpc.Client, h header) (map[common.Hash]common.Hash, error) {
	// Index zero in the successor gives the state before its first user transaction.
	next, err := getHeader(ctx, c, uint64(h.Number)+1)
	if err != nil {
		return nil, err
	}
	if next.ParentHash != h.Hash {
		return nil, errors.New("successor parent mismatch")
	}
	slots := make(map[common.Hash]common.Hash)
	var cursor common.Hash
	for range 128 {
		var page storagePage
		if err := c.CallContext(ctx, &page, "debug_storageRangeAt", next.Hash, 0, delegator, cursor, 1024); err != nil {
			return nil, err
		}
		if err := page.add(slots, cursor); err != nil {
			return nil, err
		}
		if page.NextKey == nil {
			return slots, nil
		}
		cursor = *page.NextKey
	}
	return nil, errors.New("storage exceeds 128 pages")
}

func capture(ctx context.Context, c *rpc.Client, db kv.RwDB, n uint64, incremental bool) error {
	h, err := getHeader(ctx, c, n)
	if err != nil {
		return err
	}
	var old *record
	if err := db.View(ctx, func(tx kv.Tx) error {
		var err error
		old, err = load(tx, n)
		return err
	}); err != nil {
		return err
	}
	if old != nil {
		if old.Header != h {
			return errors.New("stored header differs from source")
		}
		return nil
	}
	var p accounts.AccProofResult
	if err := c.CallContext(ctx, &p, "eth_getProof", delegator, []string{}, hexutil.EncodeUint64(n)); err != nil {
		return err
	}
	if err := checkAccount(h, &p); err != nil {
		return err
	}
	var previous *record
	var known bool
	if err := db.View(ctx, func(tx kv.Tx) error {
		var err error
		known, err = tx.Has(versions, p.StorageHash[:])
		if err == nil && !known && incremental {
			previous, err = load(tx, n-1)
		}
		return err
	}); err != nil {
		return err
	}
	var batch map[common.Hash][]byte
	if previous != nil {
		if previous.Header.Hash != h.ParentHash {
			return errors.New("archived parent mismatch")
		}
		writes, err := traceWrites(ctx, c, h)
		if err != nil {
			return err
		}
		// Removing a leaf can collapse a branch and require an unexpanded sibling.
		if !hasDeletion(writes) {
			batch, err = updateBatch(ctx, db, previous.Proof.StorageHash, p.StorageHash, writes)
			if err != nil {
				return err
			}
			fmt.Fprintf(os.Stderr, "incremental %d slots=%d nodes=%d\n", n, len(writes), len(batch))
		}
	}
	if !known && batch == nil {
		fmt.Fprintf(os.Stderr, "inventory %d\n", n)
		slots, err := inventory(ctx, c, h)
		if err != nil {
			return err
		}
		batch, err = storageNodes(p.StorageHash, slots)
		if err != nil {
			return err
		}
	}
	again, err := getHeader(ctx, c, n)
	if err != nil {
		return err
	}
	if again != h {
		return errors.New("header changed during capture")
	}
	return save(ctx, db, h, p, batch)
}

func backfill(ctx context.Context, db kv.RwDB, url string, start, end uint64, incremental bool) error {
	c, err := rpc.DialHTTP(url, log.New())
	if err != nil {
		return err
	}
	defer c.Close()
	var chain hexutil.Uint64
	if err := c.CallContext(ctx, &chain, "eth_chainId"); err != nil {
		return err
	}
	if chain != 1 {
		return errors.New("expected Ethereum mainnet")
	}
	var finalized header
	if err := c.CallContext(ctx, &finalized, "eth_getHeaderByNumber", "finalized"); err != nil {
		return err
	}
	if start < 18272987 || start > end || end >= uint64(finalized.Number) {
		return errors.New("require deployed delegator and finalized successor")
	}
	for n := start; n <= end; n++ {
		if err := capture(ctx, c, db, n, incremental); err != nil {
			return fmt.Errorf("block %d: %w", n, err)
		}
		fmt.Fprintf(os.Stderr, "covered %d\n", n)
	}
	return nil
}

func run(ctx context.Context) error {
	path := flag.String("db", "", "parent directory for vbk-mainnet-v1")
	url := flag.String("rpc", "http://127.0.0.1:8545", "trusted Erigon HTTP endpoint")
	incremental := flag.Bool("incremental", false, "trace adjacent delegator storage changes during backfill")
	flag.Parse()
	if *path == "" || flag.NArg() == 0 {
		return errors.New("usage: vbk-archive -db DIR [-rpc URL] [-incremental] stats | backfill FIRST LAST | proof HEIGHT [0xWORD ...]")
	}
	db, err := openArchive(ctx, *path)
	if err != nil {
		return err
	}
	defer db.Close()
	if flag.Arg(0) == "stats" {
		if flag.NArg() != 1 {
			return errors.New("stats takes no arguments")
		}
		stats, err := archiveStats(ctx, db)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(stats)
	}
	n, err := strconv.ParseUint(flag.Arg(1), 10, 64)
	if err != nil {
		return err
	}
	switch flag.Arg(0) {
	case "backfill":
		if flag.NArg() != 3 {
			return errors.New("expected first and last block")
		}
		end, err := strconv.ParseUint(flag.Arg(2), 10, 64)
		if err != nil {
			return err
		}
		return backfill(ctx, db, *url, n, end, *incremental)
	case "proof":
		keys := make([]common.Hash, flag.NArg()-2)
		for i, arg := range flag.Args()[2:] {
			if err := keys[i].UnmarshalText([]byte(arg)); err != nil {
				return err
			}
		}
		p, err := prove(ctx, db, n, keys)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(p)
	default:
		return errors.New("expected stats, backfill or proof")
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
