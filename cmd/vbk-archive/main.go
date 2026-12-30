package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/erigontech/erigon/common"
	"github.com/erigontech/erigon/common/log/v3"
	"github.com/erigontech/erigon/internal/vbkarchive"
	"github.com/erigontech/erigon/rpc"
)

func run(ctx context.Context) error {
	path := flag.String("db", "", "parent directory for vbk-mainnet-v1")
	url := flag.String("rpc", "http://127.0.0.1:8545", "trusted Erigon HTTP endpoint")
	incremental := flag.Bool("incremental", false, "trace adjacent delegator storage changes during backfill")
	timeout := flag.Duration("timeout", 2*time.Minute, "deadline per sync batch or total for measure, catch-up, health, lookup, recovery-status or shadow")
	reserve := flag.Uint64("reserve-gib", 16, "minimum available GiB before each sync batch")
	pause := flag.Duration("batch-pause", time.Second, "delay between sync batches")
	retries := flag.Int("sync-retries", 5, "transient source retries per sync batch within its deadline (0-5)")
	flag.Parse()
	if flag.Arg(0) == "live-shadow" {
		if *path != "" {
			return errors.New("live-shadow uses RPC only, omit -db")
		}
		return liveShadow(ctx, *url, flag.Args()[1:], *timeout, os.Stdout)
	}
	if *path == "" || flag.NArg() == 0 {
		return errors.New("usage: vbk-archive [-rpc URL] live-shadow PORT (checkpoint|HEIGHT) [0xWORD ...] or vbk-archive -db DIR [-rpc URL] [-incremental] sync LIMIT [BATCHES] | stats | recovery-status | health MAX_LAG | lookup HEIGHT [0xWORD ...] | shadow FIRST LAST [0xWORD ...] | bootstrap LIMIT | recover LIMIT | catch-up LIMIT | advance LIMIT | backfill FIRST LAST | measure FIRST LAST | proof HEIGHT [0xWORD ...]")
	}
	if flag.Arg(0) == "sync" {
		return syncArchive(ctx, *path, *url, flag.Args()[1:], syncOptions{
			timeout: *timeout, pause: *pause, reserve: *reserve, incremental: *incremental, retries: *retries,
		}, os.Stdout)
	}
	if flag.Arg(0) == "measure" {
		return measure(ctx, *path, *url, flag.Args()[1:], *timeout, *incremental, os.Stdout)
	}
	if flag.Arg(0) == "catch-up" {
		return catchUp(ctx, *path, *url, flag.Args()[1:], *timeout, os.Stderr)
	}
	if flag.Arg(0) == "recovery-status" || flag.Arg(0) == "lookup" || flag.Arg(0) == "health" || flag.Arg(0) == "shadow" {
		if *timeout <= 0 {
			return errors.New("expected positive monitor timeout")
		}
		checkCtx, cancel := context.WithTimeout(ctx, *timeout)
		defer cancel()
		return monitor(checkCtx, *path, *url, flag.Args(), os.Stdout)
	}
	db, err := vbkarchive.Open(ctx, *path)
	if err != nil {
		return err
	}
	defer db.Close()
	if flag.Arg(0) == "stats" {
		if flag.NArg() != 1 {
			return errors.New("stats takes no arguments")
		}
		stats, err := vbkarchive.Stats(ctx, db)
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
	case "advance", "bootstrap", "recover":
		if flag.NArg() != 2 {
			return errors.New("expected maximum number of heights")
		}
		client, dialErr := rpc.DialHTTP(*url, log.New())
		if dialErr != nil {
			return dialErr
		}
		defer client.Close()
		if flag.Arg(0) != "advance" {
			scan := vbkarchive.Bootstrap
			if flag.Arg(0) == "recover" {
				scan = vbkarchive.Recover
			}
			status, scanErr := scan(ctx, db, client, n)
			if scanErr != nil {
				return scanErr
			}
			return json.NewEncoder(os.Stdout).Encode(status)
		}
		last, advanceErr := vbkarchive.Advance(ctx, db, client, n)
		fmt.Fprintf(os.Stderr, "archive checkpoint %d\n", last)
		return advanceErr
	case "backfill":
		if flag.NArg() != 3 {
			return errors.New("expected first and last block")
		}
		end, err := strconv.ParseUint(flag.Arg(2), 10, 64)
		if err != nil {
			return err
		}
		return vbkarchive.Backfill(ctx, db, *url, n, end, *incremental)
	case "proof":
		keys, parseErr := parseKeys(flag.Args()[2:])
		if parseErr != nil {
			return parseErr
		}
		p, err := vbkarchive.Prove(ctx, db, n, keys)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(p)
	default:
		return errors.New("expected stats, recovery-status, health, lookup, shadow, bootstrap, recover, catch-up, advance, backfill, measure or proof")
	}
}

func measure(ctx context.Context, path, url string, args []string, timeout time.Duration, incremental bool, output io.Writer) error {
	if len(args) != 2 || timeout <= 0 {
		return errors.New("expected measure FIRST LAST and positive timeout")
	}
	first, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil {
		return err
	}
	last, err := strconv.ParseUint(args[1], 10, 64)
	if err != nil {
		return err
	}
	if err := vbkarchive.ValidateMeasurement(first, last); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	db, err := vbkarchive.OpenExclusive(ctx, path)
	if err != nil {
		return err
	}
	defer db.Close()
	report, err := vbkarchive.Measure(ctx, db, url, first, last, incremental)
	return errors.Join(err, json.NewEncoder(output).Encode(report))
}

func catchUp(ctx context.Context, path, url string, args []string, timeout time.Duration, output io.Writer) error {
	if len(args) != 1 || timeout <= 0 {
		return errors.New("expected catch-up LIMIT and positive timeout")
	}
	limit, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil || limit == 0 || limit > 4096 {
		return errors.New("catch-up limit must be 1 to 4096")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	client, err := rpc.DialHTTP(url, log.New())
	if err != nil {
		return err
	}
	defer client.Close()
	db, err := vbkarchive.OpenExclusive(ctx, path)
	if err != nil {
		return fmt.Errorf("open archive exclusively: %w", err)
	}
	defer db.Close()
	last, err := vbkarchive.CatchUp(ctx, db, client, limit)
	if err != nil {
		return fmt.Errorf("catch-up stopped, check recovery-status: %w", err)
	}
	_, err = fmt.Fprintf(output, "archive checkpoint %d\n", last)
	return err
}

func parseKeys(args []string) ([]common.Hash, error) {
	keys := make([]common.Hash, len(args))
	for i, arg := range args {
		if err := keys[i].UnmarshalText([]byte(arg)); err != nil {
			return nil, err
		}
	}
	return keys, nil
}

func monitor(ctx context.Context, path, url string, args []string, output io.Writer) error {
	if len(args) > 0 && args[0] == "recovery-status" {
		if len(args) != 1 {
			return errors.New("recovery-status takes no arguments")
		}
		db, err := vbkarchive.OpenReadOnly(ctx, path)
		if err != nil {
			return err
		}
		defer db.Close()
		status, err := vbkarchive.InspectRecovery(ctx, db)
		if err != nil {
			return err
		}
		return json.NewEncoder(output).Encode(status)
	}
	if len(args) < 2 || (args[0] == "health" && len(args) != 2) || (args[0] == "shadow" && len(args) < 3) {
		return errors.New("expected health MAX_LAG, lookup HEIGHT [0xWORD ...] or shadow FIRST LAST [0xWORD ...]")
	}
	n, err := strconv.ParseUint(args[1], 10, 64)
	if err != nil {
		return err
	}
	var lookupKeys []common.Hash
	if args[0] == "lookup" {
		if err := vbkarchive.ValidateLookup(n, len(args)-2); err != nil {
			return err
		}
		lookupKeys, err = parseKeys(args[2:])
		if err != nil {
			return err
		}
	}
	db, err := vbkarchive.OpenReadOnly(ctx, path)
	if err != nil {
		return err
	}
	defer db.Close()
	client, err := rpc.DialHTTP(url, log.New())
	if err != nil {
		return err
	}
	defer client.Close()
	if args[0] == "lookup" {
		proof, local, lookupErr := vbkarchive.LookupWithFallback(ctx, db, client, n, lookupKeys)
		if lookupErr != nil {
			return lookupErr
		}
		source := "rpc"
		if local {
			source = "archive"
		}
		fmt.Fprintln(os.Stderr, "proof source", source)
		return json.NewEncoder(output).Encode(proof)
	}
	if args[0] == "health" {
		status, healthErr := vbkarchive.Health(ctx, db, client, n)
		if healthErr != nil {
			return healthErr
		}
		return json.NewEncoder(output).Encode(status)
	}
	end, err := strconv.ParseUint(args[2], 10, 64)
	if err != nil {
		return err
	}
	keys, err := parseKeys(args[3:])
	if err != nil {
		return err
	}
	if compareErr := vbkarchive.Shadow(ctx, db, client, n, end, keys); compareErr != nil {
		return compareErr
	}
	return json.NewEncoder(output).Encode(map[string]uint64{"first": n, "last": end, "accounts": end - n + 1, "slots": (end - n + 1) * uint64(len(keys))})
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func liveShadow(ctx context.Context, url string, args []string, timeout time.Duration, out io.Writer) error {
	if len(args) < 2 || len(args) > 66 || timeout <= 0 {
		return errors.New("expected live-shadow PORT (checkpoint|HEIGHT) [0xWORD ...] and positive timeout")
	}
	port, err := strconv.ParseUint(args[0], 10, 16)
	if err != nil || port == 0 {
		return errors.New("expected private loopback port 1 to 65535")
	}
	var n uint64
	if args[1] != "checkpoint" {
		n, err = strconv.ParseUint(args[1], 10, 64)
		if err != nil || vbkarchive.ValidateLookup(n, len(args)-2) != nil {
			return errors.New("expected checkpoint or deployed height")
		}
	}
	keys, err := parseKeys(args[2:])
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	hc := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	ref, err := rpc.DialHTTPWithClient(url, hc, log.New())
	if err != nil {
		return err
	}
	defer ref.Close()
	private, err := rpc.DialHTTPWithClient(fmt.Sprintf("http://127.0.0.1:%d", port), hc, log.New())
	if err != nil {
		return err
	}
	defer private.Close()
	result, err := vbkarchive.LiveShadow(ctx, ref, private, n, keys)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(result)
}
