# Fixed history for VerusBridgeKeeper

This fork adds `--prune.from=H`. H is the **first block to keep**, in positive decimal form. The cutoff stays at H as the chain grows. Without the flag, existing presets and distance flags retain their meanings.

## Choosing the height

The example keeps mainnet history from 18,000,000. This gives 272,986 extra blocks before the keeper's proof-root threshold of 18,272,986. Check the earliest export end you might have to replay before choosing H. An earlier requirement calls for a lower H. Rotated logs cannot establish that requirement.

**This is a one-way change for an existing archive.** The first start writes fork-specific pruning metadata and can retire files immediately. Older upstream clients cannot read the new policy. A restart must use the same height. To change it or return to upstream, restore a matching pre-change backup or sync a separate data directory. A fixed floor cannot recover history previously removed by a rolling window.

## Test before adopting

Use this fork's build requirements. From the checkout root run

```sh
GOEXPERIMENT=jsonv2 go test -short ./db/kv/prune ./node/cli ./db/snapshotsync ./execution/stagedsync ./rpc/jsonrpc
make erigon
./build/bin/erigon --help | grep -F -- '--prune.from'
```

Use a separate test directory and isolated ports. Never open a live data directory with two processes. This development branch can have database migrations beyond the pruning change. Keep the existing node available until the test node passes the checks below.

Replace the rolling commitment distance in the launcher with this set of pruning flags. Keep network and RPC options separate.

```text
--prune.mode=archive \
--prune.include-commitment-history \
--prune.from=18000000 \
--prune.include-receipts \
--prune.receipts.distance=262144
```

The archive preset supplies the starting configuration. The fixed floor overrides state, commitment and block retention together. Omit `--prune.distance`, `--prune.distance.blocks` and `--prune.commitment-history.distance`. An existing database must have archive state and all blocks, with commitment history already enabled. Receipt caching keeps its original enablement. Its distance can still change independently. Without a separate receipt distance, the cache follows state history. A new data directory can use `--prune.include-receipts=false` without a receipt distance to save space at the cost of slower receipt and log queries.

## What is trimmed

* The existing downloader and retirement stages skip or retire eligible transaction segments, historical state and commitment files, and associated indexes before H. This includes old log and trace indexes. They keep files spanning H. Each stage waits until its head is at least 262,144 blocks past H before applying the fixed cutoff.
* Headers, bodies, current state domains, live chain data, the transaction pool and Caplin keep their existing handling. Do not delete databases or snapshot files by hand.
* Data from H onward grows indefinitely. Monitor free space separately.

## Verify after synchronization and again after restart

1. Check `erigon seg du --datadir=PATH -v` for the fixed height and receipt distance. Compare filesystem usage after readers release retired files.
2. Inspect `eth_capabilities`. State, state proofs, blocks and transactions must be enabled and reach H. A later floor indicates unavailable data. The fixed policy has no rolling deletion strategy. The existing Zabbix check should return status 0 and remaining −1 when the target is covered. A missing target still raises an alert.
3. Compare `eth_getBlockByNumber`, transaction lookup and `eth_getProof` at H and at 18,272,986 against the original node. Verify the expected pruning error for historical state at H−1. Check a recent block as well.
4. From the keeper host, verify new headers, a nonempty uncached export proof and proof-root validation. Confirm that Zabbix receives fresh data and sends alerts.
