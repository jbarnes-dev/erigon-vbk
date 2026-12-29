# Historical backfill performance and sizing

On 2026-12-28, four historical windows on a single worker averaged **18.32 new heights/s**. At that rate, ingestion from deployment through the sampled finalized predecessor would take **5.34 days** and add approximately **30.74 GiB of live MDBX pages**. The measurements support a longer incremental pilot. Keep current proof history in place throughout validation.

## What we measured

A Go 1.27.4 client on vibe1 queried a trusted mainnet Erigon endpoint on the LAN. The RPCs were read-only. Every write went to a disposable archive. The initial finalized height was 26,733,514. Backfill requires a finalized successor, leaving 8,460,527 eligible heights from 18,272,987 through 26,733,513 inclusive. The projection holds that target fixed.

We divided this interval into four equal parts. Near each midpoint, a fresh archive first ingested one height to establish the inventory. Two adjacent incremental calls added 256 and 512 heights. The projection pools the eight extensions and excludes all four seeds. These contiguous windows cover about 0.036% of eligible heights. Storage changed just four times. The measured spread describes these windows only.

| New heights | Seconds | Heights/s | New storage roots | Logical bytes/height | Live page bytes/height |
|---|---:|---:|---:|---:|---:|
| 19,330,553–19,331,320 | 40.05 | 19.18 | 0 | 2,219 | 3,819 |
| 21,445,685–21,446,452 | 42.93 | 17.89 | 2 | 2,280 | 3,899 |
| 23,560,817–23,561,584 | 45.08 | 17.04 | 2 | 2,299 | 3,808 |
| 25,675,949–25,676,716 | 39.61 | 19.39 | 0 | 2,295 | 4,080 |
| **3,072 pooled** | **167.66** | **18.32** | **4** | **2,273** | **3,901** |

[The sample CSV](vbk-backfill-samples.csv) records the measurements. Sum the `q0` through `q3` rows ending in `inc` and `ext`, then multiply each total by 8,460,527 / 3,072. Elapsed time is the sum of timed calls. Throughput uses total new heights divided by total time.

| Quantity | Observed | Projected |
|---|---:|---:|
| Ingestion wall time | 167.664 s | 5.34 days |
| RPC requests | 9,248 | 25.47 million |
| Decoded response bodies | 36,206,555 bytes | 92.87 GiB |
| Keys and values | 6,983,308 bytes | 17.91 GiB |
| Live table pages | 11,984,896 bytes | 30.74 GiB |

Using each window separately gives 5.05–5.75 days and 30.01–32.15 GiB. If sustained ingestion slows to half speed, allow 10.69 days. If page growth per height doubles, the same interval needs 61.48 GiB of live pages. These are sensitivity checks. Large databases, other workloads, network latency, history churn, deletions, outages and retries can move the results beyond either scenario.

### What the disk estimate means

Logical bytes count the table values plus 8 bytes per Heights key and 32 per Nodes or Versions key. Live pages include the corresponding leaf, branch and overflow pages. Both measures exclude free pages, metadata, other tables, logs, temporary files, the source database and backup copies. The `file_bytes` and `allocated_bytes` columns are separate Linux file measurements of `mdbx.dat` after close. They are absolute sizes. Do not sum them across calls. The four files stayed at 16 or 32 MiB during their extensions, even as live pages grew. Short-run file allocation is a poor growth estimator.

The previously reported 2.4 TB of commitment history serves more accounts than this delegator archive. If all 2.4 decimal TB were replaceable, subtracting 30.74 GiB would leave roughly 2.37 TB of theoretical savings before overhead. Actual removable history depends on RPC consumers, Erigon retention requirements and rollback capacity. **No disk space was reclaimed on the source.** Budget room for both databases until a full parallel run verifies coverage.

### RPC load and publication

The pooled runs averaged 55.2 serial RPC calls/s. Client-observed HTTP time was 161.53 s, or 96.3% of elapsed time. The 3,072 account proofs took 141.54 s (46.1 ms each). The 6,160 header requests took 16.19 s. Four block traces took 3.40 s plus 0.38 s for transaction lists. Each call to `measure` also checks chain identity once. An additional 10 ms per account proof alone adds roughly one day. The experiment measured neither server CPU nor disk utilization. Check node health and sync lag during a longer pilot before increasing throughput.

Publication is separate. A 65-height launch scan took 0.134 s including command startup and left the archive checkpoint at zero, with verification through 18,273,051 against a pinned target of 26,733,544. A full scan needs approximately one more numbered header per height. At the sampled 2.63 ms/header that alone suggests another 6.2 hours, before local verification and scan commits. The pilot did not publish a full checkpoint. The estimates also exclude catching up to a moving head, proof comparisons and rollout.

## Comparing inventory and incremental updates

A separate interval, 24,575,358–24,575,485, deliberately starts at a known change. Each run used its own one-height seed at 24,575,357. Each added 128 heights, three roots, 551 nodes and 354,233 logical bytes. Seeds took 4.87–6.08 s separately.

| Inventory builder | Backfill mode | Seconds | Calls | Response bytes | Inventory pages | Traces |
|---|---|---:|---:|---:|---:|---:|
| Per-slot proofs | Full | 21.06 | 627 | 55,478,350 | 237 | 0 |
| Per-slot proofs | Incremental | 9.68 | 393 | 3,225,648 | 0 | 3 |
| Single traversal | Full | 19.38 | 627 | 55,478,338 | 237 | 0 |
| Single traversal | Incremental | 10.52 | 393 | 3,225,636 | 0 | 3 |

With the current traversal, incremental ingestion was 1.84 times as fast and received about 94% fewer response bytes. These sequential runs can differ in cache state and node load. Repeating the active window's incremental rate across the entire span would imply 8.05 days. The four-window projection excludes this deliberately busy case.

The inventory builder now walks the expanded trie once and retains the root and hashed nodes. Tests compare the actual hash-to-encoding maps with the previous per-slot method, including embedded children. On 80,000 synthetic entries the median of three single iterations dropped from 1.00 s to 0.37 s, and allocations fell from 281.5 MB to 85.5 MB per iteration. These are local benchmark results. Network delays can dominate total inventory time. The recent seed at 26,732,000 used 84 pages out of the 128-page limit. A missing predecessor or net deletion requires inventory. A failed trace or root mismatch stops ingestion. Investigate the source and retry with inventory once it is trusted.

The CSV uses `mid` and `paired` for the first comparison, `opti` and `opt` for the current traversal comparison. The quarter-window seeds and first 256 heights used the original builder. The 512-height extensions used the new builder. None of the eight timed extensions fetched an inventory. Launch, early Keeper exports and a recent window provide additional checks outside the projection.

## Restart and proof checks

A one-second deadline on 24,575,486–24,575,549 interrupted the request at 24,575,505 after 19 completed heights. Reopening showed 148 heights compared with 129 before. Repeating the same 64-height interval fetched 45 account proofs, completing in 2.41 s. The next replay took 0.085 s, added no records and requested no account proofs. The CSV includes the completed resume and replay rows. The interrupted call had no final statistics and is excluded.

Read-only shadow comparisons against the source matched 344 account and 1,032 storage proofs, counting both modes on the same 128-height interval. They covered the resumed 64 heights, launch, an export boundary, recent history and both ends of the four windows. The three keys were slot 5, slot 999 and an export mapping key from the Keeper fixture. This establishes agreement only at sampled heights.

## Repeat a bounded measurement

Use the [pilot build instructions](vbk-archive.md). Set `VBK_RPC` to a trusted direct Erigon HTTP endpoint. This command writes actual historical records. Use a fresh, exclusive archive per mode and keep normal intake stopped. No production data directory is needed.

```bash
set -euo pipefail
bin=./build/bin/vbk-archive
for mode in inventory incremental; do
    dir=$(mktemp -d "$HOME/vbk-measure.XXXXXXXX")
    echo "$mode $dir"
    args=(-db "$dir" -rpc "$VBK_RPC" -timeout 6m)
    "$bin" "${args[@]}" measure 24575357 24575357 > "$dir/seed.json"
    flags=()
    if [[ $mode == incremental ]]; then flags=(-incremental); fi
    "$bin" "${args[@]}" "${flags[@]}" measure 24575358 24575485 > "$dir/extension.json"
    stat -c '%s %b %B' "$dir/vbk-mainnet-v1/mdbx.dat"
    "$bin" "${args[@]}" shadow 24575358 24575485 \
        "$(printf '0x%064x' 5)" "$(printf '0x%064x' 999)" \
        0x642a1098edf9313f44ed951c8179b375c1005f10c6dd407564f5555a8719ed09
done
go test -run '^$' -bench '^BenchmarkInventory$' -benchtime=1x -count=3 ./internal/vbkarchive
```

- `measure FIRST LAST` accepts 1–512 inclusive deployed heights and requires a finalized successor. It uses a two-minute default total deadline and a 30-second HTTP request timeout. Redirects are rejected. Pass flags before the command.
- The JSON `covered` count includes revalidated heights. Subtract `before.Heights.entries` from `after.Heights.entries` for newly added records. A successful replay may add zero. Exclude `complete: false` from throughput estimates. The command exits nonzero on failure. If cancellation prevents the final scan, `after` is null. Check local stats, then repeat the interval to revalidate saved heights.
- `elapsed_ns` covers backfill including RPC, verification, progress logging and durable writes. Client setup, opening, closing and both full stats scans are outside this interval. Reserve the command for small archives. Each stats scan visits every stored record.
- Method times run from HTTP transport dispatch through response close. `response_bytes` counts body bytes read after any transparent decompression. Headers, request bodies and network framing are excluded. In the CSV, durations are seconds and allocation is the product of the second and third `stat` fields.
