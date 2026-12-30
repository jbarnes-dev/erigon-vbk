# Native BridgeKeeper archive pilot

For the optional embedded node service, see [Live capture and private RPC](#live-capture-and-private-rpc). Earlier stage notes describe the experiments leading to that integration. All capture and private routing remain off by default.

This standalone command reads a trusted Ethereum mainnet Erigon endpoint. It needs eth and debug, retained historical proofs and Erigon raw storage order. Keep the current fixed pruning settings and commitment files. No Erigon restart, signing key, node database access or Keeper change is required.

## Build and check

From the fork root with the v3.9.0 build toolchain, run

```bash
export GOEXPERIMENT=jsonv2
gofmt -l cmd/vbk-archive/*.go internal/vbkarchive/*.go execution/commitment/witness/proof.go
go test -count=1 ./cmd/vbk-archive ./internal/vbkarchive ./execution/commitment/witness
go build -o ./build/bin/vbk-archive ./cmd/vbk-archive
go tool -modfile=golangci-lint.mod golangci-lint run --config .golangci.yml ./cmd/vbk-archive ./internal/vbkarchive ./execution/commitment/witness
go mod tidy -diff
```

The launch fixture comes from the Python SQLite pilot at block 18,272,987. It contains the 64 occupied hashed slot keys and values, the header anchor and reference proofs for slot 5 and absent slot 999. Tests also exercise a synthetic HTTP source, incomplete data, parent conflicts, reopening MDBX, repeated capture and a damaged node.

## Small comparison from a trusted LAN host

Use a fresh local directory outside the node data directory. The command creates vbk-mainnet-v1 under it. Run one writer. Use Bash, curl and jq for this check.

```bash
(
set -euo pipefail
rpc=http://192.168.1.88:8545
dir=$(mktemp -d "$HOME/vbk-pilot.XXXXXXXX")
echo "$dir"
bin=./build/bin/vbk-archive
slot=$(printf '0x%064x' 5)
address=0x71518580f36FeCEFfE0721F06bA4703218cD7F63
"$bin" -db "$dir" -rpc "$rpc" backfill 18272987 18272989
"$bin" -db "$dir" -rpc "$rpc" backfill 18272987 18272989
"$bin" -db "$dir" -rpc "$rpc" backfill 18503939 18503940
for h in 18272987 18272988 18272989 18503939 18503940; do
    "$bin" -db "$dir" proof "$h" "$slot" |
        jq -eS '.address |= ascii_downcase' > "$dir/$h.local"
    body=$(printf '{"jsonrpc":"2.0","id":1,"method":"eth_getProof","params":["%s",["%s"],"0x%x"]}' "$address" "$slot" "$h")
    curl -fsS --max-time 30 "$rpc" -H 'Content-Type: application/json' --data "$body" |
        jq -eS '(.result // error(.error.message)) | .address |= ascii_downcase' > "$dir/$h.source"
    diff -u "$dir/$h.source" "$dir/$h.local"
    jq -r --arg h "$h" '[$h, .storageProof[0].value] | @tsv' "$dir/$h.local"
done
)
```

Expect no differences and values 0x1, 0x6, 0x6, 0x8, 0x9. These are registry lengths across launch and USDC onboarding. The proof command needs only local files. It accepts zero or more full 32-byte hexadecimal storage keys after the decimal height.

## Coverage and cost

* The target is the mainnet delegator 0x71518580f36FeCEFfE0721F06bA4703218cD7F63. Complete delegator storage includes new mappings without flags. Direct token accounts and vaults need independent coverage if Keeper requests those proofs.
* Backfill uses an inclusive interval and requires a finalized successor. It trusts the source for canonical headers and finality. A known height is skipped after checking the source header, account proof, storage marker and storage root node. A changed header or inconsistent neighbor stops capture. No automated unwind.
* A new height requires an account proof against the state root. Each unseen storage root requires a complete debug_storageRangeAt scan at the successor's transaction index zero, up to 128 pages of 1,024 slots. The local trie must match the authenticated storage root. This is an expensive pilot. Avoid a chain-wide run.
* Each height commits its header, account fields, new root marker and shared hash-keyed nodes in one durable MDBX transaction. The offline reader trusts local header anchors, checks node hashes and verifies the reconstructed proofs. Missing heights fail. There is no background ingestion, RPC service or pruning integration.

## Measure the pilot

See [historical backfill measurements and sizing](vbk-backfill-sizing.md) for the bounded `measure FIRST LAST` command, reproducible comparisons and the limits of the full-history projection. It writes to an exclusively owned disposable archive and reports timing and HTTP costs. Use `stats` separately for an existing pilot.

Run `./build/bin/vbk-archive -db "$dir" stats | jq` with the same directory used for backfill. This offline command scans every record in one read transaction. Reserve it for small pilots. Compare with `du -B1 "$dir/vbk-mainnet-v1"` for filesystem allocation.

* `entries` counts records per table. Heights are captured blocks, Versions are distinct storage roots, and Nodes are shared account and storage trie nodes.
* `value_bytes` sums values only. For Nodes this is the encoded proof data without the 32-byte hash keys.
* `page_bytes` counts live MDBX leaf, branch and overflow pages per table. It includes keys and page slack. Free space and database metadata are outside this total.

For only the five heights above, the Python reference predicts 5 Heights, 4 Versions and 6,493 Nodes with 501,879 node value bytes. Repeat the launch backfill and check that counts and value bytes stay constant. The pilot uses 16 MiB growth increments. Previously allocated space may remain in an existing database.

## Experimental incremental backfill

Run the following from the fork root with a trusted Erigon endpoint in VBK_RPC. This uses a new pilot database and leaves the original archive unchanged.

```bash
dir=$(mktemp -d "$HOME/vbk-incremental.XXXXXXXX")
echo "$dir"
./build/bin/vbk-archive -db "$dir" -rpc "$VBK_RPC" -incremental backfill 24575357 24575358
./build/bin/vbk-archive -db "$dir" stats
```

The first height uses a storage inventory. The second should report 11 net writes and 50 new storage nodes. Expect 111095 unique account and storage nodes with 8110152 encoded bytes across both heights.

The default backfill still scans each new root. With -incremental, an unknown root and an archived parent trigger eth_getBlockByHash and debug_traceBlockByHash with prestateTracer in diff mode. This replays the entire block. The command checks transaction order, merges repeated writes and loads the prior paths for changed keys from MDBX. Both storage roots must match. New nodes and the height commit together. Existing roots need no trace. Missing predecessors and net deletions use full inventory, since removing a leaf may require resolving a sibling. Trace errors and root mismatches stop before committing the affected height. Repeating without -incremental uses the original inventory path.

The command still needs historical account proofs. Keep Erigon commitment history enabled. Capturing changes during execution and handling unwinds are separate work.

## Stage 2C.1 account capture experiment

`SharedDomainsCommitmentContext.CaptureAccountProof` takes the execution transaction, expected block number, expected state root and an existing address. It reads the saved commitment marker from the same domain view, including in-memory branch writes. A separate sequential witness reader uses the execution reader's pinned view when supplied. The result contains the account fields and owned path bytes suitable for verification after execution moves on. It does not include storage paths.

Call synchronously on a stable domain view after saving the block commitment and applying its pending branch updates. The caller must still have the matching block's state reader. A missing account, pending branches, stale height, incorrect root or invalid proof returns an error. The helper neither flushes the executor nor selects the canonical block. A proof for an accepted state root alone does not establish finality.

Run the offline integration checks with Go 1.27.4 or the fork's compatible build toolchain.

```bash
export GOEXPERIMENT=jsonv2
go test -count=1 -v -run '^TestCaptureAccountProof' ./db/state/execctx ./rpc/jsonrpc
```

The batch test exercises a contract, an unrelated account update and a storage update before the domain batch is persisted. The RPC test disables historical proof access on a local test chain and compares the captured result with the latest account proof. Both tests cover legacy and v3 commitment. No live endpoint, archive path, node flag or service restart is required.

This experiment adds no automatic execution hook. Parallel execution can dispatch later writes before the current commitment completes. The integration must retain the correct block view until capture finishes, handle deferred branches using the executor's own changeset routing, and reject intermediate roots. Historical backfill still needs its original proof source. Keep production commitment history enabled.

## Stage 2C.2 pinned reads and capture cost

The staged sync test saves block 1, advances the plain account nonce for block 2 and reads block 1 through the calculator's asOfStateReader and version map. It checks that the two views differ and the complete captured proof still matches the original. This simulates the ordering deterministically. It does not exercise concurrent scheduling or unwind.

```bash
export GOEXPERIMENT=jsonv2
go test -count=1 -v -run '^TestCaptureAccountProof' ./db/state/execctx ./execution/stagedsync ./rpc/jsonrpc
go test -run '^$' -bench '^BenchmarkCaptureAccountProof$' -benchmem -benchtime=2s -count=3 ./rpc/jsonrpc
```

The benchmark captures and verifies one existing contract at block 6 on the local test chain. It reuses a warm read transaction and domain view for each trie variant. Compare ns/op, B/op and allocs/op across runs. The nodes/op and proof-bytes/op metrics describe the encoded account path before deduplication. The timer excludes chain setup, storage replay, archive writes and RPC transport. These results cannot predict mainnet block latency.

For future integration, a calculator result can represent a mid-block checkpoint or a batch that skipped intermediate heights. A verified block may still have pending branches routed to its own changeset. Capture requires a complete verified block with those writes applied while the matching reader is pinned. Do not force a flush in the observer. Track provisional captures by block hash, reconcile gaps and promote only finalized canonical blocks. Neither test installs an observer.

## Stage 2C.3 calculator integration test

Run the two-block fixture locally with the Stage 2C.1 and 2C.2 changes applied.

```bash
export GOEXPERIMENT=jsonv2
go test -count=3 -v -run '^TestCaptureAccountProofCalculator$' ./execution/stagedsync
```

The test drives the calculator synchronously with transaction and block results. A separate domain batch computes the expected roots and account proofs from the same writes. Block 1 uses isolated commitment writes. Block 2 owns a changeset keyed by block hash and changes only neighboring accounts. The target's storage root must stay constant, its account path must change, and its original proof must still verify.

The test logs whether branches are pending after each calculation. If they are pending on block 2, capture must refuse to consume them. The fixture then performs the executor flush and checks proof equality and changeset size. A run with no pending updates only covers the immediate path for that variant. This test does not cover concurrent dispatch, compute-ahead, reorgs or durable archive ingestion.

## Stage 2C.4 observing a verified incremental fold

The calculator has a synchronous observer for complete, root-checked incremental folds. The embedded service installs it only when explicitly enabled. The observer runs before the calculator releases the current version map. A matching root alone does not establish canonicality. Batches can skip heights. See Stage 2E.3 for compute-ahead.

When branches are pending, CapturePendingAccountProof requires the matching nonzero block hash, height, state root and pinned reader. Its temporary reader consults v3 branch deltas or merges matching legacy writes into private scratch space. It borrows the pending data only while the calculator owns it. It never flushes or takes the executor's update. The original CaptureAccountProof still refuses pending branches.

```bash
export GOEXPERIMENT=jsonv2
go test -count=3 -v -run '^TestCaptureAccountProofCalculator' ./execution/stagedsync
```

Both variants must observe the first block immediately and the second with pending writes. The test compares each observed proof against the reference batch and the executor after flush. It also rejects an unrelated block hash and checks that partial and mismatched roots do not reach the observer.

Branch lookup currently scans pending entries per path key. The earlier warm benchmark excludes this work. Measure that cost with realistic branch counts before enabling any live consumer. No CLI option, persistent ingestion, finality tracking or pruning change is included.

## Stage 2C.5 pending branch benchmark

Run on a development host with no live database or RPC endpoint.

```bash
export GOEXPERIMENT=jsonv2
go test -run '^$' -bench '^BenchmarkPendingAccountProof$' -benchmem -benchtime=1s -count=3 ./db/state/execctx
```

Each case builds a deterministic in-memory trie with the target and 8,192 neighboring accounts. Block 2 changes the nonce of 32, 512 or 8,192 neighbors. Each case compares the complete proof before and after flushing the same block. The timer covers repeated warm capture and verification for just the named mode. Fixture creation, commitment calculation, the flush and equality checks are outside the timer.

For each trie and write count compare the median pending ns/op with the median flushed ns/op. Compare the difference against entries/block, the actual queued branch count before flush in either mode. Nodes/op counts encoded nodes in the account proof. A growing difference with stable path length would justify profiling the pending reader. The workload uses a stable sequential domain view without concurrent execution, storage changes, disk reads from a mainnet dataset or archive writes. It does not measure node throughput.

## Stage 2D.1 account and storage capture

The optional calculator observer now receives an owned provisional record with block number, hash, state root, account proof and candidate storage words for one address. The embedded service installs it only when explicitly enabled. Capture errors go to the observer and do not change block validity.

The observer enumerates the target's storage keys from the current version map and reads values at the fold's final transaction number. The map uses Keccak-hashed slots and full 32-byte words, matching the incremental archive input. A zero word signals a possible deletion. The map can include unchanged values and does not guarantee a complete net diff. It cannot describe a whole storage wipe, skipped heights or earlier blocks in a batch. Before accepting a new version, replay against the correct parent and require the proof's storage root. Use verified inventory for missing parents, resets, deletions or incomplete replay.

```bash
export GOEXPERIMENT=jsonv2
go test -count=3 -v -run '^TestCapture(AccountProof|StorageWords)' ./execution/stagedsync
```

The two-block test starts with empty storage, then keeps one slot, overwrites another and adds a third. It reconstructs the trie from captured words after the branch flush and compares each root with the verified account proof. A separate version map test checks transaction bounds, overwrites, zero words and address filtering. No archive writer or node configuration is connected yet.

## Stage 2D.2 ingesting a finalized capture

The CLI now calls internal/vbkarchive. Its flags, MDBX path, table names and stored record format are unchanged. The existing backfill logic and fixtures moved with the writer. Run the archive and execution tests from the fork root.

```bash
export GOEXPERIMENT=jsonv2
go test -count=1 ./internal/vbkarchive
go test -count=3 -v -run '^TestCaptureAccountProofStorage$' ./execution/stagedsync
go build -o ./build/bin/vbk-archive ./cmd/vbk-archive
```

IngestFinalized requires an independently trusted finalized header for the candidate height. The caller must determine canonicality and finality before ingestion. The writer checks the number, hash, parent, state root, delegator proof and archived predecessor. The deployment block can initialize storage from complete captured words. Later blocks reuse a known storage root or replay nonzero writes from the archived parent. Missing parents, unsupported deletions and failed root checks stop ingestion. Use verified backfill to repair gaps. A successful save commits the nodes, storage version and height in one MDBX transaction.

The integration test uses synthetic headers at the first two supported heights. It collects records during execution, passes them to a temporary archive after calculation, checks rejected inputs and replay, then closes and reopens MDBX to prove three slots at both heights. The separate launch test uses the saved mainnet fixture. Neither test contacts a node. No production consumer, finality source or pruning change is enabled.

## Stage 2D.3 experimental finality queue

Use a disposable archive only. Opening it adds Pending and Progress tables. Enqueue stores provisional captures by height and block hash. Both backfill and advance require the mainnet finalized header to match the header at its number. Backfill trusts the endpoint for historical canonicality. The one-shot CLI command `advance LIMIT` uses a trusted mainnet RPC for finalized and canonical headers. It checks parent links across the entire outstanding span before advancing up to LIMIT heights. A missing canonical capture stops progress. Each saved height can be replayed after interruption before checkpoint and candidate cleanup. Only integration tests connect the observer to the archive writer.

The span is capped at 4096 blocks. Historical backfill alone does not initialize Progress, so a fresh archive cannot advance to the current mainnet tip. See Stage 2E.1 for queue bounds and offline recovery. Stats still covers the original three tables.

Prove requires a writable archive. If a storage node is missing or corrupt, Prove checks it again in the write transaction before quarantining the shared storage version. A database read error alone does not trigger quarantine. Incremental replay rejects a quarantined parent. Recovery verifies the saved account proof and checks the storage marker and root node before committing the checkpoint and clearing candidates. These checks cover the paths read. They do not audit every branch.

To repair a quarantined version or a missing or corrupt account or storage root node, rerun `backfill HEIGHT HEIGHT` at the affected archived height with a finalized successor. Retry the failed proof before advancing. For a deletion that stopped ingestion, backfill the missing height without `-incremental`. The Go API also accepts a complete inventory through RepairInventory and verifies it against the expected root. Stop on header conflicts. No node pruning settings or public RPC behavior change.

## Stage 2D.4 offline bootstrap

Use `bootstrap LIMIT` on a disposable archive with a single writer, capture disabled and an empty Pending table. The command reads trusted mainnet RPC headers and verifies existing archive records. It never fetches missing proofs or consumes queued candidates. Keep the production node's full commitment history.

For a small restart test, use a fresh scratch directory and the same trusted RPC as above.

```bash
dir=$(mktemp -d)
bin=./build/bin/vbk-archive
"$bin" -db "$dir" -rpc "$rpc" backfill 18272987 18272990
"$bin" -db "$dir" -rpc "$rpc" bootstrap 2
"$bin" -db "$dir" -rpc "$rpc" bootstrap 2
```

The two successful calls should report `verified` heights 18272988 and 18272990. Both report `finalized` zero on current mainnet. A third call fails on the first missing height. The pilot covers only four heights.

- The first successful batch pins the trusted finalized header. Its parent height is `target`, so every scanned height has a finalized successor. The first scan starts at deployment (18272987) or just after the last published checkpoint.
- Each call checks up to LIMIT new consecutive records (1–4096), with a numbered RPC header per height. It checks the full header fields stored by the archive, parent links, the delegator account path, storage version marker and root node. A readable root does not guarantee every descendant is present. A keyed proof that detects damage quarantines the version and discards partial scan progress.
- A successful partial batch stores `verified` and the pinned header together. Resume with the same command. The source must still report the same numbered anchor even if finality has advanced. Failed batches leave the previous cursor intact. Fill missing heights with backfill and retry. Investigate header conflicts before proceeding.
- Only when the last verified hash matches the pinned successor's parent does the transaction publish `finalized` and clear the scan. This is an archive checkpoint, independent of Erigon RPC coverage. If the tip has moved more than 4096 blocks ahead, backfill and bootstrap another span. Otherwise use `advance LIMIT` with canonical captures or saved heights. Successful advancement clears a partial scan only if the full path confirms its verified header and pinned finalized successor. If either conflicts, stop and investigate the source.

Keep producers stopped until bootstrap completes. Even a future queued candidate blocks ordinary bootstrap. Use the explicit recovery procedure below for a nonempty queue. Do not delete records to bypass a conflict. A full deployment-to-tip scan requires millions of historical reads and has not been benchmarked.

## Stage 2E.1 bounded capture and offline recovery

The calculator integration is experimental. No production observer, automatic finality poller, pruning change or archive RPC is enabled. Tests install a single producer on verified per-block folds. Batched folds, compute-ahead and block access list execution do not provide complete coverage.

The calculator checks capacity before building a proof. It still reads the proof and storage words synchronously while its state view is pinned. It hands off owned data to one writer without waiting for MDBX. The pilot uses these limits.

| Resource | Limit |
| --- | ---: |
| Buffered captures in the writer, excluding the current write | 16 |
| Additional provisional captures per parallel execution batch (Stage 2E.5) | 16 |
| Recorded delegator storage keys per block | 4096 |
| Encoded candidate in Pending | 1 MiB |
| Durable Pending entries, including competing hashes | 1024 |

The byte limit applies after JSON encoding. These bounds do not cap MDBX file size or total process memory. Byte-identical retries work even at capacity. Stage 2E.4 also accepts verified differences in redundant storage writes. Conflicting payloads for the same hash are rejected. Existing larger queues remain readable.

Stop the producer before closing the writer. Intake stops on overflow or capture error and the worker drains accepted records. A failed write or cancellation can leave buffered heights unsaved. Check the writer error and wait for Close before closing MDBX. A successful handoff alone does not establish durability. Use the last committed checkpoint for recovery after any interruption.

### Recovery on a disposable archive

1. Keep intake stopped and use one writer. Check the trusted mainnet endpoint and preserve the source history. For a gap within 4096 blocks, run `advance LIMIT`. The command reports the last committed checkpoint even if the next block fails.
2. For a missing canonical capture, failed storage update or deletion, wait for a finalized successor. Run `backfill FIRST LAST` without `-incremental` over the missing heights, then retry advance. This works at capacity because backfill writes the archive directly. Stop on a header conflict.
3. If the gap exceeds 4096 blocks and Pending is nonempty, backfill the continuous interval from the next checkpoint height (or deployment) through the finalized predecessor. Run `recover LIMIT` repeatedly with LIMIT between 1 and 4096. It uses the same pinned successor and proof checks as bootstrap. It does not trust pending payloads. A partial scan leaves every candidate in place. The final transaction removes only candidates at or below the verified checkpoint, including losing forks. It preserves later candidates. A failed transaction rolls back cleanup and checkpoint publication together.
4. Compare `verified`, `target` and `finalized` in the JSON result. Continue until finalized reaches target. Retry advance for newer heights, or repeat backfill and recovery if the tip has moved too far. An unfinished scan rejects new pending entries. A queue full of future blocks may still need additional finality before capacity returns.

Example for a prepared archive with pending candidates and complete historical backfill, using the variables above

```bash
"$bin" -db "$dir" -rpc "$rpc" recover 256
```

Check the result after each invocation. Recovery can retire older candidates permanently. Use the scratch database only.

## Stage 2E.2 read-only monitoring and proof comparison

Use `health MAX_LAG` and `shadow FIRST LAST [0xWORD ...]` with an existing pilot archive. Both commands open MDBX read-only and can run in another process alongside the writer. Neither creates an archive, publishes checkpoints, repairs paths, quarantines versions or changes RPC responses. Both use trusted mainnet RPC, print one JSON result on success and exit nonzero on failure. Capture stderr separately for diagnostics. The default deadline is two minutes per invocation. Set `-timeout` before the command to override it.

### Check checkpoint lag and the next block

```bash
bin=./build/bin/vbk-archive
rpc=http://192.168.1.88:8545
"$bin" -db "$dir" -rpc "$rpc" -timeout 30s health 64
```

Set `dir` to the archive parent directory. The example allows up to 64 blocks between the published checkpoint and the trusted finalized header. Choose the tolerance for the deployment. Zero requires an exact match.

On success, `checkpoint` and `finalized` are block numbers, `lag` is their difference and `pending` counts durable candidates including competing forks. For periodic checks, alert on a nonzero exit or a missed check. No scheduler or alert delivery is installed.

- A fresh backfill without a published checkpoint, an active bootstrap, a full queue, a finality regression or conflict, and excessive lag fail the check. The 4096-block advancement limit still applies. A checkpoint change during RPC lookups requires a retry.
- The check verifies the checkpoint account path, inventory marker and storage root. For a positive lag it checks all outstanding parent links and preflights the next canonical height, including saved-height recovery or queued storage replay. It does not commit the result. Later gaps, damaged descendants and write failures may still prevent progress.
- This reports a database snapshot. It cannot detect an in-memory worker failure before it affects durable coverage, prove the producer is running, or identify a stalled upstream finalized tip. Check the producer and the source separately.

### Compare a historical range

A sample from the historical pilot uses the delegator export at start height 18474601 and proof block 18475023.

```bash
slot=$(printf '0x%064x' 5)
export_key=0x6a711c282d4e86c0baa22902fef072bbdbefc14dbc561c3514748deb19940406
"$bin" -db "$dir" -rpc "$rpc" shadow 18475023 18475023 "$export_key"
"$bin" -db "$dir" -rpc "$rpc" -timeout 5m shadow 18474966 18475093 "$slot" "$export_key"
```

Use 1–128 consecutive finalized heights at or after deployment and up to 64 full 32-byte slot keys. Omit keys for account-only checks. The result reports `first`, `last`, `accounts` and total `slots` compared. Shadow stops at the first failure.

For each height, the command compares the archived header to the numbered source header, verifies local proof paths and reads the source header again after eth_getProof. Adjacent sampled headers must link. The returned proof fields must agree, including values, key order and ordered proof nodes. Address case is ignored. An individual backfill range can pass even if health fails. This checks only requested paths and does not run the Keeper serializer or establish uninterrupted history. A damaged path requires separate investigation and repair.

## Stage 2E.3 provisional capture during compute-ahead

The observer is optional. For a block computed ahead from its block access list (BAL), the calculator waits for a complete execution result with a header and no execution error. The block hash, expected root and last transaction number must match the verified request. The result supplies the parent hash. The calculator reads the proof and storage words from the same pinned BAL view before starting the next block. It leaves any pending commitment writes for the normal changeset flush.

The apply loop can still reject receipts or the BAL after this callback. Treat captures as provisional until canonical finality and storage-root verification. Rejected execution results and partial blocks are skipped. Incremental folds also skip partial blocks at a batch boundary and on explicit compute requests. A batch can omit intermediate heights. Debug BAL shadow recomputation skips compute-ahead capture. Check continuity and fill gaps before advancing the archive.

```bash
go test -race -count=1 -run '^Test(Capture|ComputeAhead)' ./execution/stagedsync
```

An offline Web3 replay with VerusBridgeKeeper b2a8541 compared a recorded etherone request for imported end 18474600 through block 18475023 with a disposable native archive. Both export sets had one transfer. The complete serialized responses matched across archive reopen, including partial transaction proofs of 5934 and 5722 bytes. Altering one storage proof node changed the first serialized proof. This single historical comparison leaves live RPC routing and verusd acceptance untested.

## Stage 2E.4 batch gaps and capture retries

A complete batch can skip a height even when its final commitment is correct. The last capture includes only that block's storage words. Advance stops at the first missing canonical height and retains later candidates across restart. Health reports the same gap when it preflights that height with a sufficient lag allowance.

Raw execution can repeat a same-value storage write that a block access list omits. When a pending block is retried, the header and proof must still match exactly. A missing and an empty storage map are equivalent. For other differences, shared keys must agree and every key present on only one side must match the archived post-state storage trie. A zero word requires absence. The writer checks these paths only for differing retries and keeps the original pending record. It never combines maps or replaces the stored proof.

An unarchived storage root cannot establish equivalence. A pending parent alone is insufficient. Stop and drain the writer on conflict. Supply the missing height by verified replay or backfill, then advance through that height before retrying the successor. If the successor introduces a new root, use the existing candidate if it verifies during advancement, or perform verified backfill. Investigate damaged nodes or quarantined roots before retrying.

```bash
go test -count=1 -run '^TestPendingStorageRetry$' ./internal/vbkarchive
go test -count=1 -run '^TestCaptureBatchRecovery$' ./execution/stagedsync
```

The three-block test drives the calculator, asynchronous writer and reopened MDBX archive on both trie variants. It checks the missing middle height, the retained successor, and all three recovered proofs against independent reference commitments. Only the test replay enables per-block computation. Production batching and observer settings are unchanged.

## Stage 2E.5 parallel execution validation

The private execution observer is optional. In applying-blocks mode with commitment enabled, the calculator holds up to 16 owned captures per ExecV3 invocation. The calculator can finish before receipt and block access list validation. ExecV3 waits for the calculator and apply loop to stop, checks the execution outcome and runs its final checks before passing any captures to the sink.

- An invalid block anywhere in the batch discards all its captures, including earlier successful blocks and any speculative successors. Execution errors, cancellation observed before release and finalization failures also suppress delivery. Fork validation and execution without commitments skip capture.
- A successful resumable batch may release captures through the last applied height. Capture errors, overflow or a record past that boundary yield one sink error and no records. The execution verdict is independent of the sink. This limit can be reached during long sync batches and does not change how Erigon schedules them.
- The sink checks readiness at delivery. A saturated writer may accept only a prefix. Check Close and recover gaps using the durable checkpoint. Stage 2E.10 skips capture when receipt validation is disabled. Delivery precedes the caller's database commit and records are still provisional until canonical finality.

```bash
go test -race -count=3 -run '^TestCapture(AfterParallelValidation|RejectedBatch|FailureIsProvisional|BatchLimits)$' ./execution/stagedsync
```

The Amsterdam fixture holds the state root constant while independently corrupting the receipt root and adding a phantom account to the block access list. A separate three-block test delays the middle receipt verdict until the third block reaches engine finalization. The valid control delivers three independently verified proofs. The rejected run delivers none. This test establishes that later execution ran, without assuming that the calculator finished its third proof before rejection.

## Stage 2E.6 checkpoint-aware proof lookup

Use a disposable archive and a trusted mainnet Erigon endpoint. This diagnostic opens the archive read-only and requires the endpoint even on a local hit. It leaves the node's public eth_getProof handler unchanged.

```bash
slot=$(printf '0x%064x' 5)
"$bin" -db "$dir" -rpc "$rpc" lookup 18272987 "$slot"
"$bin" -db "$dir" -rpc "$rpc" lookup 18272988
```

Supply a decimal height at or after deployment (18272987) and zero to 64 full 32-byte slot keys. Omit keys for an account-only proof. The command preserves duplicates and input order. It emits the delegator proof as JSON on stdout and reports `proof source archive` or `proof source rpc` on stderr. The default total deadline is two minutes. Pass `-timeout` before the command to override it.

- The command checks mainnet and the source's finalized header, then resolves the requested numbered header. A local hit requires a height at or below both the source's finalized height and the archive's published checkpoint. A pending capture, backfill row or incomplete recovery cursor cannot extend this boundary. Previously published heights remain eligible during a scan.
- The offline Lookup function expects a canonical mainnet header from the caller. It reads the checkpoint, requested record, storage inventory marker and requested proof paths in one MDBX snapshot. The archived number, hash, parent and state root must match. It verifies the account and every requested storage proof. Other addresses and pre-deployment heights are misses for this internal function.
- With no checkpoint or a height above either boundary, the CLI requests eth_getProof by block hash with requireCanonical enabled. It verifies the account against the resolved state root and checks the slot count, order, keys, values and proof paths. Both routes reread the numbered header before returning. A changed header invalidates the result.
- Missing published rows, header conflicts, quarantined versions and failed reads or verification return errors without a partial proof or silent fallback. Lookup never writes a quarantine marker. Investigate the archive separately. The existing `proof` command can inspect unpublished data and can quarantine broken storage paths.

The CLI supports only the delegator and full-width slot keys. Future RPC integration must preserve Erigon request validation, canonical block selection, short-key formatting and pruning errors. Retain general commitment history.

## Stage 2E.7 private eth_getProof integration

Package tests exercise a read-only archive. The embedded service below uses the same lookup against a local archive shared with its writer. Keep full commitment history.

```bash
go test -race -count=2 -run '^TestGetProofArchive$' ./rpc/jsonrpc
```

The handler validates parameters, resolves an executed canonical block and enforces the existing state history floor before considering the archive. The private path checks mainnet chain ID and genesis, the delegator address and deployment height. It requires a canonical finalized marker covering the request, rechecks the requested canonical hash and hashes the header again before calling Lookup. An eligible verified proof can answer a historical request even with commitment history disabled. It preserves duplicate slots, input order, minimal short keys and padded 32-byte keys.

Latest blocks, other accounts, unsupported networks, absent or stale finality, heights above finality and unpublished heights use Erigon's native path on the original transaction. Native pruning errors retain code 4444. Inconsistent requested headers and published archive conflicts fail without returning a partial result. There is no nested RPC call.

The local MDBX fixture combines mainnet genesis and the recorded launch state root with synthetic headers. It checks in-process JSON-RPC encoding, native latest proof parity and an open read transaction across a canonical change. This does not establish remote KV consistency. Before remote use, pin initial block resolution and finalized forkchoice reads to the same view across cursor renewal. Live Keeper routing and production activation remain untested.

## Stage 2E.8 offline Keeper export replay

This opt-in test runs the actual VerusBridgeKeeper `getExports` with a recorded mainnet request ending at block 18475023. It requires Node 20 or newer, a trusted Keeper checkout with its dependencies installed and a **stopped disposable pilot** containing that height. Tested with Node 24.24.0 and Keeper b2a8541. The harness executes code from the supplied checkout. It substitutes in-memory caches and configuration, and requires no credentials.

To prepare a new pilot, use the trusted mainnet endpoint and binary from the earlier example. Skip this step if you already have a stopped pilot.

```bash
pilot=$(mktemp -d)
"$bin" -db "$pilot" -rpc "$rpc" backfill 18475023 18475023
```

Run from the fork root with absolute paths. The replay itself is offline.

```bash
VBK_KEEPER_DIR=/absolute/path/to/VerusBridgeKeeper \
VBK_KEEPER_PILOT="$pilot" \
go test -v -count=1 -run '^TestGetProofKeeper$' ./rpc/jsonrpc
```

Both variables unset skips the test. The test copies the pilot data file to a temporary directory, injects a single simulated checkpoint into the copy and reopens it read-only. Never point the test at a live writer. The fixture in `rpc/jsonrpc/testdata/keeper.json` includes the full historical header, contract call responses and both reference proofs. The test checks the header hash and uses synthetic successors and forkchoice with native commitment history disabled.

Keeper receives recorded responses for connectivity, block and contract queries. Node sends Web3 proof requests to two test-owned IPv4 loopback HTTP listeners using the original payloads. It checks request order, address, selector, full-width slots, response IDs and complete proofs, including values. With the archive detached for just the second request, Keeper must return the native pruning failure without a partial export. With the archive attached for both, fresh Keeper output must match both recorded exports, including 5934 and 5722 serialized proof bytes. A fixed digest also checks the baseline output.

The replay also fails the second proof with a pruning error, an unsupported method and a dropped connection. Each case checks for a partial export and retries on the same Keeper instance. To compare the two recorded slots with a trusted native mainnet endpoint, additionally set `VBK_SHADOW_REFERENCE` to its HTTP URL. This optional subtest needs network access. Keep `VBK_KEEPER_PILOT` pointed at the small, closed single-height pilot above. Copying a full archive would consume substantial temporary space.

This covers one historical request through the private handler. It does not demonstrate a contiguous backfill, remote transport, live contract reads, remote KV consistency or acceptance by verusd. Keep production routing and retention unchanged.

## Stage 2E.9 caller rollback after proof delivery

Successful parallel validation can deliver a proof while the execution transaction is still open. The archive writer commits to a separate database. Rolling back execution can therefore leave a durable candidate. Treat it as provisional. A trusted finalized header must select the matching candidate before checkpoint-aware lookup can return it.

```bash
go test -race -count=3 -run '^TestCaptureCallerRollback$' ./execution/stagedsync
```

The test runs ExecV3 on both commitment trie variants using a synthetic Amsterdam parent and two competing blocks at 18272987. A small contract at the delegator address stores a balance in slot zero. The test caller stages the canonical hash and execution progress alongside the flushed state.

1. The first block stores 8. The asynchronous archive writer drains before the caller rolls back. A fresh execution reader sees the parent progress, no canonical hash for the child and no slot value.
2. The reopened archive still holds the first candidate. Simulated finality selects the sibling, so advancement reports a gap and preserves the candidate.
3. The sibling executes on the same database and commits 9. Both candidates remain unpublished until advancement. Repeating advancement leaves one checkpoint and an empty queue. The verified account and storage proofs identify the sibling and slot value 9. Lookup rejects the rolled-back header.

This tests one caller transaction per branch with a simulated finality source. Live forkchoice changes, intermediate execution commits and recovery across longer reorgs require separate testing. Production capture remains disabled.

## Stage 2E.10 receipt validation and proof capture

ExecV3 attaches the private capture observer only when applying blocks with commitment calculation and receipt validation enabled. The VM settings `NoReceipts` and `StatelessExec` each suppress capture. The rules engine's startup override `ERIGON_EXEC_SKIP_RECEIPT_CHECK=true` (also accepted without the prefix) does the same. The observer skips genesis and heights before Byzantium, where the apply loop does not validate the receipt root. Existing partial-block exclusions still apply.

Skipped blocks produce no proof, readiness callback or capture error. Execution retains its configured validation behavior. A successful execution verdict alone cannot establish archive coverage. Check continuity and backfill missing heights from a trusted source before advancing. Production capture remains disabled.

Run with the startup override unset. The override test starts a child process because the rules engine reads the setting once.

```bash
go test -race -count=3 -run '^TestCaptureReceipt' ./execution/stagedsync
```

The parallel execution tests independently change the receipt root, logs bloom and block access list while preserving the state root. Both trie variants must reject an incorrect block access list even when receipt checks are off. The enabled controls verify proof delivery and the missing-account error path. A separate observer test covers genesis and the Byzantium boundary.

## Stage 2E.11 execution limits and resume

A successful execution cycle can leave a proof gap. The 16-record limit applies to eligible captures in one ExecV3 invocation. When the next eligible capture exceeds that limit, a successful invocation reports one observer error and releases no proofs from that batch. Execution can continue and commit its state. A new invocation starts with an empty capture buffer. It does not recover earlier gaps. Check the writer and the published checkpoint, and backfill missing heights before advancing.

```bash
go test -race -count=3 -run '^TestCaptureExecutionLimits$' ./execution/stagedsync
```

The test runs both trie variants over 35 synthetic blocks. A block-start contract writes the block number to slot zero, giving each block a different reference root. The fixture enables per-block commitment calculation and uses the initial sync cycle. After each loop limit, the caller flushes and commits the execution transaction. Fresh shared domains on the same database read the saved commitment and transaction index to resume execution.

| Loop limit | Executed ranges | Proofs delivered per invocation |
| --- | --- | --- |
| 16 | 1–16, 17–32, 33–35 | 16, 16, 3 |
| 17 | 1–17, 18–34, 35 | 0, 0, 1 |
| 33 | 1–33, 34–35 | 0, 2 |

A final read verifies the stored value, commitment position and absence of further work. Separate cases reject a corrupted final receipt root with no sink callbacks and exercise a simulated Byzantium boundary where only the final 16 blocks qualify. An Amsterdam fixture checks that only a full execution delivers a proof when compared with three seeded mid-block resume points.

These tests inject a block source and use a recording observer. They do not run the production stage loop, restart the process or recover the archive automatically. Byte-budget stops and coalesced commitment behavior need separate coverage. Production capture and retention settings are unchanged.

## Stage 2E.12 byte limits and coalesced commitments

```bash
go test -race -count=3 -run '^TestCaptureByteBudget$' ./execution/stagedsync
```

The test executes 12 synthetic blocks with distinct state roots on both trie variants. It disables the loop block limit and buffers receipt metadata before dispatch in both the normal and constrained runs. The constrained run sets a one-byte budget and confirms that the buffered writes already exceed it. This makes the first stop independent of parallel write timing. The caller flushes and commits the stopped range, then resumes with the normal budget using the stored commitment and transaction index.

In batch mode, a reorg depth of two places the changeset window at heights 10–12. The calculator verifies the combined updates through block 9 before switching to per-block commitments. It cannot provide proofs for every intermediate block from that combined calculation.

| Commitment mode | Normal budget | First constrained run | Resumed run |
| --- | --- | --- | --- |
| Per block | 1–12 | 1 | 2–12 |
| Batched | 9–12 | 1 | 9–12 |
| Batched with BAL-driven commitment enabled | 9–12 | 2 | 9–12 |

The table lists captured proof heights. In the last row, the execution loop allows one extra block to catch up. The fixture has no block access list sidecar, so this checks stop deferral only. The test also corrupts the block 9 state root, relinks the remaining headers and verifies that rejection suppresses all callbacks. Retrying the original range after rollback yields the expected proofs.

A gap in proof heights can occur without capture overflow. Use the published checkpoint and canonical backfill to establish coverage. This fixture tests the byte-limit decision with a deliberately small budget. It does not measure resident memory, tune production settings or enable capture.

## Stage 2E.13 BAL compute-ahead at a byte stop

```bash
go test -race -count=3 -run '^TestCaptureBALByteBudget$' ./execution/stagedsync
```

This six-block Amsterdam fixture supplies the decoded block access list to the commitment calculator and the corresponding sidecar to execution validation. It uses the production assembler's first list as a template. Each synthetic block changes the system contract's slot zero to the block number. The fixture updates that entry, commits the list hash in the header and links each child to its new parent. Reference state roots come from the independent allocation calculation used in Stage 2E.11.

The normal-budget run checks captures 1–6. With a one-byte budget, block 1 waits in finalization until the dispatcher has sent block 3 to both queues. The catch-up block is 2. The calculator must report exactly two successful compute-ahead operations. Only proofs 1 and 2 may reach the sink. The caller flushes and commits, then reopens the execution transaction and checks the saved position at block 2, transaction 5. The resumed run must deliver proofs 3–6.

A second case puts a wrong state root at block 3 and relinks its descendants. That queued request must leave the first cycle successful. The resumed cycle must reject block 3 without releasing captures. After rollback, retrying with the original headers must deliver the complete suffix.

These tests use both trie variants and a recording observer. They cover a synthetic byte stop and same-database resume. They do not exercise a process restart, continuous ingestion or a live consensus client. Production capture remains disabled.

## Stage 2E.14 Execution stage restart

```bash
go test -race -count=3 -run '^TestCaptureStageRestart$' ./execution/stagedsync
```

The test calls `SpawnExecuteBlocksStage` on six synthetic canonical blocks with Senders progress at 6. It closes and reopens a temporary on-disk MDBX database, snapshot readers and execution state between calls. Both trie variants use the normal database block source.

The initial sync cycle requests a two-block limit. With two tasks per block including genesis, the first writable eight-task step ends at block 3, transaction 7. The stage reports exhaustion there and the caller commits execution state through `SharedDomains.Commit`. The recording observer receives proofs 1–3.

On reopen, a wrong root at block 6 must reject the entire suffix without callbacks or progress advancement. After rollback and selection of the correct canonical header, the stage resumes at 4 and delivers proofs 4–6. A final reopen checks block 6, transaction 13 and no duplicate callbacks.

This covers orderly database reopen within one process. It does not simulate a process kill, power loss or an independent archive writer. Observer callbacks remain provisional until canonical finality checks succeed.

## Stage 2E.15 Capture after a partial block

```bash
go test -race -count=3 -run '^TestCapturePartialResume$' ./execution/stagedsync
```

The production assembler builds three synthetic Amsterdam blocks with three signed transactions each. Each block reads a balance, increases it by one and records the updated value in the observer contract. A full run must deliver account proofs and slot-zero values 8, 9 and 10.

The test seeds a prefix of block 1 after initialization, after transaction 0 or immediately before finalization. One parallel execution call completes that block and runs blocks 2 and 3. Only the two complete blocks may produce callbacks. The test checks their hashes, parents, roots, account proofs and storage values. It repeats the transaction-0 case with a prefix in state files and separately with BAL-driven commitment disabled. A wrong receipt root in block 3 must suppress the entire batch, including block 2.

Both trie variants use a recording observer and a synthetic block source with access lists. This tests direct execution after a seeded checkpoint. Stage-managed database reopen is covered separately in Stage 2E.14.

## Stage 2E.16 Steady-state bad-root unwind

`TestCaptureStageRestart` now runs the same invalid block 6 through two paths on both tries. Initial sync returns a wrong-root rejection directly. Steady-state execution returns successfully with a pending bad-block unwind to 5. The test passes that request to `Sync.Run`, which returns the invalid-state-root rejection identifying block 6 by hash and height. Neither rejection may deliver captures.

Inside the rejected transaction, Senders moves from 6 to 5. The sync loop skips the Execution unwind callback because committed execution is still at 3. After rollback, a fresh MDBX open must show Senders at 6, Execution at 3, commitment transaction 7 and slot zero equal to 3. The steady-state retry with the corrected header delivers proofs 4–6. The final reopen checks slot zero equal to 6 alongside the saved progress and commitment.

This exercises unwind dispatch and rollback with a two-stage pipeline. Rewinding already committed execution state to an earlier fork point requires a separate reorg test.

## Stage 2E.17 Replacing a committed branch

```bash
go test -race -count=3 -run '^TestCaptureCommittedReorg$' ./execution/stagedsync
```

Both trie variants execute six synthetic Amsterdam blocks with signed transactions, block access lists and per-block changesets. The competing branch shares blocks 1–3. A transfer in block 4 sends two units instead of one, changing the watched slot and state roots through block 6.

The test commits the original branch, reopens MDBX and requests a fork-choice unwind through `Sync.RunUnwind`. Both Execution and Senders move from 6 to 3. The fixture removes the obsolete canonical hashes and transaction-number index entries in that transaction, leaving the old blocks available by hash. A fresh open checks the fork state before the fixture installs the replacement suffix.

| Reopened state | Execution | Last execution task | Slot zero |
| --- | ---: | ---: | ---: |
| Original tip | 6 | 31 | 13 |
| Common ancestor | 3 | 16 | 10 |
| Replacement tip | 6 | 31 | 14 |

Each reopen checks the saved trie root against the expected header. Unwind must emit no captures. Replay must deliver exactly the replacement proofs for heights 4–6, with the expected parents, hashes, roots and slot values 12, 13 and 14.

The fixture supplies canonical blocks and sender metadata directly. This covers execution and provisional capture with a recording observer. It does not run a live consensus client or publish either branch to the finalized proof archive.

## Stages 2E.18–2E.20 Archive recovery after a fork or process exit

### Inspect the local archive

Run this before restarting intake. The command opens an existing archive read-only, uses one MDBX snapshot and makes no RPC requests. The default timeout is two minutes.

```bash
"$bin" -db "$dir" -timeout 30s recovery-status
```

| JSON field | Meaning |
| --- | --- |
| `checkpoint` | Last published height. Zero means no checkpoint has been published. |
| `nextHeight` | First unpublished height, starting at 18272987. |
| `savedNextHash` | Optional hash of a locally saved record at that height. Ordinary backfill and an interrupted advance can both leave this record. |
| `pending`, `pendingFull` | Candidate count, including competing hashes, and whether the admission limit has been reached. |
| `firstPending`, `lastPending` | Lowest and highest queued heights. Omitted for an empty queue. The range can contain gaps. |
| `scan` | Present during a partial bootstrap or recovery scan. Reports the pinned target, verified height and published height. |

Inspection checks the checkpoint, saved successor and scan cursor when present, including their account paths and storage root inventory. It reads only the queue endpoints and count. A successful report can show a saturated queue, competing candidates or a missing successor. It cannot establish canonicality, validate every queued payload or verify every storage path.

- With a partial scan, keep intake stopped. Prefer to continue the original `bootstrap LIMIT` or `recover LIMIT` procedure against the trusted source.
- With a saved successor and no scan, retry `advance LIMIT` when the source can confirm finality within the 4096-block window. Only checkpointed heights are eligible for local lookup.
- If advance reports a missing canonical capture, an available sibling cannot substitute for it. For a short gap see Stage 2E.26. For longer gaps use the offline recovery procedure in Stage 2E.1. Keep the original history and stop on conflicts.
- Once caught up, run `health MAX_LAG` and compare relevant proofs using `shadow` before relying on the archive. A read error, inconsistent cursor or failed proof check requires investigation. Inspection never repairs or quarantines records.

### Recovery tests

```bash
go test -race -count=3 -run '^TestCapture(ReorgFinality|CommittedReorg)$' ./execution/stagedsync
go test -race -count=3 -run '^Test(AdvanceProcessExit|InspectRecovery.*|PendingCapacity|RecoveryStatusCommand)$' ./internal/vbkarchive ./cmd/vbk-archive
```

Stage 2E.18 executes two synthetic six-block branches independently at deployment heights, with three shared blocks and different state roots for the last three. The asynchronous writer queues both sets of candidates while withholding replacement block 5. A simulated finalized source selects the replacement branch. Promotion stops after block 4, preserves both candidates for block 6 and resumes after the missing capture arrives. Read-only reopen verifies all six account and slot-zero proofs and rejects every displaced header. Stage 2E.17 separately tests the committed execution rewind.

Stage 2E.19 exits a child test process without running deferred cleanup at three points in a real MDBX advance. Before the ingestion transaction commits, the candidate remains queued. During checkpoint cleanup, the saved height survives but stays unpublished and both siblings remain queued. After checkpoint commit, both siblings are retired and the next height remains queued. The parent reopens the database and checks lookup visibility, replay and repeated advancement. This models abrupt process exit on the same host. It does not test power loss or a live consensus reorg.

Stage 2E.20 covers offline inspection of those three states, partial recovery, empty and saturated queues, damaged records and missing database paths. Production capture and public proof routing remain disabled.

## Stages 2E.21–2E.23 Private capture sessions

A private staged-sync session connects the execution observer, bounded writer and caller-driven finality checks across multiple execution batches. The embedded service below owns one session and its poller. Keep production capture disabled and retain the original commitment history.

### Ownership and shutdown

- Give one session exclusive coordination of one disposable archive and a trusted mainnet finality client. Both handles belong to the caller. Startup reads local recovery status and refuses an active bootstrap or recovery cursor and a full durable queue. It does not establish chain identity or coverage. Advance checks the source when polling.
- Set the observer on the private execution configuration. Proof generation skips heights before deployment and stops for later blocks once the writer fails or intake closes. Receipt validation, partial-block suppression and the 16-record execution batch limit still apply. An execution commit can succeed even if archival fails.
- Call `Advance` outside execution with a deadline and a positive height limit. Concurrent calls serialize. Each poll waits for the writer to finish the prefix accepted when its flush starts. Later captures can enter the queue without extending that wait. They can also become eligible for promotion before the poll finishes. Canceling a flush waiter leaves the writer running.
- A missing canonical capture can become available on a later poll. A writer error is terminal. A poll that fails before reaching archive advancement returns zero and an error. Use `recovery-status` to read the durable checkpoint.
- For normal shutdown, stop and join the execution producer, call `Close`, check its error, then release the borrowed handles. Close cancels finality requests, drains accepted writes and waits for the active poll and writer. It does not run a final promotion. Close can wait on storage I/O, including another MDBX writer. Release other write transactions before joining.
- Canceling the session's parent context is an abort. Accepted records may still be volatile. Always join Close before reopening, repairing or reusing the archive. Keep intake off during backfill and recovery. Follow the Stage 2E.1 procedure, then start a fresh session.

### Verification

```bash
go test -race -count=3 -run '^TestCaptureSession' ./execution/stagedsync
```

Stage 2E.21 executes 24 synthetic blocks with three signed transactions each, in four batches over one temporal database per run. Both trie variants use the deployment address and simulated finalized headers. Three bounded polls publish 12 heights. Clean shutdown leaves 12 pending, and advancement after reopen publishes the remainder.

Stage 2E.22 holds writes and finality calls independently. It checks canceled waiters, cancellation of a queued and an active poll, progress during a stalled RPC, and the flush boundary with a real MDBX write transaction held. The abort case uses a cooperative pause before entering MDBX.

Stage 2E.23 fills the queue behind one in-flight write. The writer drains 17 distinct captures, then a new session advances to the gap and replays one overlapping height plus the missing suffix. A separate run injects failure on the ninth enqueue. Execution continues through block 18. Offline repair uses the clean run's verified proofs and the fixture's complete single-slot inventories. Recovery resumes across a reopen with a pinned finalized successor. A fresh session captures blocks 19–24. All three runs verify every account and slot-zero proof after read-only reopen.

## Stages 2E.24–2E.25 Session restart during a reorg

`TestCaptureStageFinality` runs the Execution stage with a private session on both legacy and v3 tries. It uses separate disposable execution and archive databases, signed synthetic blocks at deployment heights and a sparse transaction index. The session publishes two of six blocks, closes and reopens with four candidates still pending. Execution unwinds to block three, commits and reopens before applying a competing suffix.

The test withholds the replacement block five callback before queue admission. The live poll must stop at four with three pending records, including the displaced block five. The test then closes the session and uses the offline command's recovery path. Its in-process RPC server replays the withheld execution proof and supplies the expected slot value from the fixture. The test verifies the successor hash and inventory request, reopens after one repaired height and publishes the queued tip. Read-only checks verify all six account and storage proofs and reject the displaced headers. This covers database reopen and simulated finality. Production capture stays disabled.

## Stage 2E.26 Bounded offline catch-up

Use a disposable archive with a trusted mainnet Erigon endpoint and retained history. Stop intake, join the writer and close the session before using this command. The CLI opens MDBX exclusively. Close other archive handles, including monitoring readers, before running it. Keep production commitment history intact.

```bash
"$bin" -db "$dir" recovery-status
"$bin" -db "$dir" -rpc "$rpc" -timeout 2m catch-up 8
"$bin" -db "$dir" recovery-status
"$bin" -db "$dir" -rpc "$rpc" health 1
```

- The limit counts **all** heights published, from 1 to 4096. The command first checks the checkpoint and the entire path to finality. Even a limit of one can require 4096 header lookups plus anchor checks. For longer gaps use the Stage 2E.1 backfill and recovery procedure. Finish any existing bootstrap or recovery scan first.
- Saved records and matching queued candidates take priority. Only a missing canonical capture triggers `eth_getProof`. When the storage root is new, the command requests a complete inventory via `debug_storageRangeAt` at index zero of the pinned finalized successor. It checks the reconstructed storage root and rechecks the requested header before saving. The incremental trace option has no effect here.
- A queued or saved finalized tip can publish immediately. A missing tip returns a gap error until its successor finalizes. Recheck local status and retry later. An invalid candidate, damaged checkpoint, conflicting header or proof mismatch requires investigation. Catch-up never replaces an invalid candidate with RPC data.
- Each completed height persists independently. A timeout or other failure may leave a published prefix or a saved successor awaiting promotion. Inspect status before retrying. The default timeout is two minutes. Success reports the checkpoint reached within the limit. Check health separately before resuming a session. Ordinary `advance` and session polling still stop on missing captures.

Run the regression tests from the fork root.

```bash
go test -count=1 -run '^TestCaptureStageFinality$' ./execution/stagedsync
go test -count=1 -run 'Test(CatchUp|FinalizedBackfill)' ./internal/vbkarchive ./cmd/vbk-archive
```

## Stages 2E.27–2E.29 Historical recovery and late captures

### Historical RPC replay

The fixture in `internal/vbkarchive/testdata/launch_successors.json` contains mainnet data read from etherone on 2026-12-28. It includes the number, hash, parent and state root for blocks 18272987–18272990, the delegator proofs for slots 5 and 999 at the last three heights and the storage inventory at transaction index zero of 18272989. The tests use the existing launch fixture for 18272987 and simulate a finalized tip of 18272990. They run offline.

The first successor changes the storage root. Catch-up rebuilds it from the inventory and reuses it for the next gap. A malformed second proof must preserve the published prefix. After reopening, the command requests only the failed height and processes the queued tip. A read-only comparison checks account and storage proofs against the recorded responses. Ordinary backfill also checks the pinned finalized header when it is the immediate successor of the block being fetched. Earlier heights still require the separate bootstrap or recovery scan for publication.

### Process exit during catch-up

A child opens the archive exclusively and exits without cleanup during repair of 18272988. The reset points are the height write before ingestion commits, the checkpoint write before cleanup commits and the return from a successful publication commit. The parent checks proof visibility, root nodes, inventory, checkpoint and pending counts. Only the first case requires another inventory request. A saved proof remains unpublished until cleanup succeeds. These tests exercise process exit on one host. They do not simulate power loss.

### Late competing blocks

A poll waits for the captures accepted when its flush starts. Another capture may arrive while that poll is publishing. Before checkpoint cleanup, a competing capture can still join a queued winner at the same height. Cleanup retires both. After publication, a different hash at a covered height returns `ErrRetiredCapture` after account proof and stored record checks. The private writer counts this as processed and continues with later blocks. No new pending record is needed.

A contradictory header for the same hash, a failed proof check, an unreadable winning record or a conflicting standalone backfill still stops the writer. Follow the session shutdown and recovery procedure above. Production capture and public proof routing remain disabled.

Run from the fork root with the pilot toolchain.

```bash
go test -count=1 -run 'Test(CatchUpHistorical|CatchUpProcessExit|LateCapture|LateUnpublishedBackfill|FinalizedBackfill)$' ./internal/vbkarchive
go test -race -count=3 -run '^TestCaptureLateSibling$' ./execution/stagedsync
```

## Finality, reorgs and crash recovery — offline phase

### Publication and interrupted scans

Before advancing, the archive checks the current checkpoint account proof, storage inventory marker and storage root. It checks that record again in the publication transaction. These are path checks. They cannot detect damage to every descendant. A saved deployment block with a missing parent cannot become the checkpoint.

Keep intake stopped while recovering a partial scan. Resume the original `bootstrap` or `recover` command. The scan rechecks its pinned finalized header by number. If the head is exactly one block newer, it must name the pinned header as its parent. For larger movements the scan still relies on the trusted source's numbered lookup of the original anchor. The scan only publishes through the parent of that anchor.

Standalone `advance` can still supersede a partial scan within the 4096-block window. Its validated path must include both the saved scan position and the pinned finalized header. The publication transaction also checks that no other scan started or changed since the initial read. A failure can leave a saved, unpublished successor for retry. Inspect `recovery-status` before resuming. Private session startup and `catch-up` continue to refuse active scans.

### Evidence from disposable databases

- `TestCaptureDeepReorg` uses legacy and v3 tries, 67 signed synthetic blocks per branch, a three-block finalized prefix and eight batches of eight competing blocks. A child exits with the final eight captures durable before execution commits, or with execution committed while the writer is blocked. The parent reopens both databases, checks execution progress, transaction position and the trie root, and replays the uncommitted batch when necessary. Pending proofs stay unpublished.
- The parent unwinds 64 blocks to the finalized boundary and applies the replacement branch. After publishing 32 replacements and reopening, a source returning the displaced branch must fail without retiring candidates. The canonical source then finishes publication. Read-only checks verify all 67 account and slot proofs and reject all 64 displaced headers.
- `TestRecoverProcessExit` uses the recorded launch fixtures with simulated finality. It exits before and after a scan cursor commit, then in separate runs before and after publication commits. On restart the cursor, checkpoint and pending queue must agree. A retry completes the scan, retains the queued tip for advancement and verifies the resulting proofs against the recording.
- Additional tests cover an invalid scan height, a damaged base checkpoint during scan resume, a conflicting finalized successor, changes to either pinned header and a scan starting during advancement.

Run the focused checks from the fork root.

```bash
go test -count=1 -run '^TestCapture(DeepReorg|StageFinality|LateSibling)$' ./execution/stagedsync
go test -count=1 -run '^Test(Advance|Recover|Scan|CatchUp|Bootstrap)' ./internal/vbkarchive
```

This completes offline testing for these scenarios. The subprocess exits exercise application crashes on one host. Power loss, live consensus reorgs and continuous production operation remain untested. Keep production capture disabled, retain the existing history and measure historical backfill on disposable archives before planning a cutover.

## Live capture and private RPC

This is an opt-in integration for an isolated, synchronized Ethereum mainnet Erigon instance. Keep the existing pruning floors and full commitment history. A full historical backfill and continuous live validation are still outstanding. Leave production flags and Keeper routing unchanged.

### Start with a prepared archive

1. Complete backfill and bootstrap separately with a trusted reference and a finalized checkpoint. Stop all archive tools. Use the parent directory containing `vbk-mainnet-v1/mdbx.dat`. Keep it outside temporary directories and separate from chaindata. The directory must be on local storage with access limited to trusted users.
2. Check the local node has a canonical, executed finalized header and the same chain as the checkpoint. Keep the checkpoint close to finality. The ancestry limit is 4096 heights and the durable pending queue holds 1024 entries. For large gaps, finish offline catch-up first.
3. Add **both** arguments to the isolated node's existing command, for example `--vbk.archive=/srv/vbk-shadow --vbk.proof.port=9545`. Omitting both keeps the service disabled. Use an unused TCP port from 1 through 65535. No additional public modules are needed.

Startup checks the configured chain ID and genesis hash, opens the archive exclusively, validates the checkpoint against local forkchoice and checks the next candidate. A gap is recoverable. An unfinished scan, full queue, missing checkpoint, unavailable or conflicting finality, invalid candidate or busy port fails startup. A saved unpublished successor must be finalized and is completed before intake starts. This can advance the checkpoint even if a later port bind fails.

### Monitor and compare

Only local clients on the same host should use this unauthenticated listener. Do not expose it with a proxy, port forwarding or a container port mapping. HTTP requires POST to the literal IPv4 address and port, without an Origin header. The listener accepts one request at a time, up to eight calls per batch and 128 KiB per request. A busy listener returns HTTP 503. Use a trusted host.

```bash
curl --fail --silent --show-error --noproxy '*' http://127.0.0.1:9545 \
  -H 'Content-Type: application/json' \
  --data '{"jsonrpc":"2.0","id":1,"method":"vbk_status","params":[]}'
```

- `checkpoint`, `pending` and `pendingFull` describe local durable progress. `writerFailed` reports a terminal intake error. `lastPollUnix`, `state` and `finalized` describe the last completed poll. Zero timestamps mean startup and zero finalized means no successful tip read for that poll.
- Expect `starting`, then `ok` or `catching_up`. A `gap` at the tip can clear after another block finalizes. Investigate persistent gaps, `error`, a stale poll time, a full queue, increasing lag or any writer failure. Inspect Erigon logs for details. Check writer health separately from the last poll result.
- Compare historical `eth_getProof` responses against the regular endpoint at the same finalized block hash. The private handler respects the state floor and validates the canonical header before reading published proofs. Native fallback still serves eligible misses, so a successful response alone cannot demonstrate coverage. Check the checkpoint and run offline shadow verification as well. A published conflict returns an error.
- The endpoint allows only `eth_getProof`, `vbk_getArchivedProof` and `vbk_status`. The archive-only method is described under [Live comparisons](#live-comparisons). It cannot serve the rest of Keeper's RPC traffic. Public HTTP, authenticated APIs and standalone rpcdaemon retain their existing behavior. Remote KV routing remains out of scope.

### Publication and recovery

The canonical applying pipeline attaches a session after startup. Fork validation and block building stay detached. Existing receipt, commitment and complete-block checks apply. The writer accepts provisional proofs without waiting for archive I/O on the execution goroutine.

A single poller runs immediately and every 12 seconds with a 30-second context per poll. It flushes the accepted prefix and advances up to 64 heights. On a missing candidate it can process up to eight additional heights using native local reads, including the already executed tail between bootstrap and startup. The in-process client checks the actual finalized hash, canonical ancestry and execution progress. Recovery uses a separate native proof API and reads changed inventories at transaction zero of a verified finalized successor. The newest missing height waits for a successor. No external RPC URL is used.

Live gap repair saves the proof, retires competing captures and publishes the checkpoint in one MDBX transaction. A canonical candidate arriving during recovery aborts that transaction for normal validation on the next poll. Ordinary queued promotion and offline catch-up retain their existing crash recovery protocol.

On shutdown, Erigon cancels and joins the private readers and poller, drains detached execution, then drains accepted captures before closing the archive. For a terminal writer error, stop the isolated node, run offline recovery status and the appropriate catch-up or scan procedure above, then restart. To disable the service, remove both arguments. Retain the archive for investigation.

### Local verification

```bash
go test -count=1 -run 'TestVBK' ./node/cli ./node/eth
go test -race -count=2 -run 'TestRepairTail|TestCaptureSlotStage|TestArchiveRPCShutdown|TestGetProofArchive' ./internal/vbkarchive ./execution/stagedsync ./rpc/jsonrpc
```

The service fixture uses local MDBX, synthetic canonical headers over the recorded launch root, a simulated native tail proof and a real loopback client. The historical repair fixture exercises a changed root and actual recorded inventory. The Keeper replay above uses real HTTP for proofs and recorded contract reads. None of these tests starts a synchronized live mainnet node.

## Resumable historical sync on etherone

Use the offline CLI beside the existing Erigon service. Leave Erigon and Keeper running with their current settings. Do not add the live capture flags or delete commitment history. The script writes only to a dedicated archive and its logs. The RPC source must be a trusted synced mainnet Erigon with historical proofs, debug storage range and block traces. It uses local HTTP by default.

### Prepare and pilot

From the fork on pleione2, build the CLI only and copy it with the Bash runner. Adjust the SSH destination if necessary. Use a Linux build compatible with etherone.

```bash
mkdir -p build/bin
GOEXPERIMENT=jsonv2 go build -o build/bin/vbk-archive ./cmd/vbk-archive
sha256sum build/bin/vbk-archive scripts/vbk-backfill.sh
scp build/bin/vbk-archive scripts/vbk-backfill.sh etherone:
```

On etherone, compare the hashes. Use the normal data owner. Check that the expected local data filesystem is mounted. The example reserves 128 GiB for other uses and budgets another 80 GiB for the archive. Allow additional capacity for Erigon growth. The reserve is a stop threshold checked before each batch. It cannot prevent concurrent disk use or guarantee an upper bound on a batch.

```bash
cd "$HOME"
sha256sum vbk-archive vbk-backfill.sh
findmnt -T /mnt/ethdata
df -h /mnt/ethdata
mkdir -m 700 /mnt/ethdata/vbk-shadow
bash "$HOME/vbk-backfill.sh" pilot
```

Use a fresh directory for the first pilot. If it already exists, inspect its ownership and contents before resuming. The pilot adds two batches of 128 heights, checks 16 launch proofs for slots 5 and 999, then prints recovery status. Starting empty, expect verified 18273242, pending 0 and checkpoint 0. Repeating the pilot advances the same archive. Check source CPU, disk latency, sync progress and Keeper responsiveness before proceeding.

### Run and monitor

The runner uses Bash, flock, grep, date and tail. It accepts VBK_BIN, VBK_ROOT, VBK_RPC and VBK_RESERVE_GIB overrides. Keep any overrides consistent on restart. Only one process should own the archive.

```bash
root=/mnt/ethdata/vbk-shadow
nohup bash "$HOME/vbk-backfill.sh" run >>"$root/run.log" 2>&1 </dev/null &
echo "Runner PID $!"
tail -n 3 "$root/progress.jsonl"
tail -n 8 "$root/run.log"
df -h "$root"
```

The first pass may take several days. See [the sizing study](vbk-backfill-sizing.md) for measured costs. Each pass uses 512-height batches with a six-minute deadline per batch and a two-second pause between batches. A single batch is serial. Stop if the source falls behind or other consumers are affected. Every attempt requires an explicit false response from eth_syncing before archive ingestion. This check alone cannot detect a stalled node.

The rebuilt CLI defaults to `-sync-retries 5` for sync, including calls from the existing runner. The delays are 5, 10, 20, 40 and 60 seconds. All attempts and waits share the original batch deadline. An interrupt cancels the wait. Each retry checks free space and source readiness, then replays from the durable cursor with the same validation as a manual resume. A retry consumes no extra batch slot and writes no separate progress row. Only a successful batch updates JSONL. Elapsed time includes retries. Inspect run.log for the reason, attempt number and delay. Use `-sync-retries 0` on a direct CLI invocation to disable retries.

The retry list covers a syncing response (true or a progress object with the three block quantities), RPC overload code -32005, HTTP 408/429/500/502/503/504, transport timeouts, connection refusal, reset, broken pipe and interrupted HTTP responses. Malformed complete responses, other RPC errors, wrong network, finality conflicts, invalid proofs, local storage failures and exhausted retries stop the command. Inspect the error before resuming. Never run an unconditional restart loop.

A running binary keeps its original behavior. For a future invocation, build using the earlier instructions, transfer to a new path on the array and compare SHA-256 hashes. Only after the old job exits and the cause of any failure is resolved, select the new executable with `export VBK_BIN=/mnt/ethdata/vbk-shadow/vbk-archive-retry` before running the same background command above. Preserve VBK_ROOT, VBK_RPC and reserve settings. No database conversion is needed. A completed run does not need to be repeated to install the new binary.

The runner makes three passes. The first publishes through the predecessor of the initially pinned finalized header. Newer blocks may have accumulated during the run. The remaining passes each select a fresh target. The script then prints recovery status and compares proofs for 112 heights and 224 storage slots across seven historical ranges. Look for the final completion message. Check actual finality lag again before any subsequent live trial. The live service requires at most 4096 outstanding heights, a clean queue and a successful startup check within 30 seconds. A single missing finalized tip is expected when its successor is still unfinalized.

### Resume and diagnose

Use `kill -TERM PID` with the verified runner PID to stop. Wait for the runner and its child to exit. After any interruption inspect the last error and run

```bash
"$HOME/vbk-archive" -db /mnt/ethdata/vbk-shadow recovery-status
```

Rerun the same background command once the cause is resolved. Keep the same database. Never delete the lock file or edit the cursor. The archive is exclusive during a sync invocation, so use the JSONL progress file while running. A terminal error stops the script. A later restart can safely repeat earlier passes. If tracing is unavailable, investigate first. A small sync without `-incremental` can fetch full verified inventories at changed roots, at potentially higher cost. Stop on header or proof conflicts.

### Command semantics

`vbk-archive -db DIR -rpc URL -incremental -timeout 6m -reserve-gib 128 -batch-pause 2s sync 512 20000` processes up to 20,000 batches, returning early at the pinned target. The first argument accepts 1–4096 heights. The optional batch count defaults to one. A successful bounded call can have `complete=false`. The command defaults to a 16 GiB reserve, a one-second pause and a two-minute batch timeout. Requests have a 30-second HTTP timeout and redirects are rejected.

Each successful batch prints one JSON line. `verified` is the durable scan cursor, `target` the fixed final height of the pass and `finalized` the archive's published checkpoint. `started`, `elapsed_ms` and `free_bytes_before` describe that batch. The progress file is informational. MDBX is authoritative. A failed or interrupted batch may have saved records beyond the cursor. Retrying rechecks those records. The cursor commits only after validating the contiguous headers, account proofs and storage inventory roots. This integrates the bootstrap scan with ingestion. A separate bootstrap invocation is unnecessary. Only the final transaction publishes the pass. A nonempty pending queue requires the separate offline recovery procedure.

### Check progress and verify the completed run

The optional Python 3 checker uses the standard library and the existing CLI. It can be copied separately without restarting the runner. It uses the same VBK_ROOT, VBK_BIN and VBK_RPC defaults. From pleione2 run `scp scripts/vbk-check.py etherone:` and use the following on etherone.

```bash
python3 "$HOME/vbk-check.py" progress
# Only after the final completion line and runner exit
python3 "$HOME/vbk-check.py" verify
```

Progress reads only progress.jsonl and ignores an unfinished final line. It reports age_seconds since the last batch finished. On an incomplete pass older than 600 seconds it sets stale and suppresses the rate and ETA. A target change or idle gap over 600 seconds resets the estimate. Two fresh completed batches are needed to estimate the new rate. Short gaps and normal batch pauses count toward elapsed time. A completed pass can still be followed by more passes or sample checks.

For a process-aware check, copy `scripts/vbk-watch.py` to the Linux host and run `python3 "$HOME/vbk-watch.py"` as the runner owner with access to its process descriptors. It can monitor an existing run immediately. It reads the logs and lock metadata without acquiring the lock or opening MDBX. Exit 1 indicates stopped, stalled or unreadable status. The watchdog never restarts the runner. See [offline backfill alerts](../scripts/vbk-zabbix/README.md#offline-backfill-alerts) for the systemd timer and independent Zabbix template.

Verification expects the combined run.log from the background command above. It checks the three publication summaries, all seven sample summaries, and the checkpoint against the final progress row and recovery status. It rejects active scans, pending captures and unpublished successors. It compares the last 16 published blocks against the source and checks the two recorded Keeper export slots at 18475023. Both lookup calls must report a local archive hit. Shadow alone can compare unpublished records. Verification uses read-only commands and does not copy the archive.

The reported lag is the sampled finalized height minus the published checkpoint. A successful historical check can still leave a lag above the 4096-height live startup limit. Repeat offline sync near rollout. The separate health command also checks for the next candidate. It can report a missing canonical capture immediately after offline sync because the finalized successor has no queued proof. Never infer readiness for pruning or live deployment solely from these samples.

## Live comparisons

Run these checks on an isolated, synchronized node after historical verification and catch-up, with the private service enabled and native commitment history retained. Keep the running backfill binary and database untouched. Build the CLI from the same revision as the candidate node under a separate filename. The reference must serve native mainnet proofs and finalized headers for the full sampled range. Use an independent reference when available.

`vbk_getArchivedProof` takes the same parameters as `eth_getProof` on the private IPv4 loopback listener. It requires a canonical published archive hit and fails if the request would need native fallback. Ordinary private `eth_getProof` retains fallback. Neither the checker nor this CLI mode opens the archive database.

From the fork root, with the candidate service already running, choose a binary path on the data array.

```bash
export VBK_BIN=/mnt/ethdata/vbk-shadow/vbk-archive-live
export VBK_RPC=http://127.0.0.1:8545
export VBK_PROOF_PORT=9545
"$VBK_BIN" -rpc "$VBK_RPC" -timeout 30s live-shadow "$VBK_PROOF_PORT" checkpoint
"$VBK_BIN" -rpc "$VBK_RPC" -timeout 30s live-shadow "$VBK_PROOF_PORT" 18475023 \
  0x642a1098edf9313f44ed951c8179b375c1005f10c6dd407564f5555a8719ed09
python3 scripts/vbk-check.py live
```

Each comparison verifies the native proof against the reference header, compares the strict result by canonical hash and the ordinary result by number, then rechecks the reference header. A missing or failed writer status, full queue, invalid poll state or poll age outside 0–90 seconds stops the check. Published heights can still be compared during `gap` and `catching_up`. Monitor lag and persistent gaps separately.

The Python command checks the checkpoint, one older height rotating by UTC minute across seven 16-block windows, and both recorded Keeper export values at 18475023. It rejects checkpoint regression within a sample. To save successful comparisons on the array and stop at the first failure, run the following in a supervised shell.

```bash
while true; do
  python3 scripts/vbk-check.py live >> /mnt/ethdata/vbk-shadow/live.jsonl || exit 1
  sleep 60
done
```

On failure rerun the individual CLI comparison for diagnostics. Preserve the time, checkpoint, block hash and node logs. Leave native routing and retention intact. Use the [Zabbix setup](../scripts/vbk-zabbix/README.md) for service health and the [retirement plan](vbk-retirement.md) for rehearsal and rollback requirements. Sampled agreement alone cannot establish complete coverage.
