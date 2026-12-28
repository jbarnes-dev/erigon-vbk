# Native BridgeKeeper archive pilot

This standalone command reads a trusted Ethereum mainnet Erigon endpoint. It needs eth and debug, retained historical proofs and Erigon raw storage order. Keep the current fixed pruning settings and commitment files. No Erigon restart, signing key, node database access or Keeper change is required.

## Build and check

From the fork root with the v3.9.0 build toolchain, run

```bash
export GOEXPERIMENT=jsonv2
gofmt -l cmd/vbk-archive/*.go execution/commitment/witness/proof.go
go test -count=1 ./cmd/vbk-archive ./execution/commitment/witness
go build -o ./build/bin/vbk-archive ./cmd/vbk-archive
go tool -modfile=golangci-lint.mod golangci-lint run --config .golangci.yml ./cmd/vbk-archive ./execution/commitment/witness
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
* Backfill uses an inclusive interval and requires a finalized successor. It trusts the source for canonical headers and finality. A known height is skipped after comparing the source header. A changed header or inconsistent neighbor stops capture. No automated unwind.
* A new height requires an account proof against the state root. Each unseen storage root requires a complete debug_storageRangeAt scan at the successor's transaction index zero, up to 128 pages of 1,024 slots. The local trie must match the authenticated storage root. This is an expensive pilot. Avoid a chain-wide run.
* Each height commits its header, account fields, new root marker and shared hash-keyed nodes in one durable MDBX transaction. The offline reader trusts local header anchors, checks node hashes and verifies the reconstructed proofs. Missing heights fail. There is no background ingestion, RPC service or pruning integration.

## Measure the pilot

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
