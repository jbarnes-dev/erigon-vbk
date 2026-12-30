#!/usr/bin/env bash
# Offline mainnet backfill. Run as the owner of the dedicated archive directory.
set -euo pipefail
umask 077
case ${1-} in
    pilot|run) ;;
    *) echo "usage: bash vbk-backfill.sh pilot|run" >&2; exit 2 ;;
esac
bin=${VBK_BIN:-"$HOME/vbk-archive"}
root=${VBK_ROOT:-/mnt/ethdata/vbk-shadow}
rpc=${VBK_RPC:-http://127.0.0.1:8545}
reserve=${VBK_RESERVE_GIB:-128}
[[ -x "$bin" && -d "$root" && -w "$root" ]] || {
    echo "Check binary and writable archive directory: $bin $root" >&2
    exit 1
}
exec 9>"$root/backfill.lock"
flock -n 9 || { echo "Another backfill is running" >&2; exit 1; }
args=(-db "$root" -rpc "$rpc" -timeout 6m)
keys=("$(printf '0x%064x' 5)" "$(printf '0x%064x' 999)")
child=
stop_job() {
    if [[ -n $child ]]; then
        kill -TERM "$child" 2>/dev/null || true
        wait "$child" || true
    fi
    exit 143
}
trap stop_job TERM INT
sync_batches() {
    "$bin" "${args[@]}" -reserve-gib "$reserve" -batch-pause 2s -incremental sync "$1" "$2" >>"$root/progress.jsonl" &
    child=$!
    wait "$child"
    child=
    tail -n 1 "$root/progress.jsonl"
}
if [[ $1 == pilot ]]; then
    sync_batches 128 2
    "$bin" "${args[@]}" shadow 18272987 18273002 "${keys[@]}"
    "$bin" "${args[@]}" recovery-status
    exit 0
fi
# Each completed pass pins the predecessor of a finalized header. Repeat
# against fresh anchors to close the gap accumulated during the first pass.
for pass in 1 2 3; do
    echo "Starting pass $pass at $(date -Is)"
    sync_batches 512 20000
    tail -n 1 "$root/progress.jsonl" | grep -q '"complete":true' || {
        echo "Batch budget reached. Resume with run." >&2
        exit 1
    }
done
"$bin" "${args[@]}" recovery-status
for first in 18272987 18475023 19330553 21445685 23560817 24575358 25675949; do
    "$bin" "${args[@]}" shadow "$first" "$((first+15))" "${keys[@]}"
done
echo "Backfill and samples completed at $(date -Is)"
