"""Read-only checks for progress and completed vbk-backfill.sh runs."""

import argparse
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
import subprocess
import sys
from urllib.request import HTTPRedirectHandler, Request, build_opener

FIRST = 18272987
STALE_AFTER = timedelta(seconds=600)
WINDOWS = (FIRST, 18475023, 19330553, 21445685, 23560817, 24575358, 25675949)
SLOTS = tuple(f"0x{key:064x}" for key in (5, 999))
# The two historical export sets from rpc/jsonrpc/testdata/keeper.json.
EXPORTS = {
    "0x642a1098edf9313f44ed951c8179b375c1005f10c6dd407564f5555a8719ed09":
        "0xef4071334c5966826b77556e89e7693a35d882ede767bc82536618496e95b177",
    "0x6a711c282d4e86c0baa22902fef072bbdbefc14dbc561c3514748deb19940406":
        "0x5f84c7779bf484f542a3cdcc182c485352ffcf6230b9c6996a57d646a3139465",
}


def check(condition, message):
    if not condition:
        raise ValueError(message)


def progress(path):
    # Ignore an in-flight unterminated line. Never open MDBX in progress mode.
    last = None
    with path.open() as stream:
        for line in stream:
            if not line.endswith("\n"):
                break
            row = json.loads(line)
            started = datetime.fromisoformat(row["started"].replace("Z", "+00:00"))
            finished = started + timedelta(milliseconds=row["elapsed_ms"])
            if last is None or row["target"] != last["target"] or started - last_finished > STALE_AFTER:
                first_verified = row["verified"]
                first_finished = finished
            last = row
            last_finished = finished
    check(last, "no completed batches")
    remaining = last["target"] - last["verified"]
    check(remaining >= 0, "verified height exceeds target")
    age = datetime.now(timezone.utc) - last_finished
    stale = not last.get("complete", remaining == 0) and age > STALE_AFTER
    report = dict(last, remaining=remaining, age_seconds=max(0, age.total_seconds()), stale=stale)
    elapsed = (last_finished - first_finished).total_seconds()
    added = last["verified"] - first_verified
    if not stale and elapsed > 0 and added > 0 and remaining:
        rate = added / elapsed
        report["heights_per_second"] = round(rate, 2)
        report["estimated_pass_end"] = (last_finished + timedelta(seconds=remaining / rate)).isoformat()
    return report


def sample(first, last):
    count = last - first + 1
    return dict(first=first, last=last, accounts=count, slots=2 * count)


def completed_run(path):
    passes, samples, summaries = [], [], []
    done = active = False
    started = 0
    with path.open() as stream:
        for line in stream:
            if line.startswith("Starting pass 1 at "):
                summaries.clear()
                active = True
            if active and line.startswith(("Starting pass ", "{", "Backfill and samples completed at ")):
                summaries.append(line)
    for line in summaries:
        if line.startswith("Starting pass "):
            started += 1
            check(started == len(passes) + 1 and line.startswith(f"Starting pass {started} at "),
                  "unexpected pass order")
        elif line.startswith("{"):
            row = json.loads(line)
            if "complete" in row:
                check(row["complete"] is True and row["target"] == row["verified"] == row["finalized"],
                      "incomplete pass in run log")
                passes.append(row["target"])
            elif "accounts" in row:
                samples.append(row)
        elif line.startswith("Backfill and samples completed at "):
            done = True
    check(done and started == len(passes) == 3 and passes == sorted(passes), "latest run has not completed three passes")
    check(samples == [sample(n, n + 15) for n in WINDOWS], "missing or inconsistent runner samples")
    return passes[-1]


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def finalized_height(url):
    check(url.startswith(("http://", "https://")), "invalid VBK_RPC")
    body = json.dumps(dict(jsonrpc="2.0", id=1, method="eth_getHeaderByNumber", params=["finalized"]))
    request = Request(url, data=body.encode(), headers={"Content-Type": "application/json"})
    with build_opener(NoRedirect).open(request, timeout=30) as response:
        reply = json.load(response)
        check(reply.get("id") == 1 and "error" not in reply, "finalized header RPC failed")
        return int(reply["result"]["number"], 16)


def verify(root, call):
    checkpoint = completed_run(root / "run.log")
    last = progress(root / "progress.jsonl")
    check(last["complete"] is True and last["verified"] == last["finalized"] == checkpoint
          and last["remaining"] == 0 and checkpoint >= WINDOWS[-1] + 15,
          "progress and run log disagree")
    status = call("recovery-status")
    check(status == dict(checkpoint=checkpoint, nextHeight=checkpoint + 1, pending=0, pendingFull=False),
          "expected published checkpoint with no scan, saved successor or pending captures")
    for first, end, keys in ((checkpoint - 15, checkpoint, SLOTS), (18475023, 18475023, EXPORTS)):
        check(call("shadow", first, end, *keys) == sample(first, end), "unexpected shadow counts")
        proof = call("lookup", end, *keys)
        entries = proof["storageProof"]
        check([x["key"] for x in entries] == list(keys), "unexpected storage keys")
        if end == 18475023:
            check([x["value"] for x in entries] == list(EXPORTS.values()), "Keeper export value mismatch")
    check(call("recovery-status") == status, "archive changed during verification")
    return dict(checkpoint=checkpoint, passes=3, runner_accounts=112, tail_accounts=16,
                keeper_exports=2, local_lookups=2)


def archive_call(root, command, *args):
    binary = os.environ.get("VBK_BIN", str(Path.home() / "vbk-archive"))
    rpc = os.environ.get("VBK_RPC", "http://127.0.0.1:8545")
    result = subprocess.run([binary, "-db", str(root), "-rpc", rpc, "-timeout", "2m",
                             command, *map(str, args)], text=True, capture_output=True, timeout=135)
    if result.returncode:
        # RPC transport errors may contain credentials. Show only the safe arguments.
        invocation = " ".join(map(str, (command, *args)))
        raise ValueError(f"{command} failed, exit {result.returncode}. "
                         f"Inspect locally with vbk-archive -db DIR -rpc URL {invocation}")
    if command == "lookup":
        check("proof source archive" in result.stderr.splitlines(), "lookup did not use the archive")
    return json.loads(result.stdout)


def live_sample(height, keys):
    binary = os.environ.get("VBK_BIN", str(Path.home() / "vbk-archive"))
    rpc = os.environ.get("VBK_RPC", "http://127.0.0.1:8545")
    port = os.environ.get("VBK_PROOF_PORT", "9545")
    result = subprocess.run([binary, "-rpc", rpc, "-timeout", "30s", "live-shadow", port,
                             str(height), *keys], text=True, capture_output=True, timeout=35)
    check(result.returncode == 0, f"live comparison failed at {height}, exit {result.returncode}")
    report = json.loads(result.stdout)
    expected = report["checkpoint"] if height == "checkpoint" else height
    check(report["height"] == expected and expected <= report["checkpoint"] <= report["finalized"],
          "invalid comparison boundary")
    check(len(report["values"]) == len(keys), "unexpected result count")
    return report


def live():
    started = datetime.now(timezone.utc)
    tip = live_sample("checkpoint", SLOTS)
    # Rotate the older sample once per minute over the same historical
    # windows used for the backfill, varying the offset on each cycle.
    minute = int(started.timestamp()) // 60
    height = WINDOWS[minute % len(WINDOWS)] + minute // len(WINDOWS) % 16
    historical = live_sample(height, SLOTS)
    keeper = live_sample(18475023, EXPORTS)
    check(keeper["values"] == list(EXPORTS.values()), "live Keeper export value mismatch")
    check(tip["checkpoint"] <= historical["checkpoint"] <= keeper["checkpoint"],
          "published checkpoint regressed during live sample")
    return dict(started=started.isoformat(), checkpoint=tip["checkpoint"], hash=tip["hash"],
                finalized=tip["finalized"], lag=tip["finalized"] - tip["checkpoint"],
                historical=height, keeper_exports=2, compared=3)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("progress", "verify", "live"))
    mode = parser.parse_args().mode
    if mode == "live":
        return live()
    root = Path(os.environ.get("VBK_ROOT", "/mnt/ethdata/vbk-shadow"))
    if mode == "progress":
        return progress(root / "progress.jsonl")
    report = verify(root, lambda *args: archive_call(root, *args))
    tip = finalized_height(os.environ.get("VBK_RPC", "http://127.0.0.1:8545"))
    check(tip >= report["checkpoint"], "source finality behind checkpoint")
    return dict(report, finalized=tip, lag=tip - report["checkpoint"])


if __name__ == "__main__":
    try:
        print(json.dumps(main()))
    except (ValueError, KeyError, TypeError, OSError, subprocess.TimeoutExpired) as error:
        sys.exit(f"Check failed: {error}")
