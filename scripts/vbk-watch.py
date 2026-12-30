"""Check an offline mainnet backfill via its Linux flock and logs.

Run periodically on the host as a user who can read the runner's logs.
Print one JSON report. Exit 1 for a stopped or stalled runner, or a read error.
"""

import json
import os
from datetime import datetime
from glob import iglob
from pathlib import Path
import time


STALE_SECONDS = 600
# Recovery status and seven shadow checks each have a six-minute timeout.
CHECK_SECONDS = 8 * 360 + 60
DEFAULT_ROOT = "/mnt/ethdata/vbk-shadow"
PASS_START = "Starting pass "
COMPLETED = "Backfill and samples completed at "


def matching_lock(stream, identity):
    for line in stream:
        fields = line.removeprefix("lock:").split()
        if fields[1:4] != ["FLOCK", "ADVISORY", "WRITE"]:
            continue
        major, minor, inode = fields[5].split(":")
        if (int(major, 16), int(minor, 16), int(inode)) == identity:
            return True
    return False


def lock_held(lock):
    identity = os.major(lock.st_dev), os.minor(lock.st_dev), lock.st_ino
    with open("/proc/locks") as stream:
        if matching_lock(stream, identity):
            return True

    # The shell retains FD 9 after flock exits. Its lock may only be visible in fdinfo.
    for path in iglob("/proc/[0-9]*/fdinfo/9"):
        try:
            with open(path) as stream:
                if matching_lock(stream, identity):
                    return True
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
    return False


def timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def batch_finish(row):
    return timestamp(row["started"]) + row["elapsed_ms"] / 1000


def complete_lines(path):
    try:
        with path.open(encoding="utf-8", errors="replace") as stream:
            for line in stream:
                if not line.endswith("\n"):
                    break
                yield line
    except FileNotFoundError:
        return


def run_state(path):
    number = 0
    started = checked_since = completed = None
    for line in complete_lines(path):
        if line.startswith(PASS_START):
            pass_number, date = line[len(PASS_START):].split(" at ", 1)
            number = int(pass_number)
            started = timestamp(date.strip())
            checked_since = completed = None
        elif number and line.startswith(COMPLETED):
            completed = timestamp(line[len(COMPLETED):].strip())
        elif number == 3 and checked_since is None and line.startswith("{"):
            row = json.loads(line)
            if isinstance(row, dict) and row.get("complete") is True:
                checked_since = batch_finish(row)
    return number, started, checked_since, completed


def report(root):
    if not root.is_dir():
        raise FileNotFoundError(root)
    try:
        lock = (root / "backfill.lock").stat()
    except FileNotFoundError:
        lock = None
    held = lock is not None and lock_held(lock)
    number, started, checked_since, completed = run_state(root / "run.log")
    details = {"lock_held": held, "pass": number or None}
    if completed is not None:
        return dict(details, status="completed")

    last = None
    for line in complete_lines(root / "progress.jsonl"):
        last = line
    activity = started
    if activity is None and lock is not None:
        activity = lock.st_mtime
    if last is not None:
        batch = json.loads(last)
        details.update(verified=batch["verified"], target=batch["target"])
        if started is not None and timestamp(batch["started"]) >= started:
            activity = batch_finish(batch)

    if checked_since is not None:
        activity = checked_since
    age = None if activity is None else max(0, int(time.time() - activity))
    checking = checked_since is not None
    limit = CHECK_SECONDS if checking else STALE_SECONDS
    status = "checking" if checking else "running"
    if not held:
        status = "stopped"
    elif age >= limit:
        status = "stalled"
    return dict(details, status=status, age_seconds=age, limit_seconds=limit)


if __name__ == "__main__":
    try:
        result = report(Path(os.environ.get("VBK_ROOT", DEFAULT_ROOT)))
    except (OSError, ValueError, KeyError, TypeError) as error:
        # Runner output can contain credentials from RPC errors.
        result = dict(status="error", error=type(error).__name__)
    print(json.dumps(result))
    raise SystemExit(int(result["status"] in {"stopped", "stalled", "error"}))
