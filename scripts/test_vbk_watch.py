import configparser
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
import xml.etree.ElementTree as ET
from datetime import datetime, timezone


WATCH = Path(__file__).with_name("vbk-watch.py")


def timestamp(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


class WatchTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.now = time.time()
        self.lock = (self.root / "backfill.lock").open("w")
        self.addCleanup(self.lock.close)

    def start(self, number, age, mode="a"):
        self.log(f"Starting pass {number} at {timestamp(self.now - age)}", mode)

    def log(self, line, mode="a"):
        with (self.root / "run.log").open(mode) as stream:
            stream.write(line + "\n")

    def batch(self, age, *, complete=False, verified=22030298, elapsed_ms=2000):
        row = json.dumps(dict(started=timestamp(self.now - age), elapsed_ms=elapsed_ms,
                              complete=complete, verified=verified, target=26739548))
        with (self.root / "progress.jsonl").open("a") as stream:
            stream.write(row + "\n")
        return row

    def watch(self, status, *, alert):
        result = subprocess.run(
            [sys.executable, str(WATCH)],
            env=dict(os.environ, VBK_ROOT=str(self.root)),
            capture_output=True, text=True, timeout=5,
        )
        self.assertEqual(result.stderr, "")
        self.assertEqual(result.returncode, int(alert), result.stdout)
        report = json.loads(result.stdout)
        self.assertEqual(report["status"], status, report)
        return report

    def test_timer_and_zabbix_use_success_only_heartbeat(self):
        base = WATCH.parent / "vbk-zabbix"
        units = configparser.ConfigParser()
        units.read([base / "vbk-backfill-watch.service", base / "vbk-backfill-watch.timer"])
        service = units["Service"]
        self.assertEqual(service["Type"], "oneshot")
        self.assertTrue(service["ExecStart"].endswith("/" + WATCH.name))
        self.assertEqual(service["RuntimeDirectoryPreserve"], "yes")
        self.assertEqual(units["Timer"]["OnUnitActiveSec"], "60s")
        path = "/run/" + service["RuntimeDirectory"] + "/healthy"
        self.assertEqual(service["ExecStartPost"], "/usr/bin/touch " + path)
        xml = ET.parse(base / "backfill.xml")
        name = xml.findtext("templates/template/template")
        key = xml.findtext("templates/template/items/item/key")
        self.assertEqual(key, f"vfs.file.time[{path},modify]")
        expr = xml.findtext("triggers/trigger/expression")
        self.assertIn(f"{{{name}:{key}.fuzzytime(240)}}=0", expr)
        self.assertIn(f"or {{{name}:{key}.nodata(5m)}}=1", expr)

    def test_syncing_guard_exit_with_recent_progress(self):
        self.start(1, 100)
        self.batch(30)
        self.log("sync batch 7339: source did not report eth_syncing=false")
        self.assertEqual(self.watch("stopped", alert=True)["verified"], 22030298)

    def test_first_pass_with_no_completed_batch(self):
        fcntl.flock(self.lock, fcntl.LOCK_EX)
        self.start(1, 10)
        self.watch("running", alert=False)
        self.start(1, 610)
        self.watch("stalled", alert=True)

    def test_unrelated_exclusive_lock_does_not_count(self):
        self.start(1, 10)
        with (self.root / "another.lock").open("w") as other:
            fcntl.flock(other, fcntl.LOCK_EX)
            self.watch("stopped", alert=True)

    def test_shell_holds_flock_after_locking_process_exits(self):
        self.start(1, 10)
        shell = 'exec 9>"$1"; flock -n 9 && echo ready && read -r release'
        with subprocess.Popen(
            ["bash", "-c", shell, "runner", str(self.root / "backfill.lock")],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        ) as runner:
            try:
                self.assertEqual(runner.stdout.readline(), "ready\n")
                self.assertTrue(self.watch("running", alert=False)["lock_held"])
            finally:
                runner.communicate("\n", timeout=5)
        self.assertEqual(runner.returncode, 0)
        self.assertFalse(self.watch("stopped", alert=True)["lock_held"])

    def test_stalled_with_lock_held(self):
        fcntl.flock(self.lock, fcntl.LOCK_EX)
        self.start(1, 1000)
        self.batch(610)
        self.watch("stalled", alert=True)
        self.batch(610, elapsed_ms=30000)
        with (self.root / "progress.jsonl").open("a") as stream:
            stream.write('{"started":')
        self.watch("running", alert=False)

    def test_transitions_do_not_reuse_old_batch(self):
        fcntl.flock(self.lock, fcntl.LOCK_EX)
        self.start(1, 3200)
        self.log(self.batch(2200, complete=True))
        self.start(2, 1800)
        self.log(self.batch(1000, complete=True))
        self.start(3, 60)
        self.assertEqual(self.watch("running", alert=False)["pass"], 3)
        os.utime(self.root / "progress.jsonl", None)
        self.start(1, 800)
        self.watch("stalled", alert=True)

    def test_pass_three_batch_alone_does_not_start_shadow_checks(self):
        fcntl.flock(self.lock, fcntl.LOCK_EX)
        self.start(1, 4000)
        self.start(2, 3000)
        self.start(3, 2000)
        self.batch(1000, complete=True)
        self.watch("stalled", alert=True)

    def test_shadow_checks_deadline_and_latest_run_completion(self):
        fcntl.flock(self.lock, fcntl.LOCK_EX)
        self.start(1, 5000)
        self.start(2, 4000)
        self.start(3, 3000)
        self.log(self.batch(2850, complete=True))
        self.watch("checking", alert=False)
        fcntl.flock(self.lock, fcntl.LOCK_UN)
        self.watch("stopped", alert=True)
        fcntl.flock(self.lock, fcntl.LOCK_EX)
        self.start(1, 6500)
        self.start(2, 5500)
        self.start(3, 4000)
        self.log(self.batch(3000, complete=True))
        self.watch("stalled", alert=True)
        self.log(f"Backfill and samples completed at {timestamp(self.now - 30)}")
        fcntl.flock(self.lock, fcntl.LOCK_UN)
        self.watch("completed", alert=False)
        self.start(1, 10)
        self.watch("stopped", alert=True)


if __name__ == "__main__":
    unittest.main()
