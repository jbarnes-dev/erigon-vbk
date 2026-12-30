from datetime import datetime, timedelta, timezone
import io
import json
from pathlib import Path
import runpy
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

script = Path(__file__).with_name("vbk-check.py")
checker = runpy.run_path(str(script))


class CheckTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.end = 26739548
        self.status = dict(checkpoint=self.end, nextHeight=self.end + 1, pending=0, pendingFull=False)
        self.row = dict(target=self.end, verified=self.end, finalized=self.end, complete=True,
                        started="2026-12-30T02:39:40.364848272Z", elapsed_ms=1378)
        self.progress = self.root / "progress.jsonl"
        self.progress.write_text(json.dumps(self.row) + "\n")
        self.log = self.root / "run.log"
        with self.log.open("w") as log:
            for i in range(1, 4):
                print(f"Starting pass {i} at test", file=log)
                print(json.dumps(self.row), file=log)
            for height in checker["WINDOWS"]:
                print(json.dumps(checker["sample"](height, height + 15)), file=log)
            print("Backfill and samples completed at test", file=log)
        fixture = json.loads((script.parents[1] / "rpc/jsonrpc/testdata/keeper.json").read_text())
        self.proofs = fixture["proofs"]

    def call(self, command, *args):
        if command == "recovery-status":
            return self.status
        if command == "shadow":
            return checker["sample"](*args[:2])
        self.assertEqual(command, "lookup")
        if args[0] == 18475023:
            return dict(storageProof=[self.proofs[key]["storageProof"][0] for key in args[1:]])
        self.assertEqual(args[0], self.end)
        return dict(storageProof=[dict(key=key) for key in args[1:]])

    def test_completed(self):
        result = checker["verify"](self.root, self.call)
        self.assertEqual(result["checkpoint"], self.end)
        self.assertEqual(result["keeper_exports"], 2)
        report = self.progress_at(datetime(2026, 12, 31, tzinfo=timezone.utc))
        self.assertFalse(report["stale"])
        self.assertNotIn("estimated_pass_end", report)

    def test_unpublished_and_changed_export(self):
        for key, value in (("pending", 1), ("scan", {}), ("savedNextHash", "0x01"), ("checkpoint", 0)):
            with patch.dict(self.status, {key: value}), self.assertRaises(ValueError):
                checker["verify"](self.root, self.call)
        next(iter(self.proofs.values()))["storageProof"][0]["value"] = "0x0"
        with self.assertRaisesRegex(ValueError, "export value"):
            checker["verify"](self.root, self.call)

    def test_resume_after_exhausted_budget(self):
        failed = json.dumps(dict(self.row, complete=False))
        self.log.write_text("Starting pass 1 at old\n" + failed + "\n" + self.log.read_text())
        self.assertEqual(checker["verify"](self.root, self.call)["passes"], 3)

    def test_new_run_invalidates_previous_success(self):
        with self.log.open("a") as stream:
            print("Starting pass 1 at test", file=stream)
        with self.assertRaisesRegex(ValueError, "three passes"):
            checker["verify"](self.root, self.call)

    def test_fallback(self):
        response = subprocess.CompletedProcess([], 0, "{}", "proof source rpc\n")
        with patch.object(subprocess, "run", return_value=response), self.assertRaisesRegex(ValueError, "archive"):
            checker["archive_call"](self.root, "lookup", self.end)

    def test_live(self):
        live = checker["live"]
        values = [p["storageProof"][0]["value"] for p in self.proofs.values()]
        tip = dict(checkpoint=self.end, finalized=self.end + 1, hash="0xab")
        export = dict(tip, values=values)
        sample = Mock(side_effect=[tip, tip, export])
        with patch.dict(live.__globals__, {"live_sample": sample}):
            result = live()
        self.assertEqual(result["lag"], 1)
        self.assertEqual(result["compared"], 3)
        self.assertEqual(sample.call_args_list[-1].args[0], 18475023)
        for middle, last in [(dict(tip, checkpoint=self.end-1), export),
                             (tip, dict(export, values=["0x0", "0x0"]))]:
            with patch.dict(live.__globals__, {"live_sample": Mock(side_effect=[tip, middle, last])}):
                with self.assertRaises(ValueError):
                    live()

    def test_live_has_no_database_argument(self):
        args = ["checkpoint", checker["SLOTS"]]
        payload = dict(checkpoint=self.end, height=self.end, finalized=self.end + 1,
                       values=["0x1", "0x0"])
        response = subprocess.CompletedProcess([], 0, json.dumps(payload), "")
        with patch.object(subprocess, "run", return_value=response) as run:
            checker["live_sample"](*args)
            self.assertNotIn("-db", run.call_args.args[0])
            self.assertIn("live-shadow", run.call_args.args[0])
            response.returncode = 1
            with self.assertRaises(ValueError):
                checker["live_sample"](*args)

    def test_finalized_header(self):
        opener = Mock()
        read = checker["finalized_height"]
        with patch.dict(read.__globals__, {"build_opener": lambda *args: opener}):
            opener.open.return_value = io.BytesIO(b'{"id":1,"result":{"number":"0x10"}}')
            self.assertEqual(read("http://127.0.0.1:8545"), 16)
            request = opener.open.call_args.args[0]
            self.assertEqual(request.get_method(), "POST")
            body = json.loads(request.data)
            self.assertEqual(body["params"], ["finalized"])
            self.assertEqual(body["method"], "eth_getHeaderByNumber")
            opener.open.return_value = io.BytesIO(b'{"id":1,"error":{"code":-1}}')
            with self.assertRaisesRegex(ValueError, "RPC failed"):
                read("http://127.0.0.1:8545")

    def progress_at(self, now):
        progress = checker["progress"]
        clock = Mock(wraps=datetime)
        clock.now.return_value = now
        with patch.dict(progress.__globals__, {"datetime": clock}):
            return progress(self.progress)

    def test_progress_with_partial_line(self):
        first = dict(self.row, verified=self.end - 1024, complete=False, finalized=0,
                     started="2026-12-30T02:39:30.364848272Z")
        last = dict(self.row, verified=self.end - 512, complete=False, finalized=0)
        self.progress.write_text(json.dumps(first) + "\n" + json.dumps(last) + "\n{")
        report = self.progress_at(datetime(2026, 12, 30, 2, 39, 42, tzinfo=timezone.utc))
        self.assertEqual(report["remaining"], 512)
        self.assertEqual(report["heights_per_second"], 51.2)

    def test_progress_excludes_restart_downtime(self):
        stopped = datetime(2026, 12, 30, 8, 21, 5, tzinfo=timezone.utc)
        restarted = stopped + timedelta(hours=15, minutes=24)
        rows = [
            dict(self.row, started=(end - timedelta(seconds=3)).isoformat(), elapsed_ms=3000,
                 verified=height, complete=False, finalized=0)
            for end, height in (
                (stopped - timedelta(seconds=5), 22029786),
                (stopped, 22030298),
                (restarted, 22030810),
                (restarted + timedelta(seconds=4), 22031322),
            )
        ]
        self.progress.write_text("".join(json.dumps(row) + "\n" for row in rows[:2]))
        report = self.progress_at(stopped + timedelta(seconds=600))
        self.assertFalse(report["stale"])
        self.assertEqual(report["heights_per_second"], 102.4)
        report = self.progress_at(stopped + timedelta(seconds=601))
        self.assertTrue(report["stale"])
        self.assertEqual(report["age_seconds"], 601)
        self.assertNotIn("heights_per_second", report)
        self.assertNotIn("estimated_pass_end", report)

        with self.progress.open("a") as stream:
            print(json.dumps(rows[2]), file=stream)
        report = self.progress_at(restarted)
        self.assertFalse(report["stale"])
        self.assertNotIn("estimated_pass_end", report)

        with self.progress.open("a") as stream:
            print(json.dumps(rows[3]), file=stream)
        last = restarted + timedelta(seconds=4)
        report = self.progress_at(last)
        self.assertEqual(report["heights_per_second"], 128)
        self.assertEqual(report["verified"], 22031322)
        self.assertEqual(report["estimated_pass_end"],
                         (last + timedelta(seconds=(self.end - 22031322) / 128)).isoformat())


if __name__ == "__main__":
    unittest.main()
