import json
from pathlib import Path
import re
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

import vbk_status


HERE = Path(__file__).parent
STATUS = {
    "checkpoint": 100, "finalized": 107, "lastPollUnix": 990, "state": "catching_up",
    "pending": 12, "pendingFull": False, "writerFailed": False,
}


class StatusTests(unittest.TestCase):
    def setUp(self):
        self.connection = self.enterContext(patch.object(vbk_status.http.client, "HTTPConnection"))
        self.rpc = self.connection.return_value
        self.response = self.rpc.getresponse.return_value
        self.response.status = 200
        self.envelope = {"jsonrpc": "2.0", "id": 1, "result": dict(STATUS)}
        self.enterContext(patch.object(vbk_status.time, "time", return_value=1000))

    def check(self):
        self.response.read.return_value = json.dumps(self.envelope).encode()
        return vbk_status.check(9545)

    def test_report_and_request(self):
        report = self.check()
        self.assertEqual(report, dict(STATUS, rpcFailed=0, lag=7, pollAge=10,
                                      writerFailed=0, pendingFull=0, pollError=0, gap=0))
        self.connection.assert_called_once_with("127.0.0.1", 9545, timeout=2)
        method, path, body, headers = self.rpc.request.call_args.args
        self.assertEqual((method, path), ("POST", "/"))
        self.assertEqual(headers, {"Content-Type": "application/json"})
        self.assertEqual(json.loads(body), {"jsonrpc": "2.0", "id": 1, "method": "vbk_status", "params": []})
        self.rpc.close.assert_called_once()

    def test_poll_health_and_unknown_lag(self):
        for state, tip, stamp, lag, age, poll_error, gap in (
            ("error", 0, 900, -1, 100, 1, 0),
            ("starting", 0, 0, -1, -1, 0, 0),
            ("gap", 105, 990, 5, 10, 0, 1),
            ("ok", 99, 1001, -1, -1, 0, 0),
        ):
            with self.subTest(state=state):
                self.envelope["result"].update(state=state, finalized=tip, lastPollUnix=stamp,
                                               writerFailed=True, pendingFull=True)
                report = self.check()
                self.assertEqual((report["lag"], report["pollAge"], report["pollError"], report["gap"]),
                                 (lag, age, poll_error, gap))
                self.assertEqual((report["rpcFailed"], report["writerFailed"], report["pendingFull"]), (0, 1, 1))

    def test_bad_http_or_transport(self):
        for code in (301, 503):
            self.response.status = code
            self.assertEqual(self.check()["rpcFailed"], 1)
        self.rpc.getresponse.side_effect = TimeoutError
        self.assertEqual(self.check()["rpcFailed"], 1)
        self.response.read.assert_not_called()

    def test_bad_envelopes(self):
        valid = self.envelope
        for broken in ([], dict(valid, id=True), dict(valid, id=2), dict(valid, jsonrpc="1.0"),
                       dict(valid, error={"code": -32601}), dict(valid, result=None)):
            with self.subTest(broken=broken):
                self.envelope = broken
                self.assertEqual(self.check()["rpcFailed"], 1)
        for body in (b"{", b"\xff", b" " * 16385):
            self.response.read.return_value = body
            self.assertEqual(vbk_status.check(9545)["rpcFailed"], 1)

    def test_bad_status_types(self):
        for change in ({"lastPollUnix": -1}, {"writerFailed": 0}, {"checkpoint": True},
                       {"pending": None}, {"state": "unexpected"}):
            with self.subTest(change=change):
                self.envelope["result"] = dict(STATUS, **change)
                self.assertEqual(self.check()["rpcFailed"], 1)
        del self.envelope["result"]["finalized"]
        self.assertEqual(self.check()["rpcFailed"], 1)

    def test_template_uses_report_for_all_items(self):
        root = ET.parse(HERE / "template.xml")
        self.assertEqual(root.findtext("version"), "5.0")
        template = root.find("templates/template")
        master = template.findtext("items/item/key")
        self.assertTrue((HERE / "vbk_status.conf").read_text().startswith(f"UserParameter={master},"))
        good = self.check()
        self.envelope = {}
        bad = self.check()
        keys = {item.text for item in template.findall("items/item/key")}
        macros = {macro.text for macro in template.findall("macros/macro/macro")}
        self.assertEqual(macros, {"{$VBK.LAG.WARN}", "{$VBK.POLL.MAXAGE}", "{$VBK.PENDING.WARN}"})
        expressions = [trigger.text for trigger in root.findall("triggers/trigger/expression")]
        self.assertEqual(len(expressions), 9)
        for expression in expressions:
            for key in re.findall(r":(erigon\.vbk\.\w+)\.", expression):
                self.assertIn(key, keys)
            for macro in re.findall(r"\{\$[^}]+\}", expression):
                self.assertIn(macro, macros)
        for item in template.findall("items/item[type='DEPENDENT']"):
            self.assertEqual(item.findtext("master_item/key"), master)
            key = item.findtext("preprocessing/step/params")[2:]
            self.assertIn(key, good)
            if key == "rpcFailed":
                self.assertEqual(bad[key], 1)
            else:
                self.assertNotIn(key, bad)
                self.assertEqual(item.findtext("preprocessing/step/error_handler"), "DISCARD_VALUE")

    def test_recovery_requires_success_and_a_cleared_condition(self):
        root = ET.parse(HERE / "template.xml")
        conditions = {
            "private RPC check is failing": (),
            "capture writer failed": ("writerFailed.last()}=0",),
            "archive poll failed": ("pollError.last()}=0",),
            "archive poll is stale": ("pollAge.last()}>=0", "pollAge.last()}<={$VBK.POLL.MAXAGE}"),
            "archive checkpoint is lagging": ("lag.last()}>=0", "lag.last()}<={$VBK.LAG.WARN}"),
            "capture gap persists": ("gap.last()}=0",),
            "pending queue is near capacity": ("pending.last()}<{$VBK.PENDING.WARN}",),
            "pending queue is full": ("pendingFull.last()}=0",),
        }
        for problem, required in conditions.items():
            with self.subTest(problem=problem):
                trigger = root.find(f"triggers/trigger[name='Erigon VBK {problem}']")
                self.assertEqual(trigger.findtext("recovery_mode"), "RECOVERY_EXPRESSION")
                recovery = trigger.findtext("recovery_expression")
                self.assertIn("rpcFailed.last()}=0", recovery)
                for condition in required:
                    self.assertIn(f" and {{Template Erigon VBK Archive:erigon.vbk.{condition}", recovery)


if __name__ == "__main__":
    unittest.main()
