import importlib.util
import json
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest import mock

PATH = os.path.join(os.path.dirname(__file__), "..", "ops", "gcp-ready-monitor", "ready-alert.py")
spec = importlib.util.spec_from_file_location("ready_alert", PATH)
monitor = importlib.util.module_from_spec(spec)
spec.loader.exec_module(monitor)

RELEASE = ["dead_letters", "unknown_deliveries", "version_mismatch"]


class ReadyAlertTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.sent = []
        patches = [
            mock.patch.object(monitor, "STATE_FILE", os.path.join(self.folder.name, "state.json")),
            mock.patch.object(monitor, "notify", lambda _id, title, body: self.sent.append((title, body))),
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)

    def run_at(self, minute, state, reasons):
        line = json.dumps({"state": state, "reasons": reasons, "snapshot": {}})
        done = SimpleNamespace(returncode=0, stdout=line + "\n", stderr="")
        with mock.patch.object(monitor.subprocess, "run", return_value=done), \
                mock.patch.object(monitor.time, "time", return_value=1_000_000 + minute * 60), \
                mock.patch("builtins.print"):
            monitor.main()

    def test_release_with_old_pending_items_is_silent(self):
        self.run_at(0, "degraded", ["dead_letters", "unknown_deliveries"])
        self.sent.clear()
        self.run_at(5, "outage", RELEASE)
        self.assertEqual(self.sent, [])
        self.run_at(10, "healthy", [])
        self.assertEqual([title for title, _ in self.sent], ["UOL normalizado"])

    def test_release_during_healthy_period_sends_nothing(self):
        self.run_at(0, "healthy", [])
        self.run_at(5, "outage", ["version_mismatch"])
        self.run_at(10, "healthy", [])
        self.assertEqual(self.sent, [])

    def test_stuck_release_alerts_after_grace_even_if_pending_items_change(self):
        self.run_at(0, "outage", ["version_mismatch"])
        self.run_at(5, "outage", RELEASE)
        self.run_at(10, "outage", ["unknown_deliveries", "version_mismatch"])
        self.assertEqual(self.sent, [])
        self.run_at(15, "outage", RELEASE)
        self.assertEqual(len(self.sent), 1)
        self.assertIn("versão nova sem propagar", self.sent[0][1])
        self.run_at(20, "outage", RELEASE)
        self.assertEqual(len(self.sent), 1)

    def test_worker_failure_during_release_alerts_at_once(self):
        self.run_at(0, "outage", ["scan_stale", "version_mismatch"])
        self.assertEqual(len(self.sent), 1)

    def test_broken_monitor_reports_after_three_failures_and_clears(self):
        failed = SimpleNamespace(returncode=1, stdout="", stderr="boom")
        with mock.patch.object(monitor.subprocess, "run", return_value=failed), mock.patch("builtins.print"):
            with mock.patch.object(monitor.time, "time", return_value=2_000_000):
                for _ in range(5):
                    self.assertEqual(monitor.run(), 1)
        self.assertEqual([title for title, _ in self.sent], ["UOL: monitor com falha"])
        done = SimpleNamespace(returncode=0, stdout=json.dumps({"state": "healthy", "reasons": []}), stderr="")
        with mock.patch.object(monitor.subprocess, "run", return_value=done), mock.patch("builtins.print"):
            self.assertEqual(monitor.run(), 0)
        self.assertFalse(os.path.exists(monitor.STATE_FILE + ".failures"))

    def test_gateway_probe_blip_is_silent(self):
        # One slow gateway probe marks delivery_unconfigured; the next probe is healthy again.
        self.run_at(0, "outage", ["delivery_unconfigured"])
        self.run_at(5, "healthy", [])
        self.assertEqual(self.sent, [])

    def test_gateway_outage_alerts_after_grace_and_recovers(self):
        self.run_at(0, "outage", ["delivery_unconfigured"])
        self.run_at(10, "outage", ["delivery_unconfigured"])
        self.assertEqual(self.sent, [])
        self.run_at(15, "outage", ["delivery_unconfigured"])
        self.assertEqual(len(self.sent), 1)
        self.assertIn("gateway de entrega sem resposta", self.sent[0][1])
        self.run_at(20, "healthy", [])
        self.assertEqual(self.sent[-1][0], "UOL normalizado")

    def test_pending_items_without_release_alert_at_once(self):
        self.run_at(0, "degraded", ["dead_letters"])
        self.assertEqual(len(self.sent), 1)


if __name__ == "__main__":
    unittest.main()
