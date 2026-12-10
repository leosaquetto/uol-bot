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

REAL_FETCH = monitor.fetch_sources
RELEASE = ["dead_letters", "unknown_deliveries", "version_mismatch"]


class ReadyAlertTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.sent = []
        patches = [
            mock.patch.object(monitor, "STATE_FILE", os.path.join(self.folder.name, "state.json")),
            mock.patch.object(monitor, "notify", lambda _id, title, body: self.sent.append((title, body))),
            mock.patch.object(monitor, "HISTORY_FILE", os.path.join(self.folder.name, "history.jsonl")),
            mock.patch.object(monitor, "fetch_sources", lambda: self.sources),
        ]
        self.sources = None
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

    def test_whatsapp_gateway_probe_blips_are_silent(self):
        # 09/12 night: quota deferral with two isolated slow probes to the WhatsApp gateway.
        self.run_at(0, "degraded", ["maintenance_deferred"])
        self.run_at(5, "outage", ["beeper_gateway_unavailable", "maintenance_deferred"])
        self.run_at(10, "degraded", ["maintenance_deferred"])
        self.run_at(15, "outage", ["beeper_gateway_unavailable"])
        self.run_at(20, "healthy", [])
        self.assertEqual(self.sent, [])

    def test_whatsapp_gateway_outage_alerts_after_grace_and_recovers(self):
        self.run_at(0, "outage", ["beeper_gateway_unavailable"])
        self.run_at(10, "outage", ["beeper_gateway_unavailable"])
        self.assertEqual(self.sent, [])
        self.run_at(15, "outage", ["beeper_gateway_unavailable"])
        self.assertEqual(len(self.sent), 1)
        self.assertIn("gateway do WhatsApp sem resposta", self.sent[0][1])
        self.run_at(20, "healthy", [])
        self.assertEqual([title for title, _ in self.sent][-1], "UOL normalizado")

    def test_pending_items_without_release_alert_at_once(self):
        self.run_at(0, "degraded", ["dead_letters"])
        self.assertEqual(len(self.sent), 1)

    def history(self):
        try:
            with open(monitor.HISTORY_FILE) as handle:
                return [json.loads(line) for line in handle]
        except FileNotFoundError:
            return []

    def test_unhealthy_runs_keep_the_cause_and_alert_names_it(self):
        self.sources = {"api": {"lastError": "uol_api_http_503", "lastElapsedMs": 10000},
                        "ticketListing": {"lastError": "uol_http_500", "lastElapsedMs": 1200, "failureStreak": 4}}
        self.run_at(0, "outage", ["critical_incidents", "scan_stale"])
        self.assertEqual(len(self.sent), 1)
        self.assertIn("API: uol_api_http_503", self.sent[0][1])
        self.assertIn("página de ingressos: uol_http_500", self.sent[0][1])
        self.assertIn("4 falhas seguidas", self.sent[0][1])
        self.run_at(5, "outage", ["critical_incidents", "scan_stale"])
        self.sources = None
        self.run_at(10, "healthy", [])
        records = self.history()
        self.assertEqual([r["state"] for r in records], ["outage", "outage", "healthy"])
        self.assertEqual(records[0]["sources"]["ticketListing"]["lastError"], "uol_http_500")
        self.assertIsNone(records[2]["sources"])

    def test_healthy_runs_write_no_history_and_missing_sources_do_not_break_alert(self):
        self.run_at(0, "healthy", [])
        self.run_at(5, "healthy", [])
        self.assertEqual(self.history(), [])
        self.run_at(10, "degraded", ["dead_letters"])
        self.assertEqual(len(self.sent), 1)
        self.assertNotIn("Fontes:", self.sent[0][1])

    def test_fetch_sources_keeps_only_short_codes_and_reads_503_bodies(self):
        import io, urllib.error
        body = json.dumps({"sources": {"api": {"lastError": "uol_http_500", "lastElapsedMs": 5, "secret": "x", "lastSuccessAt": "y" * 200},
                                       "other": {"lastError": "no"}}}).encode()
        error = urllib.error.HTTPError(monitor.READY_URL, 503, "x", {}, io.BytesIO(body))
        with mock.patch.object(monitor.urllib.request, "urlopen", side_effect=error):
            result = REAL_FETCH()
        self.assertEqual(result, {"api": {"lastError": "uol_http_500", "lastElapsedMs": 5}})
        with mock.patch.object(monitor.urllib.request, "urlopen", side_effect=OSError("down")):
            self.assertIsNone(REAL_FETCH())

    def test_history_is_bounded(self):
        with mock.patch.object(monitor, "HISTORY_MAX_BYTES", 2000), mock.patch.object(monitor, "HISTORY_KEEP_LINES", 5):
            for number in range(100):
                monitor.record_history({"n": number, "pad": "x" * 50})
        records = self.history()
        self.assertLessEqual(len(records), 40)
        self.assertEqual(records[-1]["n"], 99)

    def test_clube_down_alert_names_the_clube_in_plain_words(self):
        self.sources = {"api": {"lastError": "uol_api_http_500", "lastElapsedMs": 8000},
                        "ticketListing": {"lastError": "timeout", "lastElapsedMs": 20000, "failureStreak": 3}}
        self.run_at(0, "outage", ["critical_incidents", "scan_stale"])
        title, body = self.sent[0]
        self.assertEqual(title, "UOL: Clube não responde")
        self.assertTrue(body.startswith("O bot não está conseguindo ler o Clube UOL (API: uol_api_http_500; página de ingressos: timeout)"))
        self.assertIn("Motivos: critical_incidents, scan_stale", body)

    def test_incident_tail_after_sources_recover_is_silent_until_it_outlasts_the_grace(self):
        self.sources = {"api": {"lastError": "uol_api_http_500"}, "ticketListing": {"lastError": "timeout", "failureStreak": 3}}
        self.run_at(0, "outage", ["critical_incidents", "scan_stale"])
        self.assertEqual(len(self.sent), 1)
        self.sources = {"api": {"lastError": "", "lastElapsedMs": 900}, "ticketListing": {"lastError": "", "failureStreak": 0}}
        for minute in (5, 10, 15, 20):
            self.run_at(minute, "degraded", ["critical_incidents"])
        self.assertEqual(len(self.sent), 1)
        self.run_at(25, "healthy", [])
        self.assertEqual([title for title, _ in self.sent], ["UOL: Clube não responde", "UOL normalizado"])

    def test_incident_tail_that_never_closes_alerts_after_the_grace(self):
        self.sources = {"api": {"lastError": ""}, "ticketListing": {"lastError": "", "failureStreak": 0}}
        self.run_at(0, "degraded", ["critical_incidents"])
        self.run_at(15, "degraded", ["critical_incidents"])
        self.assertEqual(self.sent, [])
        self.run_at(20, "degraded", ["critical_incidents"])
        self.assertEqual(len(self.sent), 1)
        self.assertIn("incidente do Clube que não fechou", self.sent[0][1])

    def test_critical_incident_with_unknown_or_failing_sources_still_alerts_at_once(self):
        self.sources = None  # older Worker: no way to tell, keep the old behaviour
        self.run_at(0, "degraded", ["critical_incidents"])
        self.assertEqual(len(self.sent), 1)
        self.assertEqual(self.sent[0][0], "UOL: degraded")


if __name__ == "__main__":
    unittest.main()
