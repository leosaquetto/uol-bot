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

    def titles(self):
        return [title for title, _ in self.sent]

    def test_release_with_old_pending_items_is_silent(self):
        self.run_at(0, "degraded", ["dead_letters", "unknown_deliveries"])
        self.run_at(5, "outage", RELEASE)
        self.run_at(10, "healthy", [])
        self.run_at(25, "healthy", [])
        self.assertEqual(self.sent, [])

    def test_stuck_release_alerts_once_after_grace_even_if_pending_items_change(self):
        self.run_at(0, "outage", ["version_mismatch"])
        self.run_at(5, "outage", RELEASE)
        self.run_at(10, "outage", ["unknown_deliveries", "version_mismatch"])
        self.assertEqual(self.sent, [])
        self.run_at(15, "outage", RELEASE)
        self.assertEqual(self.titles(), ["UOL: versão nova não assumiu"])
        self.run_at(20, "outage", RELEASE)
        self.assertEqual(len(self.sent), 1)

    def test_degraded_alone_never_notifies(self):
        # 09/12: quota deferral for hours and a critical incident tail; the Worker alerts what needs the owner.
        for minute in range(0, 300, 5):
            self.run_at(minute, "degraded", ["maintenance_deferred"] if minute < 150 else ["critical_incidents"])
        self.run_at(300, "healthy", [])
        self.assertEqual(self.sent, [])
        self.assertTrue(self.history())

    def test_flapping_episode_sends_one_alert_and_one_recovery(self):
        # 09/12 11:05-12:34: degraded and outage alternating sent six notices.
        self.run_at(0, "degraded", ["critical_incidents"])
        self.run_at(10, "outage", ["critical_incidents", "scan_stale"])
        self.run_at(20, "outage", ["critical_incidents", "scan_stale"])
        self.assertEqual(self.sent, [])
        self.run_at(25, "outage", ["critical_incidents", "scan_stale"])
        self.assertEqual(self.titles(), ["UOL: bot com problema"])
        self.run_at(30, "degraded", ["critical_incidents"])
        self.run_at(35, "outage", ["critical_incidents", "scan_stale"])
        self.run_at(40, "healthy", [])
        self.run_at(45, "outage", ["critical_incidents", "scan_stale"])
        self.run_at(50, "healthy", [])
        self.run_at(55, "healthy", [])
        self.assertEqual(len(self.sent), 1)
        self.run_at(60, "healthy", [])
        self.assertEqual(self.titles(), ["UOL: bot com problema", "UOL normalizado"])
        self.assertIn("durou cerca de 50 min", self.sent[-1][1])

    def test_open_episode_reminds_once_a_day(self):
        for minute in range(0, 60 * 25, 5):
            self.run_at(minute, "outage", ["alarm_stale"])
        self.assertEqual(len(self.sent), 2)
        self.assertTrue(self.sent[1][1].startswith("Continua: "))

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

    def test_gateway_probe_blips_are_silent(self):
        self.run_at(0, "outage", ["delivery_unconfigured"])
        self.run_at(5, "healthy", [])
        self.run_at(10, "degraded", ["maintenance_deferred"])
        self.run_at(15, "outage", ["beeper_gateway_unavailable", "maintenance_deferred"])
        self.run_at(20, "degraded", ["maintenance_deferred"])
        self.run_at(25, "outage", ["beeper_gateway_unavailable"])
        self.run_at(30, "healthy", [])
        self.assertEqual(self.sent, [])

    def test_whatsapp_gateway_outage_alerts_after_grace_and_recovers(self):
        self.run_at(0, "outage", ["beeper_gateway_unavailable"])
        self.run_at(10, "outage", ["beeper_gateway_unavailable"])
        self.assertEqual(self.sent, [])
        self.run_at(15, "outage", ["beeper_gateway_unavailable"])
        self.assertEqual(self.titles(), ["UOL: WhatsApp sem resposta"])
        self.assertIn("Telegram e Discord seguem", self.sent[0][1])
        for minute in (20, 25, 30):
            self.run_at(minute, "healthy", [])
        self.assertEqual(self.titles()[-1], "UOL normalizado")

    def history(self):
        try:
            with open(monitor.HISTORY_FILE) as handle:
                return [json.loads(line) for line in handle]
        except FileNotFoundError:
            return []

    def test_unhealthy_runs_keep_the_cause_and_alert_names_it(self):
        self.sources = {"api": {"lastError": "uol_api_http_503", "lastElapsedMs": 10000},
                        "ticketListing": {"lastError": "uol_http_500", "lastElapsedMs": 1200, "failureStreak": 4}}
        for minute in (0, 10, 20, 30):
            self.run_at(minute, "outage", ["critical_incidents", "scan_stale"])
        self.assertEqual(len(self.sent), 1)
        self.assertIn("API: uol_api_http_503", self.sent[0][1])
        self.assertIn("página de ingressos: uol_http_500", self.sent[0][1])
        self.assertIn("4 falhas seguidas", self.sent[0][1])
        self.sources = None
        self.run_at(35, "healthy", [])
        records = self.history()
        self.assertEqual([r["state"] for r in records], ["outage"] * 4 + ["healthy"])
        self.assertEqual(records[0]["sources"]["ticketListing"]["lastError"], "uol_http_500")
        self.assertIsNone(records[-1]["sources"])

    def test_healthy_runs_write_no_history_and_missing_sources_do_not_break_alert(self):
        self.run_at(0, "healthy", [])
        self.run_at(5, "healthy", [])
        self.assertEqual(self.history(), [])
        self.run_at(10, "outage", ["alarm_stale"])
        self.run_at(25, "outage", ["alarm_stale"])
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

    def test_clube_down_alerts_after_thirty_minutes_in_plain_words(self):
        self.sources = {"api": {"lastError": "uol_api_http_500", "lastElapsedMs": 8000},
                        "ticketListing": {"lastError": "timeout", "lastElapsedMs": 20000, "failureStreak": 3}}
        for minute in (0, 10, 25):
            self.run_at(minute, "outage", ["critical_incidents", "scan_stale"])
        self.assertEqual(self.sent, [])
        self.run_at(30, "outage", ["critical_incidents", "scan_stale"])
        title, body = self.sent[0]
        self.assertEqual(title, "UOL: Clube fora do ar")
        self.assertTrue(body.startswith("há 30 min o bot não consegue ler o Clube UOL (API: uol_api_http_500; página de ingressos: timeout)"))
        self.assertIn("Motivos: critical_incidents, scan_stale", body)

    def test_short_clube_outage_and_its_incident_tail_are_silent(self):
        # 09/12 16:11: the Clube answered again within 15 min; the incident tail stays degraded.
        self.sources = {"api": {"lastError": "timeout"}, "ticketListing": {"lastError": "timeout", "failureStreak": 3}}
        self.run_at(0, "outage", ["critical_incidents", "scan_stale"])
        self.run_at(10, "outage", ["critical_incidents", "scan_stale"])
        self.sources = {"api": {"lastError": ""}, "ticketListing": {"lastError": "", "failureStreak": 0}}
        for minute in (15, 20, 25, 30):
            self.run_at(minute, "degraded", ["critical_incidents"])
        self.run_at(35, "healthy", [])
        self.assertEqual(self.sent, [])

    def test_failing_or_unknown_sources_with_worker_failure_alert_after_fifteen_minutes(self):
        self.sources = None
        self.run_at(0, "outage", ["critical_incidents", "scan_stale"])
        self.run_at(10, "outage", ["critical_incidents", "scan_stale"])
        self.assertEqual(self.sent, [])
        self.run_at(15, "outage", ["critical_incidents", "scan_stale"])
        self.assertEqual(self.titles(), ["UOL: bot com problema"])



if __name__ == "__main__":
    unittest.main()
