import datetime as dt
from contextlib import closing
import json
import sqlite3
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

from supervisor import SERVICES, Supervisor, iso, private_json, publish, push_summary, valid_destination


NOW = dt.datetime(2026, 10, 10, 12, tzinfo=dt.timezone.utc).timestamp()
DESTINATION = {'server': 'https://ntfy.example', 'topic': 'synthetic-topic', 'token': 'synthetic-token'}


class SupervisorTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.now = NOW
        self.sent = []
        self.config = {'ntfy': DESTINATION, 'credentialExpiries': [
            {'name': 'analytics-read', 'expiresAt': '2026-11-09T00:00:00Z'}]}
        self.supervisor = Supervisor(self.root, self.config, clock=lambda: self.now,
            sender=lambda packet: self.sent.append(dict(packet)) or {'outcome': 'accepted'})
        # The daily digest is tested on its own; here it already went out today.
        self.supervisor.state['digestDay'] = iso(NOW)[:10]
        self.digested = []
        self.spy()

    def spy(self):
        # Records every line sent to the daily digest, in order, before it is grouped.
        original = self.supervisor.collect_digest
        self.supervisor.collect_digest = lambda lines, now: (self.digested.extend(lines), original(lines, now))

    def messages(self):
        # Immediate notices plus digest lines (the summary message itself is not counted twice).
        return [p['message'] for p in self.sent if p.get('title') != 'UOL: resumo do dia (Oracle)'] + self.digested

    def count(self):
        return len(self.messages())

    def healthy(self):
        return {'units': {x: 'active' for x in SERVICES},
                'loop': {'loopAliveAt': iso(self.now)},
                'status': {'sourceStatus': 'empty', 'lastSuccessAt': iso(self.now),
                           'outboxProgress': {'pending': 0}},
                'push': {'status': 'connected', 'observedEpoch': self.now,
                         'eventCount': 0, 'pendingCount': 0, 'payloadBytes': 0},
                'usage': {'lastSample': {'observedAt': iso(self.now),
                          'day': iso(self.now)[:10]}, 'lastPublishedAt': iso(self.now),
                          'lastOutcome': 'published'}}

    def resume(self, sender=None):
        self.supervisor = Supervisor(self.root, self.config, clock=lambda: self.now,
            sender=sender or (lambda packet: self.sent.append(dict(packet)) or {'outcome': 'accepted'}))
        self.spy()

    def recover(self, sources):
        # Different source observations over five uninterrupted minutes.
        for seconds in (1, 120, 120, 60):
            self.now += seconds
            sources['loop']['loopAliveAt'] = iso(self.now)
            sources['push']['observedEpoch'] = self.now
            if sources['status'].get('sourceStatus') in ('found', 'empty'):
                sources['status']['lastSuccessAt'] = iso(self.now)
            sources['usage']['lastSample']['observedAt'] = iso(self.now)
            sources['usage']['lastPublishedAt'] = iso(self.now)
            self.supervisor.run_once(sources)

    def test_no_stories_healthy_is_silent_and_open_recovery_are_once(self):
        self.supervisor.run_once(self.healthy())
        self.assertFalse(self.sent)
        bad = self.healthy()
        bad['status']['sourceStatus'] = 'auth_required'
        self.supervisor.run_once(bad)
        self.assertEqual(self.count(), 1)
        self.now += 120
        self.resume()
        self.supervisor.run_once(bad)
        self.assertEqual(self.count(), 1)
        self.recover(self.healthy())
        self.assertEqual(self.count(), 2)
        self.assertIn('Resolvido', self.sent[-1]['message'])

    def test_suspended_account_gets_a_specific_critical_alert(self):
        bad = self.healthy()
        bad['status']['sourceStatus'] = 'auth_required'
        bad['status']['lastResult'] = {'status': 'auth_required', 'reason': 'account_suspended'}
        self.supervisor.run_once(bad)
        self.assertEqual(len(self.sent), 1)
        self.assertIn('suspensa', self.sent[0]['message'])
        self.assertTrue(self.sent[0]['critical'])

    def test_service_requires_two_consecutive_failures(self):
        bad = self.healthy()
        bad['units'][SERVICES[0]] = 'inactive'
        self.supervisor.run_once(bad)
        self.assertFalse(self.sent)
        self.now += 120
        self.resume()
        self.supervisor.run_once(bad)
        self.assertEqual(len(self.sent), 1)
        self.assertTrue(self.sent[0]['critical'])

    def test_push_connection_needs_ten_continuous_minutes(self):
        # A single reconnect sample must not alert; ten continuous minutes must.
        self.now += 700
        self.supervisor.run_once(self.healthy())
        def sample(status):
            src = self.healthy()
            src['push'].update(status=status, observedEpoch=self.now)
            return self.supervisor.evaluate(src, self.now)
        self.assertNotIn('push_connection', sample('disconnected'))
        self.now += 300
        self.assertNotIn('push_connection', sample('connecting'))
        self.now += 300
        self.assertNotIn('push_connection', sample('connected'))  # a good sample restarts the run
        self.now += 60
        self.assertNotIn('push_connection', sample('disconnected'))
        self.now += 540
        self.assertNotIn('push_connection', sample('disconnected'))
        self.now += 60
        self.assertIn('push_connection', sample('disconnected'))
        # A gap longer than the supervisor cadence (not running) restarts the run.
        self.now += 1800
        self.assertNotIn('push_connection', sample('connecting'))

    def test_push_rejection_survives_restart_and_silence_is_not_recovery(self):
        bad = self.healthy()
        bad['push'].update(diagnosticsStatus='available', diagnostics={
            'frames_rejected_channel': {'count': 1, 'lastEpoch': self.now}})
        self.supervisor.run_once(bad)
        self.assertEqual(self.count(), 1)
        self.now += 120
        self.resume()
        self.supervisor.run_once(bad)
        self.assertEqual(self.count(), 1)
        self.now += 1801
        self.supervisor.state['lastRunAt'] = iso(self.now - 120)
        quiet = self.healthy()
        quiet['push'].update(diagnosticsStatus='available', diagnostics=bad['push']['diagnostics'])
        self.supervisor.run_once(quiet)
        self.assertTrue(self.supervisor.state['incidents']['push_rejections']['active'])
        for name in ('notifications_persisted', 'ack_sent', 'notifications_signalled'):
            quiet['push']['diagnostics'][name] = {'count': 1, 'lastEpoch': self.now}
        self.recover(quiet)
        self.assertEqual(self.count(), 2)
        self.assertFalse(self.supervisor.state['incidents']['push_rejections']['active'])

    def test_push_rejection_requires_known_recent_counter_and_recovery_evidence(self):
        sources = self.healthy()
        sources['push'].update(diagnosticsStatus='available', diagnostics={
            'untrusted_key': {'count': 1, 'lastEpoch': self.now},
            'frames_rejected_json': {'count': 1, 'lastEpoch': self.now + 3600}})
        self.assertNotIn('push_rejections', self.supervisor.evaluate(sources, self.now))
        self.assertFalse(self.supervisor.can_recover('push_rejections', sources, self.now))
        sources['push']['diagnostics']['frames_rejected_json']['lastEpoch'] = self.now - 10
        self.assertIn('push_rejections', self.supervisor.evaluate(sources, self.now))
        for name in ('notifications_persisted', 'ack_sent', 'notifications_signalled'):
            sources['push']['diagnostics'][name] = {'count': 1, 'lastEpoch': self.now}
        self.assertTrue(self.supervisor.can_recover('push_rejections', sources, self.now))
        sources['push']['diagnosticsStatus'] = 'legacy_unavailable'
        self.assertFalse(self.supervisor.can_recover('push_rejections', sources, self.now))

    def test_unresolved_signal_alerts_once_and_requires_exact_settlement_for_recovery(self):
        sources = self.healthy()
        sources['status']['pushSettlement'] = {'status': 'unresolved', 'exhaustedBatches': 1}
        self.supervisor.run_once(sources)
        self.assertEqual(self.count(), 1)
        self.resume()
        self.supervisor.run_once(sources)
        self.assertEqual(self.count(), 1)
        for settlement in ({}, {'status': 'pending'}, {'status': 'generic_uncertain'}):
            sources['status']['pushSettlement'] = settlement
            self.supervisor.run_once(sources)
            self.assertTrue(self.supervisor.state['incidents']['push_settlement']['active'])
        sources['status']['pushSettlement'] = {'status': 'matched_exact', 'exhaustedBatches': 1}
        self.recover(sources)
        self.assertEqual(self.count(), 2)
        self.assertFalse(self.supervisor.state['incidents']['push_settlement']['active'])

    def test_exhaustion_counter_catches_failure_overwritten_before_supervisor_run(self):
        sources = self.healthy()
        sources['status']['pushSettlement'] = {'status': 'pending', 'exhaustedBatches': 1}
        self.supervisor.run_once(sources)
        self.assertEqual(self.count(), 1)
        self.assertEqual(self.supervisor.state['pushSettlementExhaustedSeen'], 1)
        self.resume()
        self.supervisor.run_once(sources)
        self.assertEqual(self.count(), 1)
        self.assertTrue(self.supervisor.state['incidents']['push_settlement']['active'])
        sources['status']['pushSettlement'] = {'status': 'matched_exact', 'exhaustedBatches': 1}
        self.recover(sources)
        self.assertEqual(self.count(), 2)
        # Both failure and later success may happen between two observations.
        sources['status']['pushSettlement']['exhaustedBatches'] = 2
        self.supervisor.run_once(sources)
        self.assertEqual(self.count(), 3)
        self.assertTrue(self.supervisor.state['incidents']['push_settlement']['active'])
        self.recover(sources)
        self.assertEqual(self.count(), 4)
        self.assertFalse(self.supervisor.state['incidents']['push_settlement']['active'])

    def test_rejection_recovery_does_not_wait_for_or_expire_with_alert_window(self):
        failure_at = self.now
        sources = self.healthy()
        sources['push'].update(diagnosticsStatus='available', diagnostics={
            'frames_rejected_json': {'count': 1, 'lastEpoch': failure_at}})
        self.supervisor.run_once(sources)
        self.assertEqual(self.count(), 1)
        self.now += 10
        sources['push']['observedEpoch'] = self.now
        for name in ('notifications_persisted', 'ack_sent', 'notifications_signalled'):
            sources['push']['diagnostics'][name] = {'count': 1, 'lastEpoch': self.now}
        self.assertNotIn('push_rejections', self.supervisor.evaluate(sources, self.now))
        self.recover(sources)
        self.assertEqual(self.count(), 2)
        self.now = failure_at + 1920
        sources['push']['observedEpoch'] = self.now
        self.resume()
        self.assertTrue(self.supervisor.can_recover('push_rejections', sources, self.now))
        self.assertNotIn('push_rejections', self.supervisor.evaluate(sources, self.now))

    def test_ack_failure_requires_later_persist_ack_and_signal_before_recovery(self):
        failure_at = self.now
        sources = self.healthy()
        sources['push'].update(diagnosticsStatus='available', diagnostics={
            'ack_failed': {'count': 1, 'lastEpoch': failure_at}})
        self.supervisor.run_once(sources)
        self.now += 10
        sources['push']['observedEpoch'] = self.now
        diagnostics = sources['push']['diagnostics']
        diagnostics['notifications_signalled'] = {'count': 1, 'lastEpoch': self.now}
        diagnostics['notifications_persisted'] = {'count': 1, 'lastEpoch': failure_at - 1}
        diagnostics['ack_sent'] = {'count': 1, 'lastEpoch': failure_at - 1}
        self.assertFalse(self.supervisor.can_recover('push_rejections', sources, self.now))
        self.assertIn('push_rejections', self.supervisor.evaluate(sources, self.now))
        diagnostics['ack_sent']['lastEpoch'] = self.now
        self.assertFalse(self.supervisor.can_recover('push_rejections', sources, self.now))
        diagnostics['notifications_persisted']['lastEpoch'] = self.now
        self.recover(sources)
        self.assertEqual(self.count(), 2)
        self.assertFalse(self.supervisor.state['incidents']['push_rejections']['active'])

    def test_unknown_collection_is_not_treated_as_empty_story_weekend(self):
        sources = self.healthy()
        sources['status'].update(sourceStatus='unknown', failures=3,
                                 lastSuccessAt=iso(self.now - 1200))
        self.assertIn('instagram_collection', self.supervisor.evaluate(sources, self.now))
        sources['status']['sourceStatus'] = 'empty'
        self.assertNotIn('instagram_collection', self.supervisor.evaluate(sources, self.now))

    def test_liveness_push_and_metrics_grace_and_freshness(self):
        old = self.healthy()
        old['loop'] = {}
        old['usage'] = {}
        old['push'] = {'status': 'disconnected'}
        self.supervisor.run_once(old)
        self.assertFalse(self.sent)
        self.now += 301
        issues = self.supervisor.evaluate(old, self.now)
        self.assertIn('monitor_loop', issues)
        self.assertNotIn('push_connection', issues)
        self.now += 300
        self.assertIn('push_connection', self.supervisor.evaluate(old, self.now))
        self.now += 1200
        self.assertIn('metrics_stale', self.supervisor.evaluate(old, self.now))

    def test_backlog_progress_resets_stagnation_not_retries(self):
        bad = self.healthy()
        bad['status']['outboxProgress'] = {'pending': 1, 'lastProgressAt': iso(self.now),
                                        'nextRetryAt': iso(self.now + 3600)}
        self.supervisor.run_once(bad)
        self.now += 901
        self.assertIn('delivery_backlog', self.supervisor.evaluate(bad, self.now))
        bad['status']['outboxProgress']['lastProgressAt'] = iso(self.now)
        self.assertNotIn('delivery_backlog', self.supervisor.evaluate(bad, self.now))

    def accounts(self, a='active', b='active', b_read=None):
        status = {'a': {'status': a, 'reads': 3, 'lastSuccessAt': iso(self.now - 600)},
                  'b': {'status': b, 'reads': 2, 'lastSuccessAt': iso(b_read or self.now - 300)}}
        return status

    def test_fallen_account_alerts_at_once_by_name_and_recovers_on_its_own_read(self):
        bad = self.healthy()
        bad['status']['instagramAccounts'] = self.accounts(b='auth_required')
        result = self.supervisor.run_once(bad)
        self.assertEqual(len(self.sent), 1)
        self.assertIn('conta B pediu verificação', self.sent[0]['message'])
        self.assertIn('A conta A segue lendo', self.sent[0]['message'])
        self.assertNotIn('instagram_auth', self.supervisor.state['incidents'])
        self.assertEqual(result['instagramAccounts']['b']['status'], 'auth_required')
        self.assertEqual(result['instagramAccounts']['a']['reads'], 3)
        self.now += 120
        good = self.healthy()
        good['status']['instagramAccounts'] = self.accounts(b_read=self.now)
        self.supervisor.run_once(good)
        self.assertIn('Resolvido', ' '.join(str(x.get('message')) for x in self.supervisor.state['outbox']))
        self.assertFalse(self.supervisor.state['incidents']['instagram_auth:b']['active'])

    def test_logged_out_account_asks_for_a_new_login_in_the_app(self):
        bad = self.healthy()
        accounts = self.accounts(a='auth_required')
        accounts['a']['reason'] = 'invalid_session_file'
        bad['status']['instagramAccounts'] = accounts
        self.supervisor.run_once(bad)
        text = self.sent[0]['message']
        self.assertIn('conta A deslogou', text)
        self.assertIn('Entre de novo no saquettoOS', text)
        self.assertNotIn('pediu verificação', text)

    def test_all_accounts_down_also_says_no_story_is_read(self):
        bad = self.healthy()
        bad['status'].update(sourceStatus='auth_required',
                             instagramAccounts=self.accounts(a='auth_required', b='auth_required'))
        self.supervisor.run_once(bad)
        text = ' | '.join(p['message'] for p in self.sent)
        self.assertIn('todas as contas', text)
        self.assertIn('conta A pediu verificação', text)
        self.assertIn('Nenhuma conta está lendo', text)

    def test_push_only_authentication_alert_closes_after_one_good_read(self):
        # 10/12/2026: in push-only mode reads are hours apart, so a single successful read
        # never became "two newer readings within five minutes" and the alert stayed open.
        bad = self.healthy()
        bad['status']['sourceStatus'] = 'auth_required'
        self.supervisor.run_once(bad)
        self.now += 120
        good = self.healthy()
        good['status']['lastSuccessAt'] = iso(self.now - 60)  # One read, then no more.
        for _ in range(4):
            self.now += 120
            good['loop']['loopAliveAt'] = iso(self.now)
            good['push']['observedEpoch'] = self.now
            self.supervisor.run_once(good)
        self.now += 3600  # Still no other read an hour later: the alert must not reopen or linger.
        good['loop']['loopAliveAt'] = iso(self.now);good['push']['observedEpoch'] = self.now
        self.supervisor.run_once(good)
        self.assertFalse(self.supervisor.state['incidents']['instagram_auth']['active'])

    def test_existing_backlog_age_is_not_reset_by_supervisor_installation(self):
        bad = self.healthy()
        bad['status']['outboxProgress'] = {'pending': 1, 'oldestPendingEpoch': self.now - 3600,
                                        'lastProgressAt': iso(self.now - 1800)}
        self.assertIn('delivery_backlog', self.supervisor.evaluate(bad, self.now))

    def test_unknown_evidence_does_not_close_incident(self):
        bad = self.healthy()
        bad['status']['sourceStatus'] = 'auth_required'
        self.supervisor.run_once(bad)
        missing = self.healthy()
        missing['status'] = {}
        self.now += 120
        self.supervisor.run_once(missing)
        self.assertEqual(len(self.sent), 1)
        self.assertTrue(self.supervisor.state['incidents']['instagram_auth']['active'])
        self.recover(self.healthy())
        self.assertEqual(len(self.sent), 2)

    def test_clock_forward_values_are_not_fresh(self):
        self.now += 1801
        sources = self.healthy()
        sources['loop']['loopAliveAt'] = iso(self.now + 3600)
        sources['push']['observedEpoch'] = self.now + 3600
        sources['usage']['lastSample']['observedAt'] = iso(self.now + 3600)
        issues = self.supervisor.evaluate(sources, self.now)
        self.assertTrue({'monitor_loop', 'metrics_stale'} <= issues.keys())
        # The push alert needs ten continuous minutes of the same bad sample.
        self.assertNotIn('push_connection', issues)
        self.now += 600
        self.assertIn('push_connection', self.supervisor.evaluate(sources, self.now))

    def test_short_metrics_failure_never_alerts_and_gap_restarts_the_run(self):
        bad = self.healthy()
        bad['usage'].update(lastOutcome='failed', lastError='analytics_unavailable')
        self.assertNotIn('metrics_failed', self.supervisor.evaluate(bad, self.now))
        self.now += 3500
        self.assertNotIn('metrics_failed', self.supervisor.evaluate(bad, self.now))
        # A sample gap longer than the continuity limit restarts the clock.
        self.now += 3600
        self.assertNotIn('metrics_failed', self.supervisor.evaluate(bad, self.now))
        # A good sample also resets it.
        self.supervisor.evaluate(self.healthy(), self.now + 60)
        self.assertNotIn('metrics_failed', self.supervisor.state['badRuns'])

    def test_budget_capacity_and_unknown_storage(self):
        bad = self.healthy()
        bad['usage']['budgetState'] = {'optionalWorkDeferred': True,
                                      'warnings': ['rowsWritten', 'storageBytes']}
        bad['push']['payloadBytes'] = int(0.8 * 32 * 1024 * 1024) + 1
        # Optional work deferred by the quota guard heals by itself: no notice before two continuous hours.
        self.assertNotIn('quota_deferred', self.supervisor.evaluate(bad, self.now))
        self.supervisor.state['badRuns']['quota_deferred'] = {
            'since': iso(self.now - 7200), 'lastSeen': iso(self.now - 60)}
        issues = self.supervisor.evaluate(bad, self.now)
        self.assertIn('quota_deferred', issues)
        self.assertIn('quota:storageBytes', issues)
        self.assertIn('capacity:payloadBytes', issues)
        self.assertNotIn('capacity:eventCount', issues)

    def test_fresh_analytics_does_not_hide_missing_ingestion(self):
        self.now += 3601
        sources = self.healthy()
        sources['usage'].update(lastPublishedAt=iso(self.now - 3600),
                                lastOutcome='failed', lastError='ingestion_unavailable')
        issues = self.supervisor.evaluate(sources, self.now)
        self.assertNotIn('metrics_stale', issues)
        self.assertTrue(issues['metrics_unpublished']['critical'])
        self.assertFalse(self.supervisor.can_recover('metrics_unpublished', sources, self.now))
        sources['usage']['lastPublishedAt'] = iso(self.now)
        self.assertNotIn('metrics_unpublished', self.supervisor.evaluate(sources, self.now))
        self.assertTrue(self.supervisor.can_recover('metrics_unpublished', sources, self.now))

    def test_credential_escalation_has_no_false_recovery(self):
        expiry = dt.datetime(2026, 11, 9, tzinfo=dt.timezone.utc).timestamp()
        # 7d goes to the digest; 48h alerts at once; the third notice is the daily reminder of a problem that is still open, not a recovery.
        for remaining, key, notices in [(7 * 86400, '7d', 1), (48 * 3600, '48h', 2), (0, 'expired', 3)]:
            self.now = expiry - remaining
            self.supervisor.state['lastRunAt'] = iso(self.now - 120)
            self.supervisor.run_once(self.healthy())
            self.assertIn('credential:analytics-read:' + key, self.supervisor.state['incidents'])
            self.assertFalse(any('Resolvido' in m or 'Fechou' in m for m in self.messages()))
            self.assertEqual(self.count(), notices)

    def test_quota_and_metrics_go_to_the_daily_summary_not_the_phone(self):
        # 09/12: quota attention, deferral and stale metrics sent five notices in two hours.
        self.supervisor.state['startedAt'] = iso(self.now - 7200)
        bad = self.healthy()
        bad['usage'] = {'lastSample': {'observedAt': iso(self.now - 3600), 'day': iso(self.now)[:10]},
                        'lastPublishedAt': iso(self.now - 3600), 'lastOutcome': 'published'}
        self.supervisor.run_once(bad)
        self.assertIn('metrics_stale', self.supervisor.state['incidents'])
        self.assertFalse(self.sent)
        self.recover(self.healthy())
        self.assertFalse(self.sent)
        self.now += 86400
        self.supervisor.state['lastRunAt'] = iso(self.now - 120)
        self.supervisor.run_once(self.healthy())
        self.assertEqual(len(self.sent), 1)
        summary = self.sent[0]
        self.assertEqual(summary['title'], 'UOL: resumo do dia (Oracle)')
        self.assertFalse(summary['critical'])
        self.assertIn('Nas últimas 24 h:\n• Abriu: Cloudflare: métricas essenciais', summary['message'])
        self.assertIn('• Fechou: Cloudflare: métricas essenciais', summary['message'])
        self.assertEqual(self.supervisor.state['digest'], [])
        # Once a day, and nothing when there is nothing to say.
        self.now += 3600
        self.supervisor.state['lastRunAt'] = iso(self.now - 120)
        self.supervisor.run_once(self.healthy())
        self.now += 86400
        self.supervisor.state['lastRunAt'] = iso(self.now - 120)
        self.supervisor.run_once(self.healthy())
        self.assertEqual(len(self.sent), 1)

    def tick(self, sources, hours=0):
        self.now += hours * 3600 + 120
        sources['loop']['loopAliveAt'] = iso(self.now)
        sources['status']['lastSuccessAt'] = iso(self.now)
        sources['push']['observedEpoch'] = self.now
        sources['usage']['lastSample'] = {'observedAt': iso(self.now), 'day': iso(self.now)[:10]}
        sources['usage']['lastPublishedAt'] = iso(self.now)
        self.supervisor.state['lastRunAt'] = iso(self.now - 120)
        self.supervisor.run_once(sources)

    def test_quiet_phone_warns_and_one_new_signal_closes_it(self):
        sources = self.healthy()
        sources['push']['signals'] = {'lastPhoneEpoch': self.now - 71 * 3600, 'serverStories': 0}
        self.tick(sources)
        self.assertFalse(self.sent)
        self.tick(sources, hours=2)
        self.assertIn('iPhone não dispara há mais de 72 horas', self.digested[-1])
        self.assertFalse(self.sent)
        sources['push']['signals']['lastPhoneEpoch'] = self.now + 60
        self.tick(sources)
        self.assertTrue(self.digested[-1].startswith('Fechou: Stories: o aviso do iPhone'))

    def test_phone_only_signals_never_count_as_server_stories(self):
        path = self.root / 'push.sqlite'
        with closing(sqlite3.connect(path)) as db:
            db.executescript("CREATE TABLE receiver_state(id INTEGER PRIMARY KEY,status TEXT,observed_at INTEGER);"
                "CREATE TABLE push_events(state TEXT,packet BLOB);"
                "CREATE TABLE signals(seq INTEGER PRIMARY KEY,received_at INTEGER,profile TEXT,evidence TEXT);")
            db.execute("INSERT INTO signals VALUES(1,?,'clubeuol',?)",
                       (int(self.now * 1000), json.dumps({'origin': 'external_notification', 'source': 'ios_shortcuts'})))
            db.commit()
        os.chmod(path, 0o600)
        self.supervisor.state['serverStoriesSeen'] = 148
        sources = self.healthy()
        sources['push']['signals'] = push_summary(self.root)['signals']
        self.tick(sources)
        self.assertFalse(self.sent)
        self.assertNotIn('serverStoriesSeen', self.supervisor.state)

    def test_first_server_story_is_announced_once(self):
        sources = self.healthy()
        sources['push']['signals'] = {'lastPhoneEpoch': self.now, 'serverStories': 1}
        self.tick(sources)
        self.tick(sources)
        self.assertEqual(sum('sem depender do iPhone' in x for x in self.messages()), 1)

    def test_exhausted_batch_closes_after_a_later_phone_batch(self):
        self.supervisor.state['incidents']['push_settlement'] = {'message': 'm', 'critical': False, 'active': True,
            'openedAt': iso(self.now - 86400), 'lastNoticeAt': iso(self.now), 'lastFailureAt': iso(self.now - 3600)}
        sources = self.healthy()
        sources['status']['pushSettlement'] = {'status': 'external_hint_processed', 'exhaustedBatches': 0,
                                               'finishedAt': iso(self.now - 7200)}
        self.tick(sources)
        self.assertTrue(self.supervisor.state['incidents']['push_settlement']['active'])
        sources['status']['pushSettlement']['finishedAt'] = iso(self.now)
        self.tick(sources)
        self.assertFalse(self.supervisor.state['incidents']['push_settlement']['active'])

    def test_old_rejections_close_after_a_quiet_week_without_claiming_success(self):
        self.supervisor.state['incidents']['push_rejections'] = {'message': 'm', 'critical': False, 'active': True,
            'openedAt': iso(self.now - 40 * 86400), 'lastNoticeAt': iso(self.now)}
        sources = self.healthy()
        sources['push']['diagnosticsStatus'] = 'available'
        sources['push']['diagnostics'] = {'notifications_ignored_classification': {'count': 6, 'lastEpoch': self.now - 6 * 86400}}
        self.tick(sources)
        self.assertTrue(self.supervisor.state['incidents']['push_rejections']['active'])
        self.tick(sources, hours=25)
        self.assertFalse(self.supervisor.state['incidents']['push_rejections']['active'])
        self.assertIn('Fechou: o receptor do servidor está há 7 dias sem novos descartes.', self.sent[-1]['message'])

    def test_push_summary_reports_phone_and_server_signals(self):
        path = self.root / 'push.sqlite'
        with closing(sqlite3.connect(path)) as db:
            db.executescript("CREATE TABLE receiver_state(id INTEGER PRIMARY KEY,status TEXT,observed_at INTEGER);"
                "CREATE TABLE push_events(state TEXT,packet BLOB);"
                "CREATE TABLE signals(seq INTEGER PRIMARY KEY,received_at INTEGER,profile TEXT,evidence TEXT);"
                # Exact production formats: the relay writes JSON, the receiver a fixed name.
                "INSERT INTO signals VALUES(1,5000,'clubeuol','{\"observedAt\":\"2026-10-16T19:47:15Z\",\"origin\":\"external_notification\",\"source\":\"ios_shortcuts\"}');"
                "INSERT INTO signals VALUES(2,9000,'clubeuol','story_uri');"
                "INSERT INTO signals VALUES(3,99000,'outro','{\"origin\":\"external_notification\"}');")
            db.commit()
        os.chmod(path, 0o600)
        self.assertEqual(push_summary(self.root)['signals'], {'lastPhoneEpoch': 5.0, 'serverStories': 1})

    def test_open_problem_is_repeated_once_a_day(self):
        bad = self.healthy()
        bad['status']['sourceStatus'] = 'auth_required'
        for hours, expected in [(0, 1), (1, 1), (23, 2), (1, 2), (24, 3)]:
            self.now += hours * 3600
            bad['loop']['loopAliveAt'] = iso(self.now)
            bad['push']['observedEpoch'] = self.now
            bad['usage']['lastSample'] = {'observedAt': iso(self.now), 'day': iso(self.now)[:10]}
            bad['usage']['lastPublishedAt'] = iso(self.now)
            self.supervisor.state['lastRunAt'] = iso(self.now - 120)
            self.supervisor.run_once(bad)
            self.assertEqual(self.count(), expected, hours)
        self.assertIn('Continua desde 2026-10-10', self.sent[-1]['message'])

    def test_open_problem_without_recovery_proof_is_repeated_too(self):
        # Production on 30/11: two incidents from October stayed active, silent, with no current signal.
        self.supervisor.state['incidents']['push_settlement'] = {'message': 'Sinal sem confirmação.', 'critical': False,
            'active': True, 'openedAt': iso(self.now - 40 * 86400)}
        # Not urgent: it shows up in the next daily summary as still open, never as a separate notice.
        for hours, expected in [(0, 0), (1, 0), (24, 1)]:
            self.now += hours * 3600
            self.supervisor.state['lastRunAt'] = iso(self.now - 120)
            self.supervisor.run_once(self.healthy())
            self.assertEqual(len(self.sent), expected, hours)
        self.assertEqual(self.sent[0]['title'], 'UOL: resumo do dia (Oracle)')
        self.assertIn('Ainda aberto (nada a fazer agora):\n• Sinal sem confirmação.', self.sent[0]['message'])

    def test_publish_uses_the_private_bridge_envelope(self):
        seen = {}

        class Reply:
            def __enter__(self): return self
            def __exit__(self, *args): return False
            def read(self, size): return b'{"id":"abc"}'

        def open_request(request, timeout):
            seen.update(url=request.full_url, headers=dict(request.header_items()), body=json.loads(request.data))
            return Reply()
        opener = mock.Mock(open=open_request)
        with mock.patch('urllib.request.build_opener', return_value=opener):
            result = publish({'id': '1', 'message': 'linha\nA\x07', 'critical': True}, valid_destination(DESTINATION))
        self.assertEqual(result, {'outcome': 'accepted'})
        self.assertEqual(seen['url'], 'https://ntfy.example/')
        self.assertEqual(seen['headers']['Authorization'], 'Bearer synthetic-token')
        envelope = json.loads(seen['body']['message'])
        self.assertEqual((seen['body']['topic'], envelope['source'], envelope['body']), ('synthetic-topic', 'saquettoos', 'linha\nA'))
        for broken in ({}, {'server': 'https://x', 'topic': 'a/b'}, {'server': 'http://x', 'topic': 't'}):
            with self.assertRaises(ValueError):
                valid_destination(broken)

    def test_whatsapp_services_are_watched(self):
        self.assertIn('beeper-preview-gateway', SERVICES)
        self.assertIn('saquetto-drops', SERVICES)

    def test_notifications_reserve_five_critical_attempts(self):
        self.supervisor.state['publicationAttempts'] = [self.now] * 15
        self.supervisor.queue([('aviso', False)], self.now)
        self.supervisor.flush()
        self.assertFalse(self.sent)
        self.supervisor.queue([('falha crítica', True)], self.now)
        self.supervisor.flush()
        self.assertEqual(len(self.sent), 1)
        self.assertTrue(self.sent[0]['critical'])
        self.supervisor.state['publicationAttempts'] = [self.now] * 20
        self.supervisor.queue([('outra falha', True)], self.now)
        self.supervisor.flush()
        self.assertEqual(len(self.sent), 1)

    def test_retry_after_three_attempts_and_uncertain_crash(self):
        outcomes = [{'outcome': 'retry', 'retryAfter': 600}, {'outcome': 'retry'}, {'outcome': 'retry'}]
        self.supervisor.sender = lambda packet: outcomes.pop(0)
        self.supervisor.queue([('falha', True)], self.now)
        self.supervisor.flush()
        entry = self.supervisor.state['outbox'][0]
        self.assertEqual(entry['due'], self.now + 600)
        self.now += 599
        self.supervisor.flush()
        self.assertEqual(entry['attempts'], 1)
        self.now += 1
        self.supervisor.flush()
        self.assertEqual(entry['due'], self.now + 300)
        self.now += 300
        self.supervisor.flush()
        self.assertEqual(entry['outcome'], 'failed')
        self.assertEqual(entry['attempts'], 3)
        self.supervisor.queue([('interrompida', True)], self.now)
        self.supervisor.state['outbox'][-1]['outcome'] = 'in_flight'
        self.supervisor.save()
        self.resume()
        self.supervisor.flush()
        self.assertEqual(self.supervisor.state['outbox'][-1]['outcome'], 'uncertain')
        self.assertFalse(self.sent)

    def test_retry_after_applies_to_new_incidents_and_survives_restart(self):
        self.supervisor.sender = lambda packet: {'outcome': 'retry', 'retryAfter': 600}
        self.supervisor.queue([('premier', True)], self.now)
        self.supervisor.flush()
        self.now += 120
        self.resume()
        self.supervisor.queue([('second', True)], self.now)
        self.supervisor.flush()
        self.assertFalse(self.sent)
        self.assertEqual(len(self.supervisor.state['publicationAttempts']), 1)
        self.now += 480
        self.supervisor.flush()
        self.assertEqual(len(self.sent), 1)

    def test_gap_after_restart_reported_once(self):
        self.supervisor.run_once(self.healthy())
        self.now += 601
        self.resume()
        self.supervisor.run_once(self.healthy())
        self.assertEqual(self.count(), 1)
        self.assertIn('ficou parada', self.digested[-1])
        self.now += 120
        self.supervisor.run_once(self.healthy())
        self.assertEqual(self.count(), 1)

    def test_ten_flaps_and_restarts_keep_one_episode_until_stable_recovery(self):
        for _ in range(10):
            bad = self.healthy()
            bad['status']['sourceStatus'] = 'auth_required'
            self.supervisor.run_once(bad)
            self.now += 120
            self.resume()
            self.supervisor.run_once(self.healthy())
            self.now += 120
            self.resume()
        self.assertEqual(len(self.sent), 1)
        incident = self.supervisor.state['incidents']['instagram_auth']
        self.assertTrue(incident['active'])
        self.assertEqual(incident['openedAt'], iso(NOW))
        self.recover(self.healthy())
        self.assertEqual(len(self.sent), 2)
        self.assertFalse(incident['active'])

    def test_recovery_requires_distinct_evidence_but_keeps_regular_checks_between_samples(self):
        bad = self.healthy()
        bad['usage'].update(lastOutcome='failed', lastError='analytics_unavailable')
        self.supervisor.state.setdefault('badRuns', {})['metrics_failed'] = {
            'since': iso(self.now - 3600), 'lastSeen': iso(self.now - 60)}
        self.supervisor.run_once(bad)
        self.now += 1
        sources = self.healthy()
        self.supervisor.run_once(sources)
        for _ in range(7):
            self.now += 120
            fresh = self.healthy()
            fresh['usage'] = sources['usage']
            self.resume()
            self.supervisor.run_once(fresh)
        incident = self.supervisor.state['incidents']['metrics_failed']
        self.assertTrue(incident['active'])
        self.assertEqual(incident['recovery']['observations'], 1)
        self.assertEqual(incident['recovery']['lastCheckedAt'], iso(self.now))
        self.now += 60
        self.supervisor.run_once(self.healthy())
        self.assertFalse(incident['active'])
        self.assertEqual(self.count(), 2)

    def test_recovery_gap_and_missing_evidence_reset_the_window(self):
        bad = self.healthy()
        bad['status']['sourceStatus'] = 'auth_required'
        self.supervisor.run_once(bad)
        self.now += 120
        self.supervisor.run_once(self.healthy())
        self.now += 601
        self.resume()
        self.supervisor.run_once(self.healthy())
        incident = self.supervisor.state['incidents']['instagram_auth']
        self.assertTrue(incident['active'])
        self.assertEqual(incident['recovery']['since'], iso(self.now))
        self.now += 120
        missing = self.healthy()
        missing['status'].pop('lastSuccessAt')
        self.supervisor.run_once(missing)
        self.assertNotIn('recovery', incident)
        self.recover(self.healthy())
        self.assertFalse(incident['active'])

    def test_legacy_active_incident_does_not_repeat_alert_on_upgrade(self):
        self.supervisor.state['incidents']['instagram_auth'] = {
            'active': True, 'critical': True, 'openedAt': iso(self.now - 120)}
        self.supervisor.save()
        self.resume()
        bad = self.healthy()
        bad['status']['sourceStatus'] = 'auth_required'
        self.supervisor.run_once(bad)
        self.assertFalse(self.sent)
        self.assertTrue(self.supervisor.state['incidents']['instagram_auth']['criticalQueued'])

    def test_stale_capacity_or_delivery_observations_cannot_start_recovery(self):
        self.now += 2000
        for key in ('capacity:pendingCount', 'delivery_backlog', 'push_settlement'):
            with self.subTest(key=key):
                old = {'active': True, 'openedAt': iso(NOW)}
                sources = self.healthy()
                sources['push']['observedEpoch'] = self.now - 601
                sources['loop']['loopAliveAt'] = iso(self.now - 301)
                sources['status']['pushSettlement'] = {'status': 'matched_exact', 'exhaustedBatches': 0}
                self.assertFalse(self.supervisor.stable_recovery(old, key, sources, self.now))
                self.assertNotIn('recovery', old)

    def test_overflow_preserves_reserved_retry_and_receipt_identities_before_compaction(self):
        self.supervisor.state['publicationAttempts'] = [self.now] * 20
        self.supervisor.state['outbox'] = [
            {'id': str(index), 'message': 'fixture', 'critical': False,
             'createdAt': iso(self.now), 'due': self.now, 'attempts': 1,
             'outcome': 'in_flight' if index == 0 else 'pending' if index == 1 else 'accepted',
             'receipt': 'receipt-' + str(index)} for index in range(101)]
        self.supervisor.save()
        self.resume()
        self.assertEqual(self.supervisor.state['outbox'][0]['outcome'], 'uncertain')
        for _ in range(10):
            self.supervisor.queue([('new unattempted notice', False)], self.now)
        self.supervisor.run_once(self.healthy(), deliver=False)
        self.resume()
        entries = {entry['id']: entry for entry in self.supervisor.state['outbox']}
        for index in range(101):
            self.assertEqual(entries[str(index)]['attempts'], 1)
            self.assertEqual(entries[str(index)]['receipt'], 'receipt-' + str(index))
            self.assertEqual(entries[str(index)]['message'], 'fixture')
        self.assertEqual(entries['0']['outcome'], 'uncertain')
        self.assertEqual(entries['1']['outcome'], 'pending')
        self.assertEqual(len(entries), 102)
        self.supervisor.flush()
        self.assertFalse(self.sent)

    def test_private_files_and_destination_are_enforced(self):
        with self.assertRaises(ValueError):
            Supervisor(self.root, {'ntfy': {'server': 'http://example.com', 'topic': 't'}})
        path = self.root / 'private.json'
        path.write_text('{}')
        os.chmod(path, 0o644)
        with self.assertRaises(ValueError):
            private_json(path)
        os.chmod(path, 0o600)
        self.assertEqual(private_json(path), {})
        alias = self.root / 'alias.json'
        alias.symlink_to(path)
        with self.assertRaises(OSError):
            private_json(alias)

    def test_push_summary_reads_legacy_counts_without_payload_exposure(self):
        import sqlite3
        path = self.root / 'push.sqlite'
        with closing(sqlite3.connect(path)) as db:
            db.executescript('CREATE TABLE receiver_state(id INTEGER,status TEXT,observed_at INTEGER);'
                             'CREATE TABLE push_events(packet TEXT,state TEXT);')
            db.execute('INSERT INTO receiver_state VALUES(1,?,?)', ('connected', self.now * 1000))
            db.execute('INSERT INTO push_events VALUES(?,?)', ('encrypted-test-packet', 'pending'))
            db.commit()
        os.chmod(path, 0o600)
        result = push_summary(self.root)
        self.assertEqual(result['pendingCount'], 1)
        self.assertEqual(result['payloadBytes'], 21)
        self.assertNotIn('packet', result)
        self.assertEqual(result['diagnosticsStatus'], 'legacy_unavailable')

    def test_push_summary_exports_only_allowlisted_diagnostic_counts(self):
        import sqlite3
        path = self.root / 'push.sqlite'
        with closing(sqlite3.connect(path)) as db:
            db.executescript('CREATE TABLE receiver_state(id INTEGER,status TEXT,observed_at INTEGER);'
                             'CREATE TABLE push_events(packet TEXT,state TEXT);'
                             'CREATE TABLE receiver_diagnostics(key TEXT,count INTEGER,last_at INTEGER);')
            db.execute('INSERT INTO receiver_state VALUES(1,?,?)', ('connected', self.now * 1000))
            db.executemany('INSERT INTO receiver_diagnostics VALUES(?,?,?)', [
                ('frames_received', 3, self.now * 1000),
                ('frames_rejected_json', 1, self.now * 1000),
                ('private_fixture_value', 9, self.now * 1000),
                ('notifications_signalled', -1, self.now * 1000)])
            db.commit()
        os.chmod(path, 0o600)
        result = push_summary(self.root)
        self.assertEqual(result['diagnosticsStatus'], 'available')
        self.assertEqual(set(result['diagnostics']), {'frames_received', 'frames_rejected_json'})
        self.assertEqual(result['diagnostics']['frames_received'], {'count': 3, 'lastEpoch': self.now})
        self.assertNotIn('private_fixture_value', json.dumps(result))

    def test_metrics_utc_rollover_grace_bridges_first_45_minutes(self):
        midnight = int(dt.datetime(2026, 12, 2, 0, 0, tzinfo=dt.timezone.utc).timestamp())
        self.supervisor.state['startedAt'] = iso(midnight - 7200)
        sources = self.healthy()
        sources['loop']['loopAliveAt'] = iso(midnight + 120)
        sources['push']['observedEpoch'] = midnight + 120
        sources['usage']['lastSample'] = {
            'day': '2026-12-01',
            'observedAt': iso(midnight - 720),
        }
        sources['usage']['lastPublishedAt'] = iso(midnight - 720)
        issues = self.supervisor.evaluate(sources, midnight + 120)
        self.assertNotIn('metrics_stale', issues)
        self.assertNotIn('metrics_unpublished', issues)
        # Still bridged at the exact 45-minute boundary.
        sources['loop']['loopAliveAt'] = iso(midnight + 45 * 60)
        sources['push']['observedEpoch'] = midnight + 45 * 60
        issues_at_boundary = self.supervisor.evaluate(sources, midnight + 45 * 60)
        self.assertNotIn('metrics_stale', issues_at_boundary)
        self.assertNotIn('metrics_unpublished', issues_at_boundary)
        # Past 45 minutes without a new-day sample, fail closed.
        issues_late = self.supervisor.evaluate(sources, midnight + 45 * 60 + 1)
        self.assertIn('metrics_stale', issues_late)
        self.assertIn('metrics_unpublished', issues_late)

    def test_metrics_utc_rollover_grace_rejects_stale_inconsistent_and_never_recovers(self):
        midnight = int(dt.datetime(2026, 12, 2, 0, 0, tzinfo=dt.timezone.utc).timestamp())
        self.supervisor.state['startedAt'] = iso(midnight - 7200)
        # Stale before midnight (>30 min before 00:00 UTC) gets no rollover grace.
        stale = self.healthy()
        stale['usage']['lastSample'] = {'day': '2026-12-01', 'observedAt': iso(midnight - 2400)}
        stale['usage']['lastPublishedAt'] = iso(midnight - 2400)
        issues_stale = self.supervisor.evaluate(stale, midnight + 120)
        self.assertIn('metrics_stale', issues_stale)
        self.assertIn('metrics_unpublished', issues_stale)
        # Sample claiming yesterday but observed after midnight gets no rollover grace.
        inconsistent = self.healthy()
        inconsistent['usage']['lastSample'] = {'day': '2026-12-01', 'observedAt': iso(midnight + 60)}
        inconsistent['usage']['lastPublishedAt'] = iso(midnight - 600)
        issues_inconsistent = self.supervisor.evaluate(inconsistent, midnight + 120)
        self.assertIn('metrics_stale', issues_inconsistent)
        self.assertNotIn('metrics_unpublished', issues_inconsistent)
        # Previous-day sample during grace is not affirmative evidence of recovery.
        grace = self.healthy()
        grace['usage']['lastSample'] = {'day': '2026-12-01', 'observedAt': iso(midnight - 600)}
        grace['usage']['lastPublishedAt'] = iso(midnight - 600)
        self.assertFalse(self.supervisor.can_recover('metrics_stale', grace, midnight + 120))
        self.assertFalse(self.supervisor.can_recover('metrics_unpublished', grace, midnight + 120))
        # Genuine new-day fresh sample and publication do recover.
        grace['usage']['lastSample'] = {'day': '2026-12-02', 'observedAt': iso(midnight + 100)}
        grace['usage']['lastPublishedAt'] = iso(midnight + 100)
        self.assertTrue(self.supervisor.can_recover('metrics_stale', grace, midnight + 120))
        self.assertTrue(self.supervisor.can_recover('metrics_unpublished', grace, midnight + 120))


    def story_item(self, beeper, story='4048585856841455228', first=None):
        confirmed = {'status': 'confirmed', 'error': ''}
        return {'storyId': story, 'slug': 'qc5-2-ingressos-10-12-vibra-so-paulo-sp',
                'firstSeenEpoch': self.now if first is None else first,
                'targets': {'main': confirmed, 'canal2': confirmed, 'discord': confirmed, 'beeper': beeper}}

    def test_refused_destination_is_named_once_and_is_not_a_backlog(self):
        sources = self.healthy()
        start = self.now
        sources['status']['outboxProgress'] = {'pending': 1, 'lastProgressAt': iso(start),
            'items': [self.story_item({'status': 'held', 'error': 'upstream_http_400'}, first=start)]}
        self.supervisor.run_once(sources)
        self.now += 3600
        sources['loop']['loopAliveAt'] = iso(self.now)
        issues = self.supervisor.evaluate(sources, self.now)
        self.assertNotIn('delivery_backlog', issues)
        refused = issues['delivery_refused:4048585856841455228']
        self.assertTrue(refused['critical'])
        self.assertEqual(refused['message'],
            'Stories: WhatsApp recusou o Story qc5-2-ingressos-10-12-vibra-so-paulo-sp (HTTP 400) e o Worker não '
            'tenta de novo. Já saiu no Telegram, Canal 2 e Discord. Conferir o serviço desse destino na Oracle.')
        self.supervisor.run_once(sources)
        self.assertEqual(sum('recusou' in line for line in self.messages()), 1)
        self.assertFalse(any('parado' in line for line in self.messages()))

    def test_refused_story_closes_only_after_it_leaves_the_export(self):
        sources = self.healthy()
        sources['status']['outboxProgress'] = {'pending': 1, 'lastProgressAt': iso(self.now),
            'items': [self.story_item({'status': 'held', 'error': 'retry_limit_reached'})]}
        self.supervisor.run_once(sources)
        self.assertIn('tentativas esgotadas', self.digested[0])
        sources['status']['outboxProgress'] = {'pending': 0}
        self.recover(sources)
        self.assertTrue(self.supervisor.state['incidents']['delivery_refused:4048585856841455228']['active'])
        sources['status']['outboxProgress'] = {'pending': 0, 'items': []}
        self.recover(sources)
        self.assertFalse(self.supervisor.state['incidents']['delivery_refused:4048585856841455228']['active'])
        self.assertIn('Fechou: o Story recusado saiu da fila', self.digested[-1])
        self.assertFalse(self.sent)

    def test_waiting_destination_is_named_in_the_backlog_alert(self):
        sources = self.healthy()
        sources['status']['outboxProgress'] = {'pending': 1, 'lastProgressAt': iso(self.now - 3600),
            'items': [self.story_item({'status': 'failed_safe', 'error': 'network_error'}, first=self.now - 3600)]}
        issue = self.supervisor.evaluate(sources, self.now)['delivery_backlog']
        self.assertIn('qc5-2-ingressos-10-12-vibra-so-paulo-sp', issue['message'])
        self.assertIn('no WhatsApp', issue['message'])
        # Rows past the exported bound are still counted as waiting.
        sources['status']['outboxProgress']['items'] = []
        sources['status']['outboxProgress']['oldestPendingEpoch'] = self.now - 3600
        self.assertIn('delivery_backlog', self.supervisor.evaluate(sources, self.now))

    def test_installed_code_drift_is_reported_after_a_day_and_resolves(self):
        installed = self.root / 'installed'
        installed.mkdir()
        (installed / 'gateway.js').write_text('old')
        (installed / 'test_gateway.js').write_text('ignored')
        import supervisor as module
        main = {'gateway.js': module.git_blob_sha(installed / 'gateway.js')}
        (installed / 'gateway.js').write_text('older')
        fetches = []
        fetch = lambda repo: fetches.append(repo) or dict(main)
        sources = (str(installed), 'services/x/src'),
        self.supervisor.update_drift(self.now, fetch, sources)
        self.assertEqual(list(self.supervisor.state['codeDrift']['files']), ['services/x/src/gateway.js'])
        self.assertNotIn('code_drift', self.supervisor.evaluate(self.healthy(), self.now))
        self.supervisor.update_drift(self.now + 600, fetch, sources)
        self.assertEqual(len(fetches), 1)  # One comparison a day.
        self.now += 86400
        self.supervisor.update_drift(self.now, fetch, sources)
        issue = self.supervisor.evaluate(self.healthy(), self.now)['code_drift']
        self.assertIn('gateway.js', issue['message'])
        self.assertFalse(issue['critical'])
        self.supervisor.run_once(self.healthy())
        (installed / 'gateway.js').write_text('old')
        self.now += 86400
        self.supervisor.update_drift(self.now, fetch, sources)
        self.supervisor.run_once(self.healthy())
        self.assertIn('Fechou: o código instalado na Oracle voltou a ser igual ao main.', self.sent[-1]['message'])
        self.assertEqual(self.sent[-1]['title'], 'UOL: resumo do dia (Oracle)')

    def test_drift_fetch_failure_retries_hourly_and_warns_after_three_days(self):
        calls = []
        def broken(repo):
            calls.append(repo)
            raise OSError('offline')
        sources = (str(self.root), 'services/x'),
        self.supervisor.update_drift(self.now, broken, sources)
        self.supervisor.update_drift(self.now + 600, broken, sources)
        self.assertEqual(len(calls), 1)
        self.supervisor.update_drift(self.now + 3600, broken, sources)
        self.assertEqual(len(calls), 2)
        self.now += 3 * 86400
        self.assertIn('code_drift_unchecked', self.supervisor.evaluate(self.healthy(), self.now))
        self.supervisor.update_drift(self.now, lambda repo: {}, sources)
        self.assertNotIn('code_drift_unchecked', self.supervisor.evaluate(self.healthy(), self.now))

if __name__ == '__main__':
    unittest.main()
