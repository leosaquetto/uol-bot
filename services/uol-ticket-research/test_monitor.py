import datetime as dt
from contextlib import closing
import json
import os
from pathlib import Path
import tempfile
import sqlite3
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import monitor as monitor_module

from monitor import Monitor, MAX_DAILY_REQUESTS, SAFETY_PERIOD, StorageUsageWorker, run, ticket_link


class MonitorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)
        self.now = 1791585600
        self.m = Monitor(self.path, {}, clock=lambda: self.now)
        (self.path/'session.json').write_text(json.dumps({'user_agent':'fixture-agent'}))
        self.addCleanup(self.m.db.close)

    def story(self, ticket=True):
        iso = lambda offset: dt.datetime.fromtimestamp(self.now+offset,dt.timezone.utc).isoformat()
        return {'storyId':'4004391581161830448','publishedAt':iso(-60),'expiresAt':iso(3600),
                'destinations':['https://clube.uol.com.br/campanhasdeingresso/pQg-teatro' if ticket else 'https://clube.uol.com.br/fotoregistro/pO8-foto'],
                'imageUrl':'https://instagram.example.fbcdn.net/v/t.jpg?sig=fake', 'imageWidth':828,'imageHeight':1472,
                'imageBase64':'/9j/4A==','imageMime':'image/jpeg'}

    def result(self, story=None):
        return {'checkedAt':'2026-10-09T19:39:26+00:00','status':'found','requests':2,
                'stories':[story or self.story()], 'reason':'','duration_ms':900,'body_bytes':100}

    def media(self, p, ua):
        return {'imageBase64':'/9j/4A==','imageMime':'image/jpeg'}

    def push(self, sequence, status='connected', story_id='default'):
        path=self.path/'push.sqlite'
        with closing(sqlite3.connect(path)) as db:
            db.executescript('''CREATE TABLE IF NOT EXISTS signals(seq INTEGER PRIMARY KEY, profile TEXT,story_id TEXT,received_at INTEGER);
                CREATE TABLE IF NOT EXISTS receiver_state(id INTEGER PRIMARY KEY,status TEXT,observed_at INTEGER);''')
            db.execute('INSERT OR IGNORE INTO signals VALUES(?,?,?,?)',
                       (sequence,'clubeuol',self.story()['storyId'] if story_id == 'default' else story_id,self.now*1000))
            db.execute('INSERT OR REPLACE INTO receiver_state VALUES(1,?,?)',(status,self.now*1000))
            db.commit()
        os.chmod(path,0o600)

    def proof(self):
        return {'signalSequence':1,'storyId':self.story()['storyId'],'browserClosed':True,
                'observedAt':dt.datetime.fromtimestamp(self.now,dt.timezone.utc).isoformat()}

    def test_only_campaigns_queued_and_current_story_eligible(self):
        self.m.record(self.result(self.story(False)))
        self.assertEqual(self.m.db.execute('SELECT count(*) FROM outbox').fetchone()[0],0)
        self.m.record(self.result())
        self.assertEqual(self.m.db.execute('SELECT count(*) FROM outbox').fetchone()[0],1)

    def test_restarts_and_refreshed_image_never_repeat_delivered(self):
        self.m.record(self.result())
        calls=[]
        def send(c,p):
            calls.append(p)
            return {'ok':True,'status':'delivered','targets':{n:{'status':'confirmed'} for n in ('main','canal2','discord','beeper')}}
        self.m.flush(send,self.media)
        other=Monitor(self.path,{},clock=lambda:self.now)
        self.addCleanup(other.db.close)
        story=self.story();story['imageUrl']+='2'
        other.record(self.result(story));other.flush(send,self.media)
        self.assertEqual(len(calls),1)

    def test_unknown_send_not_repeated_but_other_destinations_can_retry(self):
        self.m.record(self.result())
        calls=[]
        def unknown(c,p):
            calls.append(p)
            return {'ok':True,'status':'unknown','targets':{'main':{'status':'unknown'}}}
        self.m.flush(unknown,self.media)
        self.now+=3600
        self.m.flush(unknown,self.media)
        self.assertEqual(len(calls),1)

    def test_missing_image_is_held_and_expiration_not_sent(self):
        story=self.story();story['imageUrl']=''
        self.m.record(self.result(story))
        calls=[]
        self.m.flush(lambda c,p:calls.append(p))
        self.assertEqual(calls,[])
        self.now+=3601;self.m.flush(lambda c,p:calls.append(p))
        self.assertEqual(self.m.state['outbox'],{'expired':1})

    def test_poll_crash_keeps_interval_and_rolling_budget(self):
        self.assertTrue(self.m.reserve_poll())
        restart=Monitor(self.path,{},clock=lambda:self.now)
        self.addCleanup(restart.db.close)
        self.assertFalse(restart.reserve_poll())
        self.now+=121
        restart.db.execute('INSERT INTO polls VALUES(?,?,NULL)',(self.now,MAX_DAILY_REQUESTS))
        restart.db.commit()
        self.assertFalse(restart.reserve_poll())

    def test_private_config_accepts_explicit_push_only_mode(self):
        config = {'ingestUrl': monitor_module.INGEST_URL, 'ingestToken': 'a'*64,
                  'pushMode': 'push_only'}
        path = self.path/'config.json'
        path.write_text(json.dumps(config));os.chmod(path, 0o600)
        self.assertEqual(monitor_module.private_config(path)['pushMode'], 'push_only')
        config['pushMode'] = 'unvalidated_mode'
        path.write_text(json.dumps(config))
        with self.assertRaisesRegex(ValueError, 'invalid_push_mode'):
            monitor_module.private_config(path)

    def test_push_only_start_and_expired_legacy_schedule_never_collect_without_signal(self):
        self.m.state.update(sourceStatus='auth_required', nextPoll=self.now+21600,
                            retryNotBefore=self.now+21600, activePollPeriodSeconds=120)
        self.m.save()
        config = {'pushMode': 'push_only'}
        restart = Monitor(self.path, config, clock=lambda:self.now)
        self.addCleanup(restart.db.close)
        self.assertEqual(restart.state['activePollPeriodSeconds'], 0)
        self.assertEqual(restart.state['collectionMode'], 'push_only')
        self.assertEqual(restart.state['sourceStatus'], 'auth_required')
        self.assertEqual(restart.state['retryNotBefore'], self.now+21600)
        with patch('monitor.private_config', return_value=config), \
                patch('monitor.Monitor', return_value=restart), \
                patch('monitor.InstagramClient') as instagram, \
                patch.object(restart, 'publish_health'):
            for elapsed in (0, 21601, 86400):
                self.now += elapsed
                run(self.path, self.path/'config.json', once=True)
            instagram.assert_not_called()
        self.assertEqual(restart.db.execute('SELECT count(*) FROM polls').fetchone()[0], 0)
        saved = json.loads((self.path/'status.json').read_text())
        self.assertEqual(saved['activePollPeriodSeconds'], 0)
        self.assertEqual(saved['sourceStatus'], 'auth_required')

    def test_push_only_empty_then_late_exact_story_is_not_consumed_early(self):
        self.m.config['pushMode'] = 'push_only'
        self.assertFalse(self.m.reserve_poll())
        self.push(1)
        self.assertTrue(self.m.reserve_poll())
        with closing(sqlite3.connect(self.path/'monitor.sqlite')) as db:
            saved = json.loads(db.execute('SELECT value FROM state').fetchone()[0])
            self.assertEqual(saved['pushBatch']['attempts'], 1)
            self.assertEqual(saved['pushBatch']['throughSequence'], 1)
            self.assertEqual(db.execute('SELECT sum(reserved) FROM polls').fetchone()[0], 2)
        empty = self.result();empty.update(status='empty', stories=[])
        self.m.record(empty)
        self.assertEqual(self.m.state.get('consumedSignalSequence', 0), 0)
        self.assertEqual(self.m.state['pushSettlement']['status'], 'pending')
        self.now += 29;self.assertFalse(self.m.reserve_poll())
        self.now += 1;self.assertTrue(self.m.reserve_poll())
        self.m.record(self.result())
        self.assertEqual(self.m.state['consumedSignalSequence'], 1)
        self.assertEqual(self.m.state['pushSettlement']['status'], 'matched_exact')
        self.assertEqual(self.m.state['activePollPeriodSeconds'], 0)
        self.assertEqual(self.m.state['nextPoll'], 0)
        self.now += 86400
        self.assertFalse(self.m.reserve_poll())
        self.assertEqual(self.m.db.execute('SELECT count(*) FROM polls').fetchone()[0], 2)

    def test_push_only_unrelated_story_can_enqueue_without_resolving_exact_signal(self):
        self.m.config['pushMode'] = 'push_only';self.push(1)
        self.assertTrue(self.m.reserve_poll())
        unrelated = self.story();unrelated['storyId'] = '4004391581161830449'
        self.m.record(self.result(unrelated))
        self.assertEqual(self.m.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 1)
        self.assertEqual(self.m.state.get('consumedSignalSequence', 0), 0)
        self.assertEqual(self.m.state['pushSettlement']['exactObserved'], 0)

    def test_push_only_partial_multi_id_snapshot_accumulates_without_requeue(self):
        self.m.config['pushMode'] = 'push_only';self.push(1)
        other = self.story();other['storyId'] = '4004391581161830449'
        self.push(2, story_id=other['storyId'])
        self.assertTrue(self.m.reserve_poll());self.m.record(self.result())
        self.assertEqual(self.m.state.get('consumedSignalSequence', 0), 0)
        self.assertEqual(self.m.state['pushSettlement']['exactObserved'], 1)
        self.now += 30
        self.assertTrue(self.m.reserve_poll());self.m.record(self.result(other))
        self.assertEqual(self.m.state['consumedSignalSequence'], 2)
        self.assertEqual(self.m.state['pushSettlement']['exactObserved'], 2)
        self.assertEqual(self.m.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 2)

    def test_push_only_generic_needs_second_spaced_snapshot_and_stays_uncertain(self):
        self.m.record(self.result())
        self.m.config['pushMode'] = 'push_only';self.push(1, story_id=None)
        self.assertTrue(self.m.reserve_poll())
        new = self.story();new['storyId'] = '4004391581161830449'
        self.m.record(self.result(new))
        self.assertEqual(self.m.state.get('consumedSignalSequence', 0), 0)
        self.now += 59;self.assertFalse(self.m.reserve_poll())
        self.now += 1;self.assertTrue(self.m.reserve_poll())
        self.m.record(self.result(new))
        self.assertEqual(self.m.state['consumedSignalSequence'], 1)
        self.assertEqual(self.m.state['pushSettlement']['status'], 'generic_uncertain')
        self.assertNotIn('verifiedPushProof', self.m.state)
        self.assertFalse(self.m.event_enabled())
        self.assertEqual(self.m.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 2)

    def test_push_only_generic_old_stories_exhaust_instead_of_claiming_match(self):
        self.m.config['pushMode'] = 'push_only';self.push(1, story_id=None)
        old = self.story();old['publishedAt'] = dt.datetime.fromtimestamp(self.now-3600, dt.timezone.utc).isoformat()
        for delay in (0, 60, 60, 120):
            self.now += delay
            self.assertTrue(self.m.reserve_poll());self.m.record(self.result(old))
        self.assertEqual(self.m.state['consumedSignalSequence'], 1)
        self.assertEqual(self.m.state['pushSettlement']['status'], 'unresolved')
        self.assertEqual(self.m.state['pushSettlement']['lastReason'], 'attempt_limit')
        self.assertNotIn('verifiedPushProof', self.m.state)

    def test_push_only_signal_during_collection_remains_pending_after_restart_and_debounce(self):
        self.m.config['pushMode'] = 'push_only';self.push(1)
        self.assertTrue(self.m.reserve_poll())
        self.push(2)
        self.m.record(self.result())
        self.assertEqual(self.m.state['consumedSignalSequence'], 1)
        restart = Monitor(self.path, self.m.config, clock=lambda:self.now)
        self.addCleanup(restart.db.close)
        self.assertFalse(restart.reserve_poll())
        self.now += 16
        self.assertTrue(restart.reserve_poll())
        restart.record(self.result())
        self.assertEqual(restart.state['consumedSignalSequence'], 2)
        self.now += 3600
        self.assertFalse(restart.reserve_poll())

    def test_push_only_crash_keeps_batch_budget_and_original_deadline(self):
        self.m.config['pushMode'] = 'push_only';self.push(1)
        self.assertTrue(self.m.reserve_poll())
        deadline = self.m.state['pushBatch']['deadlineEpoch']
        restart = Monitor(self.path, self.m.config, clock=lambda:self.now)
        self.addCleanup(restart.db.close)
        self.assertFalse(restart.reserve_poll())
        self.now += 30
        self.assertTrue(restart.reserve_poll())
        self.assertEqual(restart.state['pushBatch']['attempts'], 2)
        self.assertEqual(restart.state['pushBatch']['deadlineEpoch'], deadline)
        failed = self.result();failed.update(status='auth_required', stories=[])
        restart.record(failed)
        self.now += 30
        self.assertFalse(restart.reserve_poll())
        self.assertEqual(restart.state.get('consumedSignalSequence', 0), 0)
        self.now = deadline
        self.assertFalse(restart.reserve_poll())
        self.assertEqual(restart.state['consumedSignalSequence'], 1)
        self.assertEqual(restart.state['pushSettlement']['lastReason'], 'settlement_timeout')
        self.assertEqual(restart.state['sourceStatus'], 'auth_required')
        self.assertGreater(restart.state['retryNotBefore'], self.now)
        self.now += 21600
        self.assertFalse(restart.reserve_poll())

    def test_push_only_four_attempts_survive_restart_and_stop_without_periodic_gets(self):
        self.m.config['pushMode'] = 'push_only';self.push(1)
        empty = self.result();empty.update(status='empty', stories=[])
        for index, delay in enumerate((0, 30, 60, 120)):
            self.now += delay
            restart = Monitor(self.path, self.m.config, clock=lambda:self.now)
            self.addCleanup(restart.db.close)
            self.assertTrue(restart.reserve_poll())
            self.assertEqual(restart.state['pushBatch']['attempts'], index+1)
            restart.record(empty)
        self.assertEqual(restart.state['consumedSignalSequence'], 1)
        self.assertEqual(restart.state['pushSettlementExhaustedBatches'], 1)
        self.assertEqual(restart.state['pushSettlement']['status'], 'unresolved')
        for delay in (1, 600, 86400):
            self.now += delay
            self.assertFalse(restart.reserve_poll())
        self.assertEqual(restart.db.execute('SELECT count(*) FROM polls').fetchone()[0], 4)

    def test_push_only_new_signal_does_not_extend_active_batch_or_consume_new_sequence(self):
        self.m.config['pushMode'] = 'push_only';self.push(1)
        self.assertTrue(self.m.reserve_poll())
        deadline = self.m.state['pushBatch']['deadlineEpoch']
        self.now += 599;self.push(2, story_id='4004391581161830449')
        empty = self.result();empty.update(status='empty', stories=[])
        self.m.record(empty)
        self.assertEqual(self.m.state['pushBatch']['deadlineEpoch'], deadline)
        self.assertEqual(self.m.state['pushBatch']['throughSequence'], 1)
        self.now += 1
        self.assertTrue(self.m.reserve_poll())
        self.assertEqual(self.m.state['consumedSignalSequence'], 1)
        self.assertEqual(self.m.state['pushBatch']['throughSequence'], 2)
        self.assertEqual(self.m.state['pushBatch']['attempts'], 1)
        self.assertEqual(self.m.state['pushBatch']['deadlineEpoch'], self.now+600)

    def test_push_only_rate_limit_backoff_outlives_settlement_without_periodic_retry(self):
        self.m.config['pushMode'] = 'push_only';self.push(1)
        self.assertTrue(self.m.reserve_poll())
        limited = self.result();limited.update(status='rate_limited', stories=[], retryAfterSeconds=7200)
        self.m.record(limited)
        self.now += 600
        self.assertFalse(self.m.reserve_poll())
        self.assertEqual(self.m.state['sourceStatus'], 'rate_limited')
        self.assertEqual(self.m.state['consumedSignalSequence'], 1)
        self.now += 7200
        self.assertFalse(self.m.reserve_poll())

    def test_push_only_response_past_deadline_can_enqueue_but_is_not_matched(self):
        self.m.config['pushMode'] = 'push_only';self.push(1)
        self.assertTrue(self.m.reserve_poll())
        self.now += 601
        self.m.record(self.result())
        self.assertEqual(self.m.state['pushSettlement']['status'], 'unresolved')
        self.assertEqual(self.m.state['pushSettlement']['lastReason'], 'settlement_timeout')
        self.assertEqual(self.m.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 1)
        self.assertFalse(self.m.reserve_poll())

    def test_push_only_final_attempt_crash_exhausts_without_resetting_after_restart(self):
        self.m.config['pushMode'] = 'push_only';self.push(1)
        for delay in (0, 30, 60, 120):
            self.now += delay
            self.assertTrue(self.m.reserve_poll())
            # No record(): all four reservations represent crashes before/after HTTP.
        restart = Monitor(self.path, self.m.config, clock=lambda:self.now)
        self.addCleanup(restart.db.close)
        self.assertFalse(restart.reserve_poll())
        self.assertEqual(restart.state['pushSettlement']['status'], 'unresolved')
        self.assertEqual(restart.state['pushSettlement']['attempts'], 4)
        self.assertEqual(restart.db.execute('SELECT count(*) FROM polls').fetchone()[0], 4)

    def test_push_only_generic_baseline_and_expired_exact_story_are_not_matches(self):
        self.m.record(self.result())
        self.m.config['pushMode'] = 'push_only';self.push(1, story_id=None)
        self.assertTrue(self.m.reserve_poll());self.m.record(self.result())
        self.now += 60
        self.assertTrue(self.m.reserve_poll());self.m.record(self.result())
        self.assertEqual(self.m.state['pushSettlement']['status'], 'pending')
        self.now += 600;self.m.reserve_poll()
        self.push(2)
        self.assertTrue(self.m.reserve_poll())
        expired = self.story();expired['expiresAt'] = dt.datetime.fromtimestamp(self.now-1, dt.timezone.utc).isoformat()
        self.m.record(self.result(expired))
        self.assertEqual(self.m.state['pushSettlement']['status'], 'pending')
        self.assertEqual(self.m.state['pushSettlement']['exactObserved'], 0)

    def test_push_only_pending_signal_still_respects_rolling_request_budget(self):
        self.m.config['pushMode'] = 'push_only';self.push(1)
        self.m.db.execute('INSERT INTO polls VALUES(?,?,NULL)', (self.now, MAX_DAILY_REQUESTS))
        self.m.db.commit()
        self.assertFalse(self.m.reserve_poll())
        self.assertEqual(self.m.state['sourceStatus'], 'budget_wait')
        self.assertEqual(self.m.state.get('consumedSignalSequence', 0), 0)
        self.now += 86402
        self.assertTrue(self.m.reserve_poll())

    def test_non_campaign_and_unsafe_urls_rejected(self):
        for bad in ('https://clube.uol.com.br/campanhasdeingresso/pQg-teatro/utilizar',
                    'https://clube.uol.com.br:443/campanhasdeingresso/pQg-teatro',
                    'https://clube.uol.com.br/campanhasdeingresso/pQg-teatro?token=fake',
                    'https://clube.uol.com.br.evil.test/campanhasdeingresso/pQg-teatro'):
            self.assertEqual(ticket_link(bad),'')

    def test_health_failure_and_recovery_published_without_secrets(self):
        self.m.record(self.result())
        sent=[]
        def report(c,p):
            sent.append(p)
            return True
        self.m.publish_health(report);self.m.publish_health(report)
        self.assertEqual(len(sent),1)
        failed=self.result();failed.update(status='auth_required',reason='login_payload',stories=[])
        self.m.record(failed);self.m.publish_health(report)
        self.assertEqual(sent[-1]['sourceStatus'],'auth_required')
        self.assertEqual(set(sent[-1]),{'sourceStatus','observedAt','lastSuccessAt','reason','coverage','pushReceiver','localSessionValidation','accounts'})
        self.assertEqual(sent[-1]['accounts']['a']['loggedOut'],True)
        self.m.record(self.result());self.m.publish_health(report)
        self.assertEqual(len(sent),3)

    def test_suspended_account_keeps_short_backoff_and_publishes_known_reason(self):
        sent=[]
        suspended=self.result();suspended.update(status='auth_required',reason='account_suspended',stories=[])
        self.m.record(suspended);self.m.publish_health(lambda c,p:sent.append(p) or True)
        self.assertEqual(sent[-1]['reason'],'http_auth_required')
        self.assertLessEqual(self.m.state['retryNotBefore']-self.now,3600)
        login=self.result();login.update(status='auth_required',reason='http_auth_required',stories=[])
        self.m.record(login)
        self.assertEqual(self.m.state['retryNotBefore']-self.now,21600)

    def test_local_session_validation_preserves_old_collection_and_never_requests_instagram(self):
        self.m.config['pushMode'] = 'push_only'
        old_result = {'status': 'auth_required', 'reason': 'invalid_session_file', 'requests': 0}
        self.m.state.update(sourceStatus='auth_required', lastResult=old_result.copy(),
                            lastSuccessAt='2026-10-01T00:00:00+00:00', failures=2,
                            retryNotBefore=self.now+21600, nextPoll=0)
        session = {'user_agent': 'fixture-agent', 'cookie_header': 'sessionid=private-session-fixture'}
        path = self.path/'session.json'
        path.write_text(json.dumps(session));os.chmod(path, 0o600)
        with patch('instagram.urllib.request.build_opener') as opener, \
                patch.object(monitor_module.InstagramClient, 'collect') as collect:
            diagnostic = self.m.validate_local_session()
            self.assertEqual(diagnostic['status'], 'valid')
            self.assertEqual(diagnostic['scope'], 'local_file_only')
            self.assertFalse(diagnostic['authenticationVerified'])
            self.assertEqual(diagnostic['checkedAt'], monitor_module.clock_timestamp(self.now))
            self.assertEqual(self.m.state['sourceStatus'], 'auth_required')
            self.assertEqual(self.m.state['lastResult'], old_result)
            self.assertEqual(self.m.state['lastSuccessAt'], '2026-10-01T00:00:00+00:00')
            self.assertEqual(self.m.state['failures'], 2)
            self.assertEqual(self.m.state['retryNotBefore'], self.now+21600)
            self.assertFalse(self.m.reserve_poll())
            sent=[]
            self.m.publish_health(lambda config,payload: sent.append(payload) or True)
            self.assertEqual(sent[0]['localSessionValidation']['status'], 'valid')
            self.assertEqual(sent[0]['sourceStatus'], 'auth_required')
            collect.assert_not_called();opener.assert_not_called()
        encoded = json.dumps(self.m.state)
        self.assertNotIn('private-session-fixture', encoded)
        self.assertEqual(json.loads(path.read_text()), session)
        os.chmod(path, 0o644)
        invalid = self.m.validate_local_session()
        self.assertEqual(invalid['status'], 'invalid')
        self.assertEqual(invalid['reason'], 'insecure_session_file')
        self.assertEqual(self.m.state['lastResult'], old_result)

    def test_media_is_fetched_once_preserved_during_poll_and_removed_after_delivery(self):
        story=self.story();story.pop('imageBase64');story.pop('imageMime')
        self.m.record(self.result(story))
        fetched=[]
        def media(p,ua):
            fetched.append((p['storyId'],ua))
            return {'imageBase64':'/9j/4A==','imageMime':'image/jpeg'}
        self.m.flush(lambda c,p:{'ok':True,'status':'partial'},media)
        self.m.record(self.result(story))
        self.now+=500
        self.m.flush(lambda c,p:{'ok':True,'status':'delivered'},media)
        self.assertEqual(fetched,[(story['storyId'],'fixture-agent')])
        stored=json.loads(self.m.db.execute('SELECT payload FROM outbox').fetchone()[0])
        self.assertNotIn('imageBase64',stored)
        self.assertEqual(self.m.state['mediaRequests'],1)

    def test_event_mode_requires_server_signal_story_snapshot_and_browser_closed_proof(self):
        self.m.config.update(pushMode='event',pushProof=self.proof())
        self.m.record(self.result())
        self.assertEqual(self.m.state['activePollPeriodSeconds'],120)
        self.push(1)
        self.m.config['pushProof']['browserClosed']=False
        self.m.record(self.result())
        self.assertEqual(self.m.state['activePollPeriodSeconds'],120)
        self.m.config['pushProof']['browserClosed']=True
        self.assertTrue(self.m.reserve_poll())
        self.m.record(self.result())
        self.assertEqual(self.m.state['activePollPeriodSeconds'],SAFETY_PERIOD)
        self.assertEqual(self.m.state['consumedSignalSequence'],1)

    def test_old_generic_signal_and_unrelated_current_story_cannot_promote_even_with_cached_proof(self):
        self.push(1,story_id=None)
        self.now += 3600
        proof = self.proof()
        self.m.config.update(pushMode='event',pushProof=proof)
        self.m.state['verifiedPushProof'] = monitor_module.proof_key(proof)
        self.m.record(self.result())
        self.assertFalse(self.m.event_enabled())
        self.assertEqual(self.m.state['activePollPeriodSeconds'],120)
        # The same generic hint still triggers collection, without changing the proof gate.
        self.assertTrue(self.m.reserve_poll())
        self.assertEqual(self.m.state['lastPollTrigger'],'push')
        self.m.record(self.result())
        self.assertEqual(self.m.state['activePollPeriodSeconds'],120)

    def test_exact_proof_rejects_stale_future_and_non_utc_times(self):
        self.push(1);base=self.now
        self.m.state['currentStoryIds']=[self.story()['storyId']]
        iso=lambda at:dt.datetime.fromtimestamp(at,dt.timezone.utc).isoformat()
        cases=[('stale',iso(base+601),base+1000),('before_signal',iso(base-1),base),
               ('future',iso(base+61),base),('naive',iso(base).removesuffix('+00:00'),base),
               ('non_utc',dt.datetime.fromtimestamp(base,dt.timezone(dt.timedelta(hours=1))).isoformat(),base),
               ('invalid','2026-99-99T20:00:00Z',base)]
        for name,observed,now in cases:
            with self.subTest(name=name):
                self.now=now;proof=self.proof();proof['observedAt']=observed
                self.m.config.update(pushMode='event',pushProof=proof)
                self.m.state['verifiedPushProof']=monitor_module.proof_key(proof)
                self.assertFalse(self.m.event_enabled())
        self.now=base+1000;proof=self.proof();proof['observedAt']=iso(base+600)
        self.m.config['pushProof']=proof
        self.assertTrue(self.m.event_enabled())

    def test_exact_proof_rejects_invalid_signal_timestamp_and_wrong_identity(self):
        self.push(1);proof=self.proof();self.m.config.update(pushMode='event',pushProof=proof)
        self.m.state['currentStoryIds']=[proof['storyId']]
        for received in (None,-1,'invalid',float('inf'),(self.now+61)*1000):
            with self.subTest(received=received):
                with closing(sqlite3.connect(self.path/'push.sqlite')) as db:
                    db.execute('UPDATE signals SET received_at=?',(received,));db.commit()
                self.assertFalse(self.m.event_enabled())
        with closing(sqlite3.connect(self.path/'push.sqlite')) as db:
            db.execute('UPDATE signals SET received_at=?,story_id=?',(self.now*1000,'4004391581161830449'));db.commit()
        self.assertFalse(self.m.event_enabled())
        with closing(sqlite3.connect(self.path/'push.sqlite')) as db:
            db.execute('UPDATE signals SET story_id=?',(proof['storyId'],));db.commit()
        proof['signalSequence']=True
        self.assertFalse(self.m.event_enabled())

    def test_verified_exact_proof_survives_story_expiration_and_restart(self):
        proof=self.proof();self.m.config.update(pushMode='event',pushProof=proof)
        self.push(1);self.m.reserve_poll();self.m.record(self.result())
        self.assertTrue(self.m.event_enabled())
        key=self.m.state['verifiedPushProof'];self.now += 2*86400
        other=Monitor(self.path,self.m.config,clock=lambda:self.now)
        self.addCleanup(other.db.close)
        empty=self.result();empty.update(status='empty',stories=[])
        other.record(empty)
        self.assertEqual(other.state['currentStoryIds'],[])
        self.assertEqual(other.state['verifiedPushProof'],key)
        self.assertTrue(other.event_enabled())
        self.assertEqual(other.state['activePollPeriodSeconds'],SAFETY_PERIOD)

    def test_signal_received_during_collection_survives_snapshot_and_restart(self):
        self.m.config.update(pushMode='pilot')
        self.push(1)
        self.assertTrue(self.m.reserve_poll())
        self.push(2)
        self.m.record(self.result())
        self.assertEqual(self.m.state['consumedSignalSequence'],1)
        restart=Monitor(self.path,self.m.config,clock=lambda:self.now)
        self.addCleanup(restart.db.close)
        self.now+=16
        self.assertTrue(restart.reserve_poll())
        restart.record(self.result())
        self.assertEqual(restart.state['consumedSignalSequence'],2)
        self.assertFalse(restart.reserve_poll())

    def test_pending_signal_never_bypasses_authentication_backoff_or_request_budget(self):
        self.m.config['pushMode']='pilot'
        self.push(1)
        self.assertTrue(self.m.reserve_poll())
        failed=self.result();failed.update(status='auth_required',reason='login_payload',stories=[])
        self.m.record(failed)
        self.now+=16;self.push(2)
        self.assertFalse(self.m.reserve_poll())
        self.assertEqual(self.m.state.get('consumedSignalSequence',0),0)
        self.now+=6*3600
        self.m.db.execute('INSERT INTO polls VALUES(?,?,NULL)',(self.now,MAX_DAILY_REQUESTS));self.m.db.commit()
        self.assertFalse(self.m.reserve_poll())
        self.assertEqual(self.m.state['sourceStatus'],'budget_wait')

    def test_disconnected_receiver_preserves_thirty_minute_safety_without_erasing_proof(self):
        self.m.config.update(pushMode='event',pushProof=self.proof())
        self.push(1);self.m.reserve_poll();self.m.record(self.result())
        self.assertEqual(self.m.state['activePollPeriodSeconds'],1800)
        self.now+=121;self.push(1,status='disconnected')
        self.assertFalse(self.m.reserve_poll())
        self.now+=1800
        self.assertTrue(self.m.reserve_poll())
        self.m.record(self.result())
        self.assertEqual(self.m.state['activePollPeriodSeconds'],1800)
        self.assertEqual(self.m.state['consumedSignalSequence'],1)

    def test_signal_reservation_crash_preserves_high_water_and_minimum_interval(self):
        self.m.config['pushMode']='pilot';self.push(1)
        self.assertTrue(self.m.reserve_poll())
        restart=Monitor(self.path,self.m.config,clock=lambda:self.now)
        self.addCleanup(restart.db.close)
        self.assertFalse(restart.reserve_poll())
        self.now+=16
        self.assertTrue(restart.reserve_poll())
        self.assertEqual(restart.state['reservedSignalSequence'],1)

    def test_upgrading_old_authentication_state_preserves_existing_backoff(self):
        self.m.state.update(sourceStatus='auth_required',nextPoll=self.now+6*3600)
        self.m.state.pop('retryNotBefore',None);self.m.save();self.push(1)
        restart=Monitor(self.path,{'pushMode':'pilot'},clock=lambda:self.now)
        self.addCleanup(restart.db.close)
        self.assertFalse(restart.reserve_poll())

    # Two Instagram accounts (owner, 10/12/2026): turns, immediate failover, quick return.
    def two_accounts(self, mode='push_only'):
        self.m.db.close()
        self.m = Monitor(self.path, {'pushMode': mode, 'instagramAccounts': ['a', 'b']}, clock=lambda: self.now)
        self.addCleanup(self.m.db.close)
        (self.path/'session-b.json').write_text(json.dumps({'user_agent': 'fixture-agent-b'}))
        return self.m

    def auth_failed(self):
        failed = self.result();failed.update(status='auth_required', reason='login_payload', stories=[], requests=2)
        return failed

    def test_two_accounts_take_turns_reading(self):
        m = self.two_accounts(mode='poll')
        used = []
        for _ in range(4):
            self.assertTrue(m.reserve_poll())
            used.append(m.state['reservedAccount'])
            self.assertEqual(m.session_path().name, 'session.json' if used[-1] == 'a' else 'session-b.json')
            m.record(self.result())
            self.now += 131
        self.assertEqual(used, ['a', 'b', 'a', 'b'])
        self.assertEqual({k: v['reads'] for k, v in m.state['instagramAccounts'].items()}, {'a': 2, 'b': 2})
        saved = json.loads((self.path/'status.json').read_text())
        self.assertEqual(saved['instagramAccounts']['b']['status'], 'active')

    def test_challenged_account_hands_the_same_signal_to_the_other_at_once(self):
        m = self.two_accounts()
        self.push(1)
        self.assertTrue(m.reserve_poll())
        self.assertEqual(m.state['reservedAccount'], 'a')
        m.record(self.auth_failed())
        self.assertEqual(m.state['instagramAccounts']['a']['status'], 'auth_required')
        self.assertEqual(m.state['instagramAccounts']['a']['blockedUntil'], self.now+6*3600)
        self.assertNotEqual(m.state['sourceStatus'], 'auth_required')
        # Same tick, no 6 h wait: the other account reads, and the failed read spent no attempt.
        self.assertTrue(m.reserve_poll())
        self.assertEqual(m.state['reservedAccount'], 'b')
        self.assertEqual(m.state['pushBatch']['attempts'], 1)
        m.record(self.result())
        self.assertEqual(m.state['sourceStatus'], 'found')
        self.assertEqual(m.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 1)
        # The fallen account stays out of the turn while the other keeps reading.
        self.now += 120;self.push(2, story_id=None)
        self.assertTrue(m.reserve_poll())
        self.assertEqual(m.state['reservedAccount'], 'b')

    def test_both_accounts_down_wait_and_fallen_one_probes_once_per_new_signal(self):
        m = self.two_accounts()
        self.push(1)
        self.assertTrue(m.reserve_poll());m.record(self.auth_failed())
        self.assertTrue(m.reserve_poll());m.record(self.auth_failed())
        self.assertEqual(m.state['sourceStatus'], 'auth_required')
        self.assertEqual(m.state['retryNotBefore'], self.now+6*3600)
        self.now += 600;self.push(2, story_id=None)
        self.assertFalse(m.reserve_poll())  # Under 30 minutes: no probe.
        self.now += 1200
        self.assertTrue(m.reserve_poll())
        self.assertEqual((m.state['reservedAccount'], m.state['reservedAccountMode']), ('a', 'probe'))
        m.record(self.auth_failed())
        # Each fallen account tries the new signal once, then both wait for another signal.
        self.assertTrue(m.reserve_poll())
        self.assertEqual((m.state['reservedAccount'], m.state['reservedAccountMode']), ('b', 'probe'))
        m.record(self.auth_failed())
        self.assertEqual(m.state['sourceStatus'], 'auth_required')
        self.now += 60
        self.assertFalse(m.reserve_poll())
        self.now += 1800;self.push(3, story_id=None)
        self.assertTrue(m.reserve_poll())
        self.assertEqual(m.state['reservedAccountMode'], 'probe')
        m.record(self.result())
        self.assertEqual(m.state['instagramAccounts'][m.state['reservedAccount']]['status'], 'active')
        self.assertIn('recoveredAt', m.state['instagramAccounts'][m.state['reservedAccount']])

    def test_reimported_session_rejoins_the_turn_without_waiting(self):
        m = self.two_accounts(mode='poll')
        self.assertTrue(m.reserve_poll());m.record(self.auth_failed())
        self.assertTrue(m.reserve_poll());self.assertEqual(m.state['reservedAccount'], 'b');m.record(self.result())
        self.now += 131
        self.assertTrue(m.reserve_poll());self.assertEqual(m.state['reservedAccount'], 'b');m.record(self.result())
        replacement = self.path/'session.json.new'
        replacement.write_text(json.dumps({'user_agent': 'fixture-agent', 'renewed': True}))
        os.replace(replacement, self.path/'session.json')
        self.now += 131
        self.assertTrue(m.reserve_poll())
        self.assertEqual(m.state['reservedAccount'], 'a')

    def test_inconclusive_read_hands_the_same_signal_to_the_other_account_once(self):
        m = self.two_accounts()
        shell = self.result();shell.update(status='unknown', reason='no_validated_story_structure', stories=[])
        self.push(1)
        self.assertTrue(m.reserve_poll());self.assertEqual(m.state['reservedAccount'], 'a')
        m.record(dict(shell))
        # Not an authentication problem: the account stays in the turn, but the other reads now.
        self.assertEqual(m.state['instagramAccounts']['a']['status'], 'active')
        self.assertTrue(m.reserve_poll());self.assertEqual(m.state['reservedAccount'], 'b')
        self.assertEqual(m.state['pushBatch']['attempts'], 1)
        m.record(dict(shell))
        # Both inconclusive on the same signal: the shared backoff applies, no ping-pong.
        self.assertFalse(m.reserve_poll())
        self.assertEqual(m.state['sourceStatus'], 'unknown')
        self.assertGreater(m.state['retryNotBefore'], self.now)

    def test_rate_limit_is_shared_and_never_hands_over(self):
        m = self.two_accounts()
        limited = self.result();limited.update(status='rate_limited', reason='http_429', stories=[])
        self.push(1)
        self.assertTrue(m.reserve_poll());m.record(limited)
        self.assertFalse(m.reserve_poll())
        self.assertGreaterEqual(m.state['retryNotBefore'], self.now+3600)

    def test_private_config_accepts_up_to_two_instagram_accounts(self):
        config = {'ingestUrl': monitor_module.INGEST_URL, 'ingestToken': 'a'*64, 'instagramAccounts': ['a', 'b']}
        path = self.path/'config.json'
        path.write_text(json.dumps(config));os.chmod(path, 0o600)
        self.assertEqual(monitor_module.private_config(path)['instagramAccounts'], ['a', 'b'])
        for bad in (['a', 'a'], [], ['a', 'b', 'c'], ['../x'], 'ab'):
            config['instagramAccounts'] = bad
            path.write_text(json.dumps(config))
            with self.assertRaisesRegex(ValueError, 'invalid_instagram_accounts'):
                monitor_module.private_config(path)

    def test_upgrade_moves_single_account_backoff_to_account_a(self):
        self.m.state.update(sourceStatus='auth_required', retryNotBefore=self.now+3600, nextPoll=self.now+3600)
        self.m.state.pop('instagramAccounts');self.m.save()
        restart = Monitor(self.path, {'pushMode': 'push_only', 'instagramAccounts': ['a', 'b']}, clock=lambda: self.now)
        self.addCleanup(restart.db.close)
        self.assertEqual(restart.state['instagramAccounts']['a']['status'], 'auth_required')
        self.assertEqual(restart.state['instagramAccounts']['b']['status'], 'active')
        self.push(1)
        self.assertTrue(restart.reserve_poll())
        self.assertEqual(restart.state['reservedAccount'], 'b')

    def baseline(self):
        self.m.config['pushMode'] = 'pilot'
        self.push(1)
        empty = self.result();empty.update(status='empty', stories=[])
        self.m.record(empty)

    def coverage(self, story_id=None):
        row = self.m.db.execute('SELECT value FROM story_coverage WHERE story_id=?',
                                (story_id or self.story()['storyId'],)).fetchone()
        return json.loads(row[0])

    def test_idle_ticks_do_not_commit_state_or_rewrite_status(self):
        self.m.reserve_poll()
        before = self.m.db.total_changes
        with patch('monitor.atomic_json', wraps=monitor_module.atomic_json) as write:
            for _ in range(10):
                self.assertFalse(self.m.reserve_poll())
                self.m.flush()
            self.assertEqual(write.call_count, 0)
        self.assertEqual(self.m.db.total_changes, before)

    def test_unchanged_state_still_commits_sql_changes(self):
        self.m.save()
        self.m.db.execute('INSERT INTO polls VALUES(?,?,NULL)', (self.now, 2))
        with patch('monitor.atomic_json') as write:
            self.m.save()
            write.assert_not_called()
        with closing(sqlite3.connect(self.path/'monitor.sqlite')) as reader:
            self.assertEqual(reader.execute('SELECT count(*) FROM polls').fetchone()[0], 1)

    def test_backoff_keeps_local_liveness_at_sixty_seconds(self):
        self.m.state.update(sourceStatus='auth_required', retryNotBefore=self.now+21600, nextPoll=self.now+21600)
        self.m.reserve_poll();self.m.save()
        before = self.m.db.total_changes
        with patch('monitor.atomic_json', wraps=monitor_module.atomic_json) as write:
            self.assertTrue(self.m.loop_checkpoint())
            for _ in range(10):
                self.now += 2
                self.assertFalse(self.m.reserve_poll())
                self.assertFalse(self.m.loop_checkpoint())
                self.m.flush()
            self.now += 40
            self.assertTrue(self.m.loop_checkpoint())
            heartbeats = [call for call in write.call_args_list if call.args[0].name == 'loop-heartbeat.json']
            self.assertEqual(len(heartbeats), 2)
        self.assertEqual(self.m.db.total_changes, before)
        saved = json.loads((self.path/'loop-heartbeat.json').read_text())
        self.assertEqual(saved['loopAliveAt'], dt.datetime.fromtimestamp(self.now,dt.timezone.utc).isoformat())

    def test_media_and_intake_reservations_survive_crash_before_side_effect(self):
        self.m.record(self.result())
        def media(payload, ua):
            with closing(sqlite3.connect(self.path/'monitor.sqlite')) as reader:
                self.assertEqual(reader.execute('SELECT count(*) FROM media_reads').fetchone()[0], 1)
            return self.media(payload, ua)
        def crash(config, payload):
            with closing(sqlite3.connect(self.path/'monitor.sqlite')) as reader:
                row = reader.execute('SELECT attempts,payload,due FROM outbox').fetchone()
                self.assertEqual(row[0], 1)
                self.assertIn('imageBase64', json.loads(row[1]))
                self.assertGreater(row[2], self.now)
            raise RuntimeError('fixture_crash')
        with self.assertRaises(RuntimeError):
            self.m.flush(crash,media)

    def test_initial_snapshot_stories_are_excluded_even_with_exact_push(self):
        self.m.config['pushMode'] = 'pilot';self.push(1)
        self.m.record(self.result())
        entry = self.coverage()
        self.assertTrue(entry['baseline'])
        self.assertEqual(entry['pushCorrelation'], 'exact_story_id')
        self.assertEqual(self.m.state['coverage']['successDenominator'], 0)
        self.assertEqual(entry['firstSeenAt'], dt.datetime.fromtimestamp(self.now,dt.timezone.utc).isoformat())

    def test_missing_push_matures_and_late_exact_signal_repairs_correlation(self):
        self.baseline()
        story = self.story();story['storyId'] = '4004391581161830449'
        self.m.state['lastPollTrigger'] = 'safety'
        self.m.record(self.result(story))
        self.assertEqual(self.coverage(story['storyId'])['collectionTrigger'], 'safety')
        self.assertEqual(self.m.state['coverage']['awaitingPushStories'], 1)
        self.now += 600
        self.push(1)  # Receiver heartbeat stayed current during the correlation window.
        self.m.refresh_coverage(force=True)
        self.assertEqual(self.coverage(story['storyId'])['pushCorrelation'], 'without_corresponding_push')
        self.assertEqual(self.m.state['coverage']['withoutCorrespondingPushStories'], 1)
        self.push(2, story_id=story['storyId'])
        self.m.reserve_poll()
        self.assertEqual(self.coverage(story['storyId'])['pushCorrelation'], 'exact_story_id')
        self.assertEqual(self.m.state['coverage']['correspondingPushStories'], 1)
        self.assertEqual(self.m.state['coverage']['withoutCorrespondingPushStories'], 0)

    def test_generic_signal_remains_uncertain_and_does_not_become_exact(self):
        self.baseline()
        story = self.story();story['storyId'] = '4004391581161830449'
        self.push(2, story_id=None)
        self.m.record(self.result(story))
        entry = self.coverage(story['storyId'])
        self.assertEqual(entry['pushCorrelation'], 'generic_profile_signal_uncertain')
        self.assertEqual(entry['genericProfileSignalSequence'], 2)
        self.now += 600;self.push(2,story_id=None);self.m.refresh_coverage(force=True)
        self.assertEqual(self.coverage(story['storyId'])['pushCorrelation'], 'without_corresponding_push')
        self.assertEqual(self.m.state['coverage']['genericProfileSignalStories'], 1)
        self.assertEqual(self.m.state['coverage']['correspondingPushStories'], 0)

    def test_authentication_and_socket_gap_stories_do_not_enter_denominator(self):
        self.baseline()
        failed = self.result();failed.update(status='auth_required', stories=[])
        self.m.record(failed)
        self.now += 21601;self.push(2)
        self.m.record(self.result())
        self.assertEqual(self.coverage()['excludedReason'], 'coverage_gap')
        self.push(2,status='disconnected')
        story = self.story();story['storyId'] = '4004391581161830449'
        self.m.record(self.result(story))
        self.assertEqual(self.coverage(story['storyId'])['excludedReason'], 'receiver_disconnected')
        self.now += 600;self.m.refresh_coverage(force=True)
        self.assertEqual(self.m.state['coverage']['successDenominator'], 0)
        self.assertEqual(self.m.state['coverage']['excludedStories'], 2)

    def test_weekend_without_stories_is_healthy_empty_snapshot(self):
        self.baseline()
        self.now += 86400
        empty = self.result();empty.update(status='empty',stories=[])
        self.m.record(empty)
        self.assertEqual(self.m.state['sourceStatus'], 'empty')
        self.assertEqual(self.m.state['failures'], 0)
        self.assertEqual(self.m.state['coverage']['successDenominator'], 0)

    def test_receiver_outage_during_pending_correlation_excludes_story(self):
        self.baseline()
        story = self.story();story['storyId'] = '4004391581161830449'
        self.m.record(self.result(story))
        self.now += 601;self.m.refresh_coverage(force=True)
        self.assertEqual(self.coverage(story['storyId'])['excludedReason'], 'receiver_stale')
        self.assertEqual(self.m.state['coverage']['successDenominator'], 0)
        self.assertEqual(self.m.state['coverage']['excludedStories'], 1)

    def test_restart_keeps_generic_correlation_and_existing_verified_proof(self):
        self.baseline()
        story = self.story();story['storyId'] = '4004391581161830449'
        self.push(2,story_id=None)
        self.m.record(self.result(story))
        self.m.state['verifiedPushProof'] = 'historic_verified_proof';self.m.save()
        other = Monitor(self.path,self.m.config,clock=lambda:self.now)
        self.addCleanup(other.db.close)
        other.reserve_poll();other.save()
        self.assertEqual(other.state['coverage']['genericProfileSignalStories'], 1)
        self.assertEqual(other.state['verifiedPushProof'], 'historic_verified_proof')
        self.assertEqual(other.db.execute('SELECT count(*) FROM outbox').fetchone()[0], 1)

    def test_receiver_snapshot_exposes_freshness_and_backlog_progress_is_receipt_only(self):
        self.baseline()
        self.assertTrue(self.m.state['pushReceiver']['fresh'])
        self.m.record(self.result())
        self.m.flush(lambda c,p:{'status':'pending','targets':{'main':{'status':'pending','attempts':1}}}, self.media)
        progressed = self.m.state['outboxProgress']['lastProgressAt']
        self.assertEqual(self.m.state['outboxProgress']['oldestPendingEpoch'], self.now)
        self.now += 121
        self.m.flush(lambda c,p:{'status':'pending','targets':{'main':{'status':'pending','attempts':2}}}, self.media)
        self.assertEqual(self.m.state['outboxProgress']['lastProgressAt'], progressed)
        self.assertEqual(self.coverage()['targets'], {next(iter(self.coverage()['targets'])): {'main':{'status':'pending','imageConfirmed':None}}})
        self.now += 600;self.m.reserve_poll()
        self.assertFalse(self.m.state['pushReceiver']['fresh'])
        self.assertFalse(self.m.state['pushReceiver']['connected'])

    def test_outbox_progress_exports_each_destination_with_fixed_fields(self):
        self.baseline()
        self.m.record(self.result())
        self.m.flush(lambda c,p:{'status':'partial','targets':{
            'main':{'status':'confirmed','messageId':'1','error':''},
            'beeper':{'status':'held','error':'upstream_http_400','messageId':''},
            'discord':{'status':'pending','error':'raw provider text: <b>no</b>'},
            'other':{'status':'confirmed'}}}, self.media)
        self.m.update_outbox_progress()
        item, = self.m.state['outboxProgress']['items']
        self.assertEqual(item['slug'], 'pQg-teatro')
        self.assertEqual(item['storyId'], '4004391581161830448')
        self.assertEqual(item['targets'], {'main':{'status':'confirmed','error':''},
            'beeper':{'status':'held','error':'upstream_http_400'},
            'discord':{'status':'pending','error':''}})

    def test_storage_network_does_not_block_story_collection_or_once_return(self):
        entered, release, finished = threading.Event(), threading.Event(), threading.Event()
        observer = SimpleNamespace(state={'nextEpoch': 0}, clock=lambda: self.now)
        def observe():
            entered.set()
            release.wait(2)
            finished.set()
            return {'outcome': 'published'}
        observer.run_if_due = observe
        def collect():
            self.assertTrue(entered.wait(1))
            self.assertFalse(finished.is_set())
            return self.result()
        (self.path / 'storage-usage.json').write_text('{}')
        try:
            with patch('monitor.private_config', return_value={}), \
                    patch('monitor.Monitor', return_value=self.m), \
                    patch('storage_usage.StorageUsageObserver', return_value=observer), \
                    patch('monitor.InstagramClient') as instagram, \
                    patch.object(self.m, 'flush'), patch.object(self.m, 'publish_health'):
                instagram.return_value.collect.side_effect = collect
                state = run(self.path, self.path / 'config.json', once=True)
            self.assertFalse(finished.is_set())
            self.assertEqual(state['cycles'], 1)
        finally:
            release.set()
            self.assertTrue(finished.wait(1))


class StorageUsageWorkerTests(unittest.TestCase):
    def setUp(self):
        self.now = 1000
        self.observer = SimpleNamespace(
            state={'nextEpoch': 1001, 'lastOutcome': 'published'}, clock=lambda: self.now)

    def worker(self):
        worker = StorageUsageWorker(self.observer, 900)
        self.addCleanup(worker.close)
        return worker

    def test_due_only_single_worker_and_no_overlapping_collections(self):
        entered, release = threading.Event(), threading.Event()
        calls = []
        def observe():
            calls.append(threading.get_ident())
            entered.set()
            release.wait(2)
            return {'outcome': 'published'}
        self.observer.run_if_due = observe
        worker = self.worker()
        try:
            self.assertEqual(worker.tick(), 'published')
            self.assertIsNone(worker.future)
            self.now = 1001
            worker.tick()
            self.assertTrue(entered.wait(1))
            original = worker.future
            self.now += 900
            for _ in range(3):
                self.assertEqual(worker.tick(), 'published')
                self.assertIs(worker.future, original)
            self.assertEqual(len(calls), 1)
            release.set()
            original.result(timeout=1)
            worker.tick()
            worker.future.result(timeout=1)
            worker.tick()
            self.assertIsNone(worker.future)
            self.assertEqual(len(calls), 2)
            self.assertEqual(calls[0], calls[1])
        finally:
            release.set()

    def test_failures_keep_cadence_and_health_until_recovery(self):
        def fail():
            raise ValueError('private_error_not_exposed')
        self.observer.run_if_due = fail
        self.now = 1001
        worker = self.worker()
        worker.tick()
        worker.future.result(timeout=1)
        self.assertEqual(worker.tick(), 'failed')
        self.assertIsNone(worker.future)
        self.now += 899
        self.assertEqual(worker.tick(), 'failed')
        self.assertIsNone(worker.future)
        self.observer.run_if_due = lambda: {'outcome': 'published'}
        self.now += 1
        worker.tick()
        worker.future.result(timeout=1)
        self.assertEqual(worker.tick(), 'published')


if __name__ == '__main__':
    unittest.main()
