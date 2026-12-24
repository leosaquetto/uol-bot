"""Server-only Instagram complement for the UOL bot; never redeems benefits."""
import argparse
import base64
from concurrent.futures import Future
import datetime as dt
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import sqlite3
import stat
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from instagram import InstagramClient, NoRedirect, SessionError, safe_media_url
from trial import atomic_json, timestamp
from push_signals import PushSignals, proof_key
import relogin

INGEST_URL = 'https://uol-telegram-shadow-pilot.leosaquetto.workers.dev/ingest-instagram-story'
HEARTBEAT_URL = 'https://uol-telegram-shadow-pilot.leosaquetto.workers.dev/instagram-monitor-heartbeat'
MAX_DAILY_REQUESTS = 1440
PERIOD = 120
SAFETY_PERIOD = 1800
JSON_PERIOD = 300
JSON_DAILY_REQUESTS = 300
PROFILE_CACHE_SECONDS = 86400
MAX_MEDIA_BYTES = 3 * 1024 * 1024
LOCAL_CHECKPOINT_PERIOD = 60
PUSH_CORRELATION_WAIT = 600
PUSH_SETTLEMENT_SECONDS = 600
PUSH_SETTLEMENT_DELAYS = (30, 60, 120)
PUSH_SETTLEMENT_ATTEMPTS = 4
# Instagram accounts read in turns (owner, 10/12/2026). 'a' keeps the original session.json.
ACCOUNT_ID = re.compile(r'[a-z]')
MAX_ACCOUNTS = 2
AUTH_BACKOFF_SECONDS = 6*3600
# A fallen account gets one read on a new phone/push signal at most this often,
# so it rejoins as soon as the owner clears the challenge, without waiting 6 h.
ACCOUNT_PROBE_SECONDS = 1800


def account_session_name(account):
    return 'session.json' if account == 'a' else 'session-' + account + '.json'


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'))


def clock_timestamp(value):
    return dt.datetime.fromtimestamp(value, dt.timezone.utc).isoformat()


def ticket_link(link):
    try:
        u = urllib.parse.urlsplit(link)
        if (u.scheme == 'https' and u.hostname == 'clube.uol.com.br'
                and not u.username and not u.password and u.port is None and not u.query and not u.fragment
                and re.fullmatch(r'/campanhasdeingresso/[A-Za-z][A-Za-z0-9]{2,5}-[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*', u.path)):
            return 'https://clube.uol.com.br' + u.path
    except (TypeError, ValueError):
        pass
    return ''


def epoch(value):
    return dt.datetime.fromisoformat(value).timestamp()


OUTBOX_PROGRESS_ITEMS = 10
STORY_TARGETS = ('main', 'canal2', 'discord', 'beeper')


def outbox_item(story_id, payload_text, receipt_text, first_seen):
    """Bounded per-destination summary of one undelivered Story, with fixed fields only."""
    try:
        link = ticket_link(json.loads(payload_text).get('link', ''))
    except (ValueError, TypeError, AttributeError):
        link = ''
    try:
        receipt = json.loads(receipt_text or '{}')
    except (ValueError, TypeError):
        receipt = {}
    targets = receipt.get('targets') if isinstance(receipt, dict) else None
    summary = {}
    for name in STORY_TARGETS:
        target = targets.get(name) if isinstance(targets, dict) else None
        if not isinstance(target, dict):
            continue
        status, error = str(target.get('status') or ''), str(target.get('error') or '')
        summary[name] = {'status': status if re.fullmatch(r'[a-z_]{1,32}', status) else 'unknown',
                         'error': error if re.fullmatch(r'[a-z0-9_]{1,48}', error) else ''}
    return {'storyId': str(story_id)[:40], 'slug': link.rsplit('/', 1)[-1][:80] if link else '',
            'firstSeenEpoch': first_seen, 'targets': summary}


def private_config(path):
    fd = os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
    with os.fdopen(fd) as f:
        info = os.fstat(f.fileno())
        if not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600 or info.st_uid != os.getuid():
            raise ValueError('private_config_required')
        text = f.read(16385)
    if len(text) > 16384:
        raise ValueError('config_limit')
    config = json.loads(text)
    if config.get('ingestUrl') != INGEST_URL or not re.fullmatch(r'[a-f0-9]{64}', config.get('ingestToken', '')):
        raise ValueError('invalid_config')
    if config.get('pushMode', 'poll') not in ('poll', 'pilot', 'event', 'push_only'):
        raise ValueError('invalid_push_mode')
    if config.get('collectionBackend', 'html') not in ('html', 'json'):
        raise ValueError('invalid_collection_backend')
    if 'browserGateFallback' in config and type(config['browserGateFallback']) is not bool:
        raise ValueError('invalid_browser_gate_fallback')
    if 'pollIntervalSeconds' in config:
        period = config['pollIntervalSeconds']
        if type(period) is not int or not JSON_PERIOD <= period <= 3600:
            raise ValueError('invalid_poll_interval')
    if 'instagramAccounts' in config:
        accounts = config['instagramAccounts']
        if (type(accounts) is not list or not 1 <= len(accounts) <= MAX_ACCOUNTS or len(set(accounts)) != len(accounts)
                or any(type(item) is not str or not ACCOUNT_ID.fullmatch(item) for item in accounts)):
            raise ValueError('invalid_instagram_accounts')
    if 'maxDailyRequests' in config:
        limit = config['maxDailyRequests']
        maximum = JSON_DAILY_REQUESTS if config.get('collectionBackend') == 'json' else 600
        if type(limit) is not int or not 2 <= limit <= maximum:
            raise ValueError('invalid_request_budget')
    return config


def ingest(config, payload):
    """Retry this idempotent intake, never a destination send API."""
    encoded = json.dumps(payload).encode()
    if len(encoded) > 5 * 1024 * 1024:
        return {'ok': False, 'status': 'held', 'error': 'payload_limit'}
    request = urllib.request.Request(INGEST_URL, data=encoded, method='POST', headers={
        'Authorization': 'Bearer ' + config['ingestToken'], 'Content-Type': 'application/json',
        'Accept': 'application/json', 'User-Agent': 'UOLInstagramMonitor/1.0',
    })
    try:
        with urllib.request.build_opener(NoRedirect()).open(request, timeout=110) as r:
            raw = r.read(32769)
            if len(raw) > 32768:
                return {'ok': False, 'status': 'pending', 'error': 'response_limit'}
            result = json.loads(raw)
            # Keep only the known sanitized receipt contract.
            return {k: result.get(k) for k in ('ok', 'status', 'storyId', 'canonicalKey',
                                               'link', 'targets', 'updatedAt', 'error')}
    except urllib.error.HTTPError as e:
        try:
            return {'ok': False, 'status': 'held' if e.code in (400, 401, 403) else 'pending',
                    'error': 'ingest_http_' + str(e.code)}
        finally:
            e.close()
    except Exception:
        return {'ok': False, 'status': 'pending', 'error': 'ingest_response_uncertain'}


def fetch_media(payload, user_agent):
    url = safe_media_url(payload.get('imageUrl'))
    if not url:
        return None
    req = urllib.request.Request(url, method='GET', headers={
        'User-Agent': user_agent, 'Accept': 'image/jpeg,image/webp',
    })
    try:
        with urllib.request.build_opener(NoRedirect()).open(req, timeout=15) as r:
            mime = r.headers.get('Content-Type', '').split(';')[0].lower()
            if mime not in ('image/jpeg','image/webp'):
                return None
            data = r.read(MAX_MEDIA_BYTES+1)
            valid = data[:3] == bytes([255,216,255]) if mime == 'image/jpeg' else data[:4] == b'RIFF' and data[8:12] == b'WEBP'
            if not valid or len(data) > MAX_MEDIA_BYTES:
                return None
            return {'imageBase64': base64.b64encode(data).decode('ascii'), 'imageMime': mime}
    except Exception:
        return None


def heartbeat(config, payload):
    request = urllib.request.Request(HEARTBEAT_URL, data=json.dumps(payload).encode(), method='POST', headers={
        'Authorization': 'Bearer ' + config['ingestToken'], 'Content-Type': 'application/json',
        'Accept': 'application/json', 'User-Agent': 'UOLInstagramMonitor/1.0',
    })
    try:
        with urllib.request.build_opener(NoRedirect()).open(request, timeout=35) as r:
            raw = r.read(32769)
            return len(raw) <= 32768 and json.loads(raw).get('ok') is True
    except Exception:
        return False


class Monitor:
    def __init__(self, directory, config, clock=time.time):
        self.directory = Path(directory)
        self.clock, self.config = clock, config
        self.push = PushSignals(self.directory)
        self.db = sqlite3.connect(self.directory / 'monitor.sqlite')
        self.db.executescript('''
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS state(id INTEGER PRIMARY KEY CHECK(id=1), value TEXT);
            CREATE TABLE IF NOT EXISTS polls(at REAL, reserved INTEGER, result TEXT);
            CREATE TABLE IF NOT EXISTS media_reads(at REAL);
            CREATE TABLE IF NOT EXISTS outbox(
                key TEXT PRIMARY KEY, story_id TEXT, expires REAL, payload TEXT,
                status TEXT, due REAL, attempts INTEGER, receipt TEXT);
            CREATE TABLE IF NOT EXISTS story_coverage(story_id TEXT PRIMARY KEY, value TEXT);
        ''')
        row = self.db.execute('SELECT value FROM state WHERE id=1').fetchone()
        self.state = json.loads(row[0]) if row else {
            'startedAt': timestamp(), 'cycles': 0, 'requests': 0, 'nextPoll': 0,
            'failures': 0, 'sourceStatus': 'starting', 'lastSuccessAt': None,
            'profile': 'clubeuol', 'redemptionEnabled': False,
        }
        # Upgrade older polling state without letting a pending push bypass its backoff.
        self.state.setdefault('retryNotBefore', 0 if self.state['sourceStatus'] in ('starting','found','empty')
                              else self.state['nextPoll'])
        self._saved_state = canonical(json.loads(row[0])) if row else None
        self.state['collectionMode'] = config.get('pushMode', 'poll')
        self.state['collectionBackend'] = config.get('collectionBackend', 'html')
        if config.get('collectionBackend') == 'json' or 'pollIntervalSeconds' in config:
            self.state['configuredPollPeriodSeconds'] = self.poll_period()
            self.state['maxDailySourceRequests'] = self.daily_limit()
            if config.get('pushMode') != 'push_only':
                self.state['activePollPeriodSeconds'] = self.poll_period()
        if config.get('pushMode') == 'push_only':
            # This explicit user-selected mode has no timer or safety sweep.
            # Preserve the last source result and any authentication backoff.
            self.state['activePollPeriodSeconds'] = 0
            self.state.setdefault('pushSettlementExhaustedBatches', 0)
            self.state.setdefault('pushSettlement', {'status': 'idle', 'exhaustedBatches': 0})
        self.init_accounts()
        self._committed_changes = self.db.total_changes
        self._next_checkpoint = 0
        self._next_relogin = 0
        self._next_coverage_refresh = 0
        self._signals = None
        self.validate_local_session()
        try:
            self._saved_status = canonical(json.loads((self.directory/'status.json').read_text()))
        except (OSError, ValueError):
            self._saved_status = None

    def account_ids(self):
        return list(self.config.get('instagramAccounts', ['a']))

    def session_path(self, account=None):
        account = account or self.state.get('reservedAccount')
        return self.directory/account_session_name(account if account in self.account_ids() else self.account_ids()[0])

    def session_fingerprint(self, account):
        # Only metadata: a session file replaced by the owner's import differs here.
        try:
            info = os.stat(self.session_path(account), follow_symlinks=False)
        except OSError:
            return None
        return [info.st_ino, info.st_size, info.st_mtime_ns]

    def init_accounts(self):
        known = self.state.get('instagramAccounts')
        legacy = not isinstance(known, dict)
        known = known if isinstance(known, dict) else {}
        accounts = {account: known.get(account) or {'status': 'active', 'blockedUntil': 0, 'reads': 0}
                    for account in self.account_ids()}
        if (legacy and self.state.get('sourceStatus') == 'auth_required'
                and self.state.get('retryNotBefore', 0) > self.clock()):
            # Upgrade: the single account's pending authentication backoff stays with it.
            first = self.account_ids()[0]
            accounts[first].update(status='auth_required', blockedUntil=self.state['retryNotBefore'],
                                   lastAttemptEpoch=self.clock(),
                                   probeAfterSequence=self.state.get('consumedSignalSequence', 0),
                                   sessionFingerprint=self.session_fingerprint(first),
                                   reason=str((self.state.get('lastResult') or {}).get('reason') or '')[:48])
            self.state['retryCause'] = 'auth'
        self.state['instagramAccounts'] = accounts
        self.state['nextAccountIndex'] = self.state.get('nextAccountIndex', 0) % len(accounts)

    def account_ready(self, account, now):
        entry = self.state['instagramAccounts'][account]
        if entry.get('status') == 'active' or now >= entry.get('blockedUntil', 0):
            return True
        # A new session imported by the owner replaces the one that was challenged.
        return self.session_fingerprint(account) != entry.get('sessionFingerprint')

    def choose_account(self, now, sequence):
        """Next account in turn; a fallen one may probe once per new signal and 30 minutes."""
        ids = self.account_ids()
        start = self.state.get('nextAccountIndex', 0) % len(ids)
        ready = None
        for account in ids[start:] + ids[:start]:
            entry = self.state['instagramAccounts'][account]
            if self.account_ready(account, now):
                ready = ready or (account, 'rotation')
            elif (sequence > entry.get('probeAfterSequence', 0)
                  and now >= entry.get('lastAttemptEpoch', 0) + ACCOUNT_PROBE_SECONDS):
                return account, 'probe'
        return ready

    def source_blocked(self, now, sequence):
        # Authentication blocks belong to each account; every other backoff is shared.
        if self.state.get('retryCause') != 'auth' and now < self.state.get('retryNotBefore', 0):
            return True
        return self.choose_account(now, sequence) is None

    def source_resume_epoch(self, now):
        waits = [self.state['instagramAccounts'][account].get('blockedUntil', 0) for account in self.account_ids()
                 if not self.account_ready(account, now)]
        earliest = min(waits) if len(waits) == len(self.account_ids()) else 0
        shared = self.state.get('retryNotBefore', 0) if self.state.get('retryCause') != 'auth' else 0
        return max(shared, earliest)

    def reserve_account(self, now, sequence):
        account, mode = self.choose_account(now, sequence) or (self.account_ids()[0], 'rotation')
        if mode == 'rotation':
            ids = self.account_ids()
            self.state['nextAccountIndex'] = (ids.index(account)+1) % len(ids)
        self.state.update(reservedAccount=account, reservedAccountMode=mode, reservedAccountSequence=sequence)
        return account

    def validate_local_session(self):
        # File validity is independent of the last remote collection result.
        # Constructing with no opener only invokes the bounded local session loader.
        diagnostic = {'checkedAt': clock_timestamp(self.clock()), 'scope': 'local_file_only',
                      'authenticationVerified': False}
        try:
            InstagramClient(self.directory/'session.json', opener_factory=lambda: None)
            diagnostic.update(status='valid', reason='')
        except SessionError as error:
            reason = error.reason if error.reason in ('insecure_session_file', 'invalid_session_file') else 'invalid_session_file'
            diagnostic.update(status='invalid', reason=reason)
        except Exception:
            diagnostic.update(status='unknown', reason='local_validation_unavailable')
        self.state['localSessionValidation'] = diagnostic
        return diagnostic

    def commit(self):
        if self.db.total_changes != self._committed_changes:
            self.db.commit()
            self._committed_changes = self.db.total_changes
        elif self.db.in_transaction:
            self.db.rollback()

    def save(self):
        self.state['outbox'] = {row[0]: row[1] for row in
                               self.db.execute('SELECT status,count(*) FROM outbox GROUP BY status')}
        self.update_outbox_progress()
        # Liveness uses its small checkpoint file, rather than a SQLite write every tick.
        persisted = {key: value for key, value in self.state.items() if key != 'loopAliveAt'}
        value = canonical(persisted)
        if value != self._saved_state:
            self.db.execute('INSERT OR REPLACE INTO state VALUES(1,?)', (value,))
        self.commit()
        self._saved_state = value
        status = canonical(self.state)
        if status != self._saved_status:
            atomic_json(self.directory / 'status.json', self.state)
            self._saved_status = status

    def loop_checkpoint(self):
        now = self.clock()
        if now < self._next_checkpoint:
            return False
        self._next_checkpoint = now + LOCAL_CHECKPOINT_PERIOD
        self.state['loopAliveAt'] = clock_timestamp(now)
        self.update_receiver(now)
        self.update_outbox_progress()
        # This is main-loop progress: blocked collection cannot keep it falsely alive.
        atomic_json(self.directory/'loop-heartbeat.json', {
            'loopAliveAt': self.state['loopAliveAt'],
            'pushReceiverStatus': self.state.get('pushReceiverStatus', 'disabled'),
            'pushReceiver': self.state.get('pushReceiver', {}),
            'outboxProgress': self.state['outboxProgress'],
        })
        return True

    def update_outbox_progress(self):
        rows = self.db.execute("SELECT story_id,payload,due,receipt FROM outbox WHERE status NOT IN ('delivered','expired','unknown')").fetchall()
        oldest, items = [], []
        for story_id, text, due, receipt in rows:
            first = None
            coverage = self.db.execute('SELECT value FROM story_coverage WHERE story_id=?', (story_id,)).fetchone()
            if coverage:
                first = json.loads(coverage[0])['firstSeenEpoch']
            else:
                try:
                    first = epoch(json.loads(text)['publishedAt'])
                except (KeyError, ValueError, TypeError):
                    pass
            if first is not None:
                oldest.append(first)
            items.append(outbox_item(story_id, text, receipt, first))
        items.sort(key=lambda item: item['firstSeenEpoch'] if item['firstSeenEpoch'] is not None else float('inf'))
        self.state['outboxProgress'] = {'pending': len(rows),
            'oldestPendingEpoch': min(oldest) if oldest else None,
            'oldestPendingAt': clock_timestamp(min(oldest)) if oldest else None,
            'lastProgressAt': self.state.get('lastOutboxProgressAt'),
            'nextRetryAt': clock_timestamp(min(row[2] for row in rows)) if rows else None,
            # Per-destination state lets the supervisor say what is stuck and tell a
            # refusal the Worker will not retry from an ordinary wait.
            'items': items[:OUTBOX_PROGRESS_ITEMS]}

    def update_receiver(self, now):
        push = self.push.snapshot(now) if self.config.get('pushMode', 'poll') != 'poll' else {
            'sequence': 0, 'connected': False, 'status': 'disabled', 'fresh': False, 'observedAt': None}
        self.state['pushReceiverStatus'] = push['status']
        self.state['pushReceiver'] = {key: push[key] for key in ('status','connected','fresh','observedAt')}
        if not push['connected']:
            self.state['coverageWindowHasGap'] = True
        self.refresh_coverage(push)
        return push

    def write_coverage(self, story_id, value, previous=None):
        encoded = canonical(value)
        if previous != encoded:
            self.db.execute('INSERT INTO story_coverage VALUES(?,?) ON CONFLICT(story_id) DO UPDATE SET value=excluded.value',
                            (story_id, encoded))

    def refresh_coverage(self, push=None, force=False):
        now = self.clock()
        if push is None:
            push = self.push.snapshot(now) if self.config.get('pushMode', 'poll') != 'poll' else {
                'sequence': 0, 'connected': False, 'status': 'disabled', 'fresh': False}
        sequence = push['sequence']
        changed = sequence != self.state.get('coverageSignalSequence')
        if not force and not changed and now < self._next_coverage_refresh:
            return
        self._next_coverage_refresh = now + LOCAL_CHECKPOINT_PERIOD
        if force or changed or self._signals is None:
            self._signals = self.push.signals() if self.config.get('pushMode', 'poll') != 'poll' else []
        self.state['coverageSignalSequence'] = sequence
        counts = {'baselineStories': 0, 'excludedStories': 0, 'eligibleStories': 0,
                  'correspondingPushStories': 0, 'awaitingPushStories': 0,
                  'withoutCorrespondingPushStories': 0, 'genericProfileSignalStories': 0,
                  'externalNotificationSignalStories': 0}
        native = [signal for signal in self._signals if signal.get('origin') != 'external_notification']
        exact = {signal['storyId']: signal for signal in reversed(native) if signal['storyId']}
        generic = [signal for signal in native if not signal['storyId'] and signal['receivedEpoch'] is not None]
        external = [signal for signal in self._signals if signal.get('origin') == 'external_notification'
                    and signal['receivedEpoch'] is not None]
        for story_id, text in self.db.execute('SELECT story_id,value FROM story_coverage').fetchall():
            entry = json.loads(text)
            # An unsettled correlation window cannot be scored across receiver/auth gaps.
            if (not entry['baseline'] and not entry.get('excludedReason')
                    and entry.get('pushCorrelation') not in ('exact_story_id','without_corresponding_push')):
                if not push['connected']:
                    entry['excludedReason'] = ('receiver_stale' if push['status'] == 'connected'
                                               else 'receiver_' + push['status'])
                elif self.state['sourceStatus'] not in ('found','empty'):
                    entry['excludedReason'] = 'coverage_gap'
            signal = exact.get(story_id)
            if signal:
                entry.update(pushCorrelation='exact_story_id', exactSignalSequence=signal['sequence'],
                             exactSignalReceivedAt=clock_timestamp(signal['receivedEpoch'])
                             if signal['receivedEpoch'] is not None else None)
            hints = [signal for signal in generic
                     if entry['publishedEpoch']-60 <= signal['receivedEpoch'] <= entry['firstSeenEpoch']+PUSH_CORRELATION_WAIT]
            if hints:
                entry['genericProfileSignalSequence'] = hints[0]['sequence']
            if entry.get('genericProfileSignalSequence'):
                counts['genericProfileSignalStories'] += 1
            external_hints = [signal for signal in external
                              if entry['publishedEpoch']-60 <= signal['receivedEpoch'] <= entry['firstSeenEpoch']+PUSH_CORRELATION_WAIT]
            if external_hints:
                entry['externalNotificationSignalSequence'] = external_hints[0]['sequence']
            if entry.get('externalNotificationSignalSequence'):
                counts['externalNotificationSignalStories'] += 1
            if entry.get('pushCorrelation') != 'exact_story_id':
                entry['pushCorrelation'] = ('without_corresponding_push' if now-entry['firstSeenEpoch'] >= PUSH_CORRELATION_WAIT
                                            else 'generic_profile_signal_uncertain' if entry.get('genericProfileSignalSequence')
                                            else 'external_notification_hint_uncertain' if entry.get('externalNotificationSignalSequence')
                                            else 'awaiting_push')
            self.write_coverage(story_id, entry, text)
            if entry['baseline']:
                counts['baselineStories'] += 1
            elif entry.get('excludedReason'):
                counts['excludedStories'] += 1
            else:
                counts['eligibleStories'] += 1
                name = {'exact_story_id': 'correspondingPushStories',
                        'without_corresponding_push': 'withoutCorrespondingPushStories'}.get(entry['pushCorrelation'], 'awaitingPushStories')
                counts[name] += 1
        counts['successDenominator'] = counts['correspondingPushStories']+counts['withoutCorrespondingPushStories']
        counts['pushCoveragePercent'] = (round(100*counts['correspondingPushStories']/counts['successDenominator'], 2)
                                         if counts['successDenominator'] else None)
        self.state['coverage'] = counts

    def reserve_poll(self):
        now = self.clock()
        push = self.update_receiver(now)
        # The isolated FBNS association shares Instagram's global HTTP backoff.
        # Read only when a source attempt could otherwise become due.
        if now >= self.state.get('retryNotBefore', 0):
            path = self.directory / 'fbns-state.json'
            try:
                fd = os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
            except FileNotFoundError:
                fd = None
            if fd is not None:
                with os.fdopen(fd, 'rb') as handle:
                    info = os.fstat(handle.fileno())
                    if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o600:
                        raise ValueError('invalid_fbns_guard')
                    raw = handle.read(65537)
                if len(raw) > 65536:
                    raise ValueError('invalid_fbns_guard')
                external = json.loads(raw).get('httpRetryNotBefore', 0)
                if type(external) not in (int, float) or not math.isfinite(external):
                    raise ValueError('invalid_fbns_guard')
                if external > now:
                    self.state.update(retryNotBefore=external, nextPoll=external, sourceStatus='rate_limited',
                                      retryCause='rate_limited')
                    self.save()
        if self.config.get('pushMode') == 'push_only':
            return self.reserve_push_only(now, push)
        pending = push['sequence'] > self.state.get('consumedSignalSequence', 0)
        event_due = pending and now >= self.state.get('pushAttemptNotBefore', 0)
        if self.source_blocked(now, push['sequence']):
            return False
        if (self.config.get('collectionBackend') == 'json'
                and now < self.state.get('lastSourceAttemptEpoch', 0) + self.poll_period()):
            return False
        if self.config.get('pushMode') == 'push_only' and not event_due:
            return False
        # Signals only bypass the normal schedule, never authentication/rate-limit backoff.
        if now < self.state['nextPoll'] and not event_due:
            return False
        used = self.db.execute('SELECT coalesce(sum(reserved),0) FROM polls WHERE at>?', (now-86400,)).fetchone()[0]
        cost = self.collection_cost()
        if used + cost > self.daily_limit():
            first = self.db.execute('SELECT min(at) FROM polls WHERE at>?', (now-86400,)).fetchone()[0]
            self.state.update(sourceStatus='budget_wait', nextPoll=first+86401, retryNotBefore=first+86401,
                              retryCause='budget')
            self.save()
            return False
        self.db.execute('INSERT INTO polls VALUES(?,?,NULL)', (now, cost))
        self.reserve_account(now, push['sequence'])
        self.state['lastSourceAttemptEpoch'] = now
        self.state['nextPoll'] = 0 if self.config.get('pushMode') == 'push_only' else now + self.poll_period()
        self.state['reservedSignalSequence'] = push['sequence'] if pending else 0
        self.state['pushAttemptNotBefore'] = now + 15
        self.state['lastPollTrigger'] = 'push' if event_due else 'safety' if self.event_enabled() else 'poll'
        self.save()
        return True

    def poll_period(self):
        return self.config.get('pollIntervalSeconds', JSON_PERIOD if self.config.get('collectionBackend') == 'json' else PERIOD)

    def daily_limit(self):
        return self.config.get('maxDailyRequests', JSON_DAILY_REQUESTS if self.config.get('collectionBackend') == 'json' else MAX_DAILY_REQUESTS)

    def profile_identity(self):
        identity = self.state.get('profileIdentity')
        if (isinstance(identity, dict) and identity.get('username') == 'clubeuol'
                and isinstance(identity.get('id'), str) and re.fullmatch(r'[0-9]{1,24}', identity['id'])
                and type(identity.get('verifiedEpoch')) in (int, float)
                and 0 <= self.clock() - identity['verifiedEpoch'] < PROFILE_CACHE_SECONDS):
            return identity
        return None

    def collection_cost(self):
        # One fixed reels GET with a fresh identity; cold lookup needs one extra GET.
        self._reserved_profile_identity = self.profile_identity()
        primary = (1 if self._reserved_profile_identity else 2) if self.config.get('collectionBackend') == 'json' else 2
        # Reserve navigation + at most one viewer-gate click before any network.
        # Resources loaded by that bounded page are not collector queries.
        return primary + (2 if self.config.get('browserGateFallback') is True else 0)

    def update_push_settlement(self, batch, status='pending', reason=''):
        """Only counts and timing leave the durable batch's private matching state."""
        self.state['pushSettlement'] = {
            'status': status, 'lastReason': reason, 'attempts': batch['attempts'],
            'maxAttempts': PUSH_SETTLEMENT_ATTEMPTS,
            'startedAt': clock_timestamp(batch['startedEpoch']),
            'deadlineAt': clock_timestamp(batch['deadlineEpoch']),
            'nextAttemptAt': clock_timestamp(batch['nextAttemptEpoch']) if status == 'pending' else None,
            'exactExpected': len(batch['expectedStoryIds']),
            'exactObserved': len(batch['observedStoryIds']), 'genericSignals': batch['genericSignals'],
            'exhaustedBatches': self.state.get('pushSettlementExhaustedBatches', 0),
        }

    def finish_push_batch(self, status, reason, now):
        batch = self.state.pop('pushBatch')
        if status == 'unresolved':
            self.state['pushSettlementExhaustedBatches'] = self.state.get('pushSettlementExhaustedBatches', 0)+1
        self.state['consumedSignalSequence'] = max(self.state.get('consumedSignalSequence', 0),
                                                   batch['throughSequence'])
        self.update_push_settlement(batch, status, reason)
        self.state['pushSettlement']['finishedAt'] = clock_timestamp(now)

    def reserve_push_only(self, now, push):
        batch = self.state.get('pushBatch')
        if (batch and batch.get('externalNotificationSignals')
                and self.source_blocked(now, push['sequence'])):
            # A guarded source failure must not consume the phone's durable wake
            # before its next permitted attempt. Native-only settlement is unchanged.
            resume = self.source_resume_epoch(now)
            deadline = max(batch['deadlineEpoch'], resume+PUSH_SETTLEMENT_SECONDS)
            attempt = max(batch['nextAttemptEpoch'], resume)
            if deadline != batch['deadlineEpoch'] or attempt != batch['nextAttemptEpoch']:
                batch.update(deadlineEpoch=deadline, nextAttemptEpoch=attempt)
                self.update_push_settlement(batch, reason='source_backoff')
                self.save()
            return False
        if batch and (now >= batch['deadlineEpoch'] or batch['attempts'] >= PUSH_SETTLEMENT_ATTEMPTS):
            reason = 'settlement_timeout' if now >= batch['deadlineEpoch'] else 'attempt_limit'
            self.finish_push_batch('unresolved', reason, now)
            self.save()
            batch = None
        # Source backoff remains authoritative even if a batch times out while waiting.
        if self.source_blocked(now, push['sequence']):
            return False
        if batch:
            if now < batch['nextAttemptEpoch']:
                return False
        elif (push['sequence'] <= self.state.get('consumedSignalSequence', 0)
              or now < self.state.get('pushAttemptNotBefore', 0)):
            return False
        used = self.db.execute('SELECT coalesce(sum(reserved),0) FROM polls WHERE at>?', (now-86400,)).fetchone()[0]
        cost = self.collection_cost()
        if used+cost > self.daily_limit():
            first = self.db.execute('SELECT min(at) FROM polls WHERE at>?', (now-86400,)).fetchone()[0]
            self.state.update(sourceStatus='budget_wait', nextPoll=first+86401, retryNotBefore=first+86401,
                              retryCause='budget')
            self.save()
            return False
        if batch is None:
            signals = self.push.pending(self.state.get('consumedSignalSequence', 0), push['sequence'])
            if not signals:
                return False
            external = [signal for signal in signals if signal.get('origin') == 'external_notification']
            native = [signal for signal in signals if signal.get('origin') != 'external_notification']
            generic = [signal for signal in native if not signal['storyId']]
            received = [signal['receivedEpoch'] for signal in generic
                        if isinstance(signal['receivedEpoch'], (int, float))
                        and 0 < signal['receivedEpoch'] <= now+60]
            batch = {'throughSequence': signals[-1]['sequence'], 'startedEpoch': now,
                     'deadlineEpoch': now+PUSH_SETTLEMENT_SECONDS, 'attempts': 0,
                     'expectedStoryIds': sorted({signal['storyId'] for signal in native if signal['storyId']}),
                     'observedStoryIds': [], 'genericSignals': len(generic),
                     'externalNotificationSignals': len(external),
                     'genericReceivedEpoch': min(received) if len(received) == len(generic) and received else None,
                     'baselineStoryIds': list(self.state.get('currentStoryIds', [])),
                     'genericNewStoryObserved': False, 'successfulSnapshots': 0}
            self.state['pushBatch'] = batch
        batch['attempts'] += 1
        delay = PUSH_SETTLEMENT_DELAYS[min(batch['attempts']-1, len(PUSH_SETTLEMENT_DELAYS)-1)]
        if batch['genericSignals'] and batch['attempts'] == 1:
            delay = max(delay, 60)
        batch['nextAttemptEpoch'] = now+delay
        self.db.execute('INSERT INTO polls VALUES(?,?,NULL)', (now, cost))
        self.reserve_account(now, push['sequence'])
        self.state.update(nextPoll=0, reservedSignalSequence=batch['throughSequence'],
                          pushAttemptNotBefore=now+15, lastPollTrigger='push')
        self.update_push_settlement(batch)
        # Persist attempts, baseline, deadline and request budget before the network call.
        self.save()
        return True

    def settle_push_batch(self, result, now):
        batch = self.state.get('pushBatch')
        if batch is None:
            return
        if result['status'] in ('found', 'empty'):
            live = [story for story in result['stories'] if epoch(story['expiresAt']) > now]
            observed = set(batch['observedStoryIds'])
            observed.update(story['storyId'] for story in live if story['storyId'] in batch['expectedStoryIds'])
            batch['observedStoryIds'] = sorted(observed)
            received = batch['genericReceivedEpoch']
            if batch['genericSignals'] and received is not None:
                batch['genericNewStoryObserved'] |= any(
                    story['storyId'] not in batch['baselineStoryIds']
                    and received-60 <= epoch(story['publishedAt']) <= now+60 for story in live)
            batch['successfulSnapshots'] += 1
            batch.setdefault('firstSuccessEpoch', now)
        if now >= batch['deadlineEpoch']:
            self.finish_push_batch('unresolved', 'settlement_timeout', now)
        elif (result['status'] in ('found', 'empty')
              and len(batch['observedStoryIds']) == len(batch['expectedStoryIds'])
              and (not batch['genericSignals'] or (batch['genericNewStoryObserved']
                   and batch['successfulSnapshots'] >= 2 and now-batch['firstSuccessEpoch'] >= 60))):
            generic = bool(batch['genericSignals'])
            external_only = bool(batch.get('externalNotificationSignals')) and not batch['expectedStoryIds'] and not generic
            self.finish_push_batch('external_hint_processed' if external_only else 'generic_uncertain' if generic else 'matched_exact',
                                   'external_snapshot_completed' if external_only else 'generic_new_story_uncertain' if generic else 'matched', now)
        elif batch['attempts'] >= PUSH_SETTLEMENT_ATTEMPTS:
            self.finish_push_batch('unresolved', 'attempt_limit', now)
        else:
            delay = PUSH_SETTLEMENT_DELAYS[min(batch['attempts']-1, len(PUSH_SETTLEMENT_DELAYS)-1)]
            if batch['genericSignals'] and batch['successfulSnapshots'] < 2:
                delay = max(delay, 60)
            batch['nextAttemptEpoch'] = max(batch['nextAttemptEpoch'], now+delay)
            self.update_push_settlement(batch)

    def event_enabled(self):
        proof = self.config.get('pushProof')
        if self.config.get('pushMode') != 'event' or not self.push.proves(proof, now=self.clock()):
            return False
        # Activation needs both the durable server signal and a successful Story snapshot.
        key = proof_key(proof)
        if self.state.get('verifiedPushProof') != key:
            if proof['storyId'] not in self.state.get('currentStoryIds', []):
                return False
            self.state['verifiedPushProof'] = key
        # Once proven, a socket outage keeps the independent 30-minute safety sweep.
        return True

    def record(self, result):
        now, s = self.clock(), self.state
        s['cycles'] += 1
        s['requests'] += result.get('requests', 0)
        s['lastObservationAt'] = result['checkedAt']
        s['lastResult'] = {k: result.get(k) for k in ('status', 'reason', 'duration_ms', 'requests', 'body_bytes',
                                                    'structuralDiagnostics', 'browserFallback', 'gateClicked')}
        previous_status = s['sourceStatus']
        s['sourceStatus'] = result['status']
        account = s.get('reservedAccount') if s.get('reservedAccount') in s['instagramAccounts'] else self.account_ids()[0]
        entry = s['instagramAccounts'][account]
        entry.update(lastAttemptEpoch=now, lastAttemptAt=result['checkedAt'], reads=entry.get('reads', 0)+1)
        failover = False
        identity = result.get('profileIdentity')
        if (self.config.get('collectionBackend') == 'json' and isinstance(identity, dict)
                and identity.get('username') == 'clubeuol' and isinstance(identity.get('id'), str)
                and re.fullmatch(r'[0-9]{1,24}', identity['id'])):
            s['profileIdentity'] = {'username': 'clubeuol', 'id': identity['id'], 'verifiedEpoch': now}
        self.db.execute('UPDATE polls SET result=? WHERE rowid=(SELECT max(rowid) FROM polls)', (json.dumps(s['lastResult']),))
        if result['status'] in ('found', 'empty'):
            receiver = self.update_receiver(now)
            baseline = 'coverageBaselineAt' not in s
            if baseline:
                s['coverageBaselineAt'] = result['checkedAt']
            s.update(failures=0, lastSuccessAt=result['checkedAt'], lastSuccessEpoch=now, retryNotBefore=0)
            if entry.get('status') != 'active':
                entry['recoveredAt'] = result['checkedAt']
            entry.update(status='active', blockedUntil=0, reason='', lastSuccessAt=result['checkedAt'])
            entry.pop('sessionFingerprint', None)
            s['currentStoryIds'] = [x['storyId'] for x in result['stories']]
            for story in result['stories']:
                if epoch(story['expiresAt']) <= now:
                    continue
                if not self.db.execute('SELECT 1 FROM story_coverage WHERE story_id=?', (story['storyId'],)).fetchone():
                    excluded = 'coverage_gap' if s.get('coverageWindowHasGap') else ''
                    if not receiver['connected']:
                        excluded = ('receiver_stale' if receiver['status'] == 'connected'
                                    else 'receiver_' + receiver['status'])
                    self.write_coverage(story['storyId'], {
                        'storyId': story['storyId'], 'publishedAt': story['publishedAt'],
                        'publishedEpoch': epoch(story['publishedAt']), 'firstSeenAt': clock_timestamp(now),
                        'firstSeenEpoch': now, 'collectionTrigger': s.get('lastPollTrigger', 'poll'),
                        'baseline': baseline, 'excludedReason': excluded,
                        'pushCorrelation': 'awaiting_push', 'targets': {},
                    })
                for candidate in story['destinations']:
                    link = ticket_link(candidate)
                    if not link:
                        continue
                    key = hashlib.sha256((story['storyId']+'\n'+link).encode()).hexdigest()
                    payload = {k: story.get(k) for k in ('storyId', 'publishedAt', 'expiresAt',
                                                       'imageUrl', 'imageWidth', 'imageHeight')}
                    payload['link'] = link
                    row = self.db.execute('SELECT status,payload FROM outbox WHERE key=?', (key,)).fetchone()
                    if row is None:
                        self.db.execute('INSERT INTO outbox VALUES(?,?,?,?,?,0,0,?)',
                                        (key, story['storyId'], epoch(story['expiresAt']), json.dumps(payload),
                                         'pending' if payload['imageUrl'] else 'held', '{}'))
                    elif row[0] not in ('delivered', 'expired'):
                        # Refresh signed URLs without resetting destination receipts.
                        previous = json.loads(row[1])
                        for name in ('imageBase64','imageMime'):
                            if name in previous:
                                payload[name] = previous[name]
                        if canonical(previous) != canonical(payload):
                            self.db.execute('UPDATE outbox SET payload=? WHERE key=?', (json.dumps(payload), key))
            # Persist snapshot, outbox and only the pre-fetch high-water mark in one transaction.
            # A push received during collection remains pending for the next collection.
            if self.config.get('pushMode') != 'push_only':
                s['consumedSignalSequence'] = max(s.get('consumedSignalSequence', 0), s.get('reservedSignalSequence', 0))
            interval = (0 if self.config.get('pushMode') == 'push_only'
                        else SAFETY_PERIOD if self.event_enabled() else self.poll_period())
            s.update(nextPoll=now+interval+random.uniform(0, 10) if interval else 0,
                     activePollPeriodSeconds=interval)
            s['coverageWindowHasGap'] = not receiver['connected']
            self.refresh_coverage(receiver, force=True)
        else:
            s['coverageWindowHasGap'] = True
            s['failures'] += 1
            # A suspended account is usually fixed by the owner within hours: keep the normal (at most 1 h) backoff.
            if ((result['status'] == 'auth_required' and result.get('reason') != 'account_suspended')
                    or result.get('reason') == 'session_write_failed'):
                delay = AUTH_BACKOFF_SECONDS
            elif result['status'] == 'rate_limited':
                minimum = 21600 if 'pollIntervalSeconds' in self.config or self.config.get('collectionBackend') == 'json' else 3600
                delay = max(minimum, result.get('retryAfterSeconds', 0))
            else:
                delay = min(3600, self.poll_period()*2**min(s['failures'], 5))
            if result['status'] == 'auth_required' or result.get('reason') == 'session_write_failed':
                # Only this account waits; another ready account takes the next read at once.
                entry.update(status='auth_required', reason=str(result.get('reason') or '')[:48],
                             blockedUntil=now+delay, failedAt=result['checkedAt'],
                             probeAfterSequence=max(s.get('reservedAccountSequence', 0), entry.get('probeAfterSequence', 0)),
                             sessionFingerprint=self.session_fingerprint(account))
                s['retryCause'] = 'auth'
                # The fallen account just tried, so any choice now is another account (in turn or its one probe).
                failover = self.choose_account(now, s.get('reservedAccountSequence', 0)) is not None
                if failover:
                    s.update(nextPoll=now, retryNotBefore=0, sourceStatus=previous_status,
                             lastFailover={'from': account, 'at': result['checkedAt']})
                else:
                    s['nextPoll'] = s['retryNotBefore'] = self.source_resume_epoch(now)
            elif (result['status'] != 'rate_limited'
                  and s.get('lastFailoverSequence') != s.get('reservedAccountSequence', 0)
                  and any(self.account_ready(other, now) for other in self.account_ids() if other != account)):
                # An inconclusive read can belong to one account's session (11/12/2026: the second
                # account got only the app shell). The other account reads the same signal once
                # before the shared backoff; 429 is the IP's and never hands over.
                failover = True
                s.update(nextPoll=now, retryNotBefore=0, retryCause='source', sourceStatus=previous_status,
                         lastFailover={'from': account, 'at': result['checkedAt'],
                                       'reason': str(result.get('reason') or '')[:48]})
            else:
                s['nextPoll'] = now + delay
                s['retryNotBefore'] = s['nextPoll']
                s['retryCause'] = result['status'] if result['status'] == 'rate_limited' else 'source'
            if failover:
                s['lastFailoverSequence'] = s.get('reservedAccountSequence', 0)
        if self.config.get('pushMode') == 'push_only':
            batch = s.get('pushBatch')
            if failover and batch:
                # The fallen account's read does not spend one of the signal's attempts.
                batch['attempts'] = max(0, batch['attempts']-1)
            self.settle_push_batch(result, now)
            batch = s.get('pushBatch')
            if failover and batch:
                batch['nextAttemptEpoch'] = now
                self.update_push_settlement(batch)
        self.db.execute('DELETE FROM polls WHERE at<?', (now-7*86400,))
        self.db.execute("DELETE FROM outbox WHERE expires<? AND status='delivered'", (now-30*86400,))
        self.db.execute("""DELETE FROM story_coverage WHERE CAST(json_extract(value, '$.firstSeenEpoch') AS REAL)<?
            AND NOT EXISTS (SELECT 1 FROM outbox WHERE outbox.story_id=story_coverage.story_id AND outbox.status!='delivered')""", (now-30*86400,))
        self.save()

    def flush(self, send=ingest, media_fetch=fetch_media):
        now = self.clock()
        expired = self.db.execute("UPDATE outbox SET status='expired' WHERE expires<=? AND status NOT IN ('delivered','expired','unknown')", (now,)).rowcount
        if expired:
            self.state['lastOutboxProgressAt'] = clock_timestamp(now)
        self.commit()
        rows = self.db.execute("SELECT key,payload,attempts,status,receipt FROM outbox WHERE due<=? AND expires>? AND status NOT IN ('delivered','expired','unknown') ORDER BY due LIMIT 2", (now, now)).fetchall()
        for key, text, attempts, previous_status, previous_receipt in rows:
            payload = json.loads(text)
            if not payload.get('imageUrl'):
                self.db.execute('UPDATE outbox SET status=\'held\',due=? WHERE key=?', (now+PERIOD, key))
                continue
            if not payload.get('imageBase64'):
                reads = self.db.execute('SELECT count(*) FROM media_reads WHERE at>?', (now-86400,)).fetchone()[0]
                if reads >= 20:
                    self.db.execute('UPDATE outbox SET due=? WHERE key=?', (now+3600,key))
                    continue
                self.db.execute('INSERT INTO media_reads VALUES(?)', (now,))
                self.commit()
                self.state['mediaRequests'] = self.state.get('mediaRequests', 0)+1
                # CDN requests carry no Instagram cookies, authorization or password.
                try:
                    ua = json.loads(self.session_path().read_text()).get('user_agent','UOLInstagramMonitor/1.0')
                except (OSError,ValueError):
                    ua = 'UOLInstagramMonitor/1.0'
                media = media_fetch(payload, ua)
                if not media:
                    self.db.execute('UPDATE outbox SET due=? WHERE key=?', (now+PERIOD,key))
                    continue
                payload.update(media)
                self.db.execute('UPDATE outbox SET payload=? WHERE key=?', (json.dumps(payload),key))
            # The Worker intake is idempotent; source crash only repeats intake.
            self.db.execute("UPDATE outbox SET due=?,attempts=attempts+1 WHERE key=?", (now+PERIOD, key))
            self.commit()
            receipt = send(self.config, payload)
            status = receipt.get('status', 'pending')
            targets = receipt.get('targets') or {}
            if status == 'unknown' and any(v.get('status') in ('pending','failed_safe','held','in_flight','reconciling') for v in targets.values()):
                status = 'pending'
            if status not in ('delivered','expired','unknown','held'):
                status = 'pending'
            self.db.execute('UPDATE outbox SET status=?,due=?,receipt=? WHERE key=?',
                            (status, self.clock()+min(3600, PERIOD*2**min(attempts, 5)), json.dumps(receipt), key))
            previous = json.loads(previous_receipt)
            progress = lambda value: {'status': value.get('status'),
                'targets': {name: {key: target.get(key) for key in ('status','messageId','imageConfirmed')}
                            for name, target in (value.get('targets') or {}).items()}}
            if status != previous_status or progress(previous) != progress(receipt):
                self.state['lastOutboxProgressAt'] = clock_timestamp(self.clock())
            coverage = self.db.execute('SELECT value FROM story_coverage WHERE story_id=?', (payload['storyId'],)).fetchone()
            if coverage:
                entry = json.loads(coverage[0])
                entry['targets'][key] = {name: {field: target.get(field) for field in ('status','imageConfirmed')}
                                         for name, target in targets.items()}
                self.write_coverage(payload['storyId'], entry, coverage[0])
            if status == 'delivered':
                payload.pop('imageBase64',None)
                payload.pop('imageMime',None)
                self.db.execute('UPDATE outbox SET payload=? WHERE key=?', (json.dumps(payload),key))
                self.state['lastDelivered'] = {'storyId': payload['storyId'], 'link': payload['link'],
                                               'targets': targets, 'observedAt': timestamp()}
        self.db.execute('DELETE FROM media_reads WHERE at<?', (now-86400,))
        # Expired pictures are not kept in the retained metadata history.
        for key,text in self.db.execute("SELECT key,payload FROM outbox WHERE status='expired'").fetchall():
            payload = json.loads(text)
            if 'imageBase64' in payload:
                payload.pop('imageBase64',None);payload.pop('imageMime',None)
                self.db.execute('UPDATE outbox SET payload=? WHERE key=?',(json.dumps(payload),key))
        self.save()

    def account_summary(self):
        """What the phone shows about each account: logged out and last good read."""
        summary = {}
        for account in self.account_ids():
            entry = self.state['instagramAccounts'][account]
            summary[account] = {'loggedOut': entry.get('status') == 'auth_required',
                                'lastSuccessAt': entry.get('lastSuccessAt')}
        return summary

    def check_relogin(self, exchange=relogin.exchange, apply=relogin.apply_login):
        """At most once a minute: a login the owner made on the phone."""
        now = self.clock()
        if now < self._next_relogin:
            return
        self._next_relogin = now + relogin.PERIOD
        # A 429 wait is shared by the accounts: leave the login waiting instead of testing it now.
        if self.state.get('retryCause') != 'auth' and now < self.state.get('retryNotBefore', 0):
            return
        answer = exchange(self.config)
        request = (answer or {}).get('request')
        if not request:
            return
        account = request.get('account')
        if account not in self.account_ids():
            error = 'install_failed'
        else:
            try:
                error = apply(self.directory, account, self.session_path(account), request.get('cookies'))
            except Exception:
                error = 'install_failed'
        if not error:
            self.state['instagramAccounts'][account].update(
                status='active', blockedUntil=0, reason='', lastSuccessAt=clock_timestamp(now),
                recoveredAt=clock_timestamp(now))
            self.state['instagramAccounts'][account].pop('sessionFingerprint', None)
            # The phone hears it with the next heartbeat, without waiting 15 minutes.
            self.state['lastHeartbeatEpoch'] = 0
            self.save()
        exchange(self.config, {'id': request.get('id'), 'ok': not error, 'error': error})

    def publish_health(self, send=heartbeat):
        now = self.clock()
        status = self.state['sourceStatus']
        logged_out = sorted(a for a, v in self.account_summary().items() if v['loggedOut'])
        if (status == self.state.get('lastHeartbeatStatus')
                and logged_out == self.state.get('lastHeartbeatLoggedOut', [])
                and now - self.state.get('lastHeartbeatEpoch', 0) < 900):
            return
        if now < self.state.get('healthRetryAt', 0):
            return
        self.validate_local_session()
        payload = {'sourceStatus': status, 'observedAt': self.state.get('lastObservationAt'),
                   'lastSuccessAt': self.state.get('lastSuccessAt'),
                   'reason': (self.state.get('lastResult') or {}).get('reason', '')}
        # Keep the existing remote enum contract; detailed JSON diagnostics stay local.
        payload['reason'] = {'api_error': 'no_validated_story_structure',
            'invalid_clock': 'transport_error', 'malformed_json': 'malformed_story_payload',
            'non_json_response': 'no_validated_story_structure',
            'unexpected_response_url': 'http_auth_required' if status == 'auth_required' else 'redirect_not_allowed',
            'account_suspended': 'http_auth_required',
            'profile_identity_mismatch': 'malformed_story_payload',
            'owner_mismatch': 'malformed_story_payload'}.get(payload['reason'], payload['reason'])
        # Current Worker accepts and ignores additive fields; its public contract stays intact.
        payload.update(coverage=self.state.get('coverage', {}), pushReceiver=self.state.get('pushReceiver', {}),
                       localSessionValidation=self.state['localSessionValidation'],
                       accounts=self.account_summary())
        if send(self.config, payload):
            self.state.update(lastHeartbeatStatus=status, lastHeartbeatEpoch=now, lastHeartbeatLoggedOut=logged_out,
                              healthRetryAt=0, remoteHealthPublished=True)
        else:
            self.state.update(healthRetryAt=now+300, remoteHealthPublished=False)
        self.save()


class StorageUsageWorker:
    """One background worker; the Story loop only polls completed results."""
    def __init__(self, observer, interval):
        self.observer, self.interval = observer, interval
        self.future = None
        self.next_due = 0
        self.outcome = observer.state.get('lastOutcome', 'not_started')
        self.wake, self.stopped = threading.Event(), threading.Event()
        self.thread = threading.Thread(target=self._run, name='storage-usage', daemon=True)
        self.thread.start()

    def _run(self):
        while True:
            self.wake.wait()
            self.wake.clear()
            if self.stopped.is_set():
                return
            future = self.future
            future.set_running_or_notify_cancel()
            try:
                outcome = self.observer.run_if_due()['outcome']
            except Exception:
                outcome = 'failed'
            future.set_result(outcome)

    def tick(self):
        if self.future is not None and self.future.done():
            self.outcome = self.future.result()
            self.future = None
        now = self.observer.clock()
        if (not self.stopped.is_set() and self.future is None
                and now >= max(self.next_due, self.observer.state['nextEpoch'])):
            # Even failures before the observer's durable reservation stay bounded.
            self.next_due = now + self.interval
            self.future = Future()
            self.wake.set()
        return self.outcome

    def close(self):
        # Do not join a network call on --once, shutdown, or a Story-loop failure.
        self.stopped.set()
        self.wake.set()


def run(directory, config_path, once=False):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    if directory.is_symlink() or directory.stat().st_mode & 0o077:
        raise ValueError('private_directory_required')
    config = private_config(config_path)
    with open(directory / 'monitor.lock', 'a') as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        monitor = Monitor(directory, config)
        storage_observer = None
        if (directory / 'storage-usage.json').exists():
            # Optional observer failure must not stop the independent Story pipeline.
            try:
                from storage_usage import INTERVAL, StorageUsageObserver
                storage_observer = StorageUsageWorker(
                    StorageUsageObserver(directory / 'storage-usage.json'), INTERVAL)
            except Exception:
                monitor.state['storageUsageObserver'] = 'unavailable'
        try:
            while True:
                monitor.loop_checkpoint()
                if storage_observer is not None:
                    try:
                        monitor.state['storageUsageObserver'] = storage_observer.tick()
                    except Exception:
                        monitor.state['storageUsageObserver'] = 'failed'
                if monitor.reserve_poll():
                    try:
                        if config.get('collectionBackend') == 'json':
                            from instagram_json import JsonInstagramClient
                            result = JsonInstagramClient(monitor.session_path(),
                                profile_identity=monitor._reserved_profile_identity).collect()
                        else:
                            result = InstagramClient(monitor.session_path()).collect()
                        if config.get('browserGateFallback') is True:
                            from instagram_browser import browser_gate_fallback
                            result = browser_gate_fallback(result, monitor.session_path(), enabled=True)
                    except SessionError as e:
                        result = {'checkedAt': timestamp(), 'status': 'auth_required', 'reason': e.reason,
                                  'requests': 0, 'duration_ms': 0, 'body_bytes': 0, 'stories': []}
                    monitor.record(result)
                monitor.flush()
                if not once and config.get('phoneRelogin', True):
                    monitor.check_relogin()
                monitor.publish_health()
                monitor.loop_checkpoint()
                if once:
                    return monitor.state
                time.sleep(2 if config.get('pushMode', 'poll') != 'poll' else 15)
        finally:
            if storage_observer is not None:
                storage_observer.close()


def main():
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--data-dir', type=Path, required=True)
    p.add_argument('--config-file', type=Path, required=True)
    p.add_argument('--once', action='store_true')
    a = p.parse_args()
    try:
        run(a.data_dir, a.config_file, a.once)
    except BlockingIOError:
        print(json.dumps({'status': 'locked'}))
    except Exception as e:
        print(json.dumps({'status': 'failed', 'reason': type(e).__name__}))
        raise SystemExit(1)


if __name__ == '__main__':
    main()
