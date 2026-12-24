"""Bounded Oracle-only supervision; reads existing state, never collects Stories."""
import argparse
from contextlib import closing
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import subprocess
import time
import urllib.error
import urllib.request
import uuid

from trial import atomic_json

SERVICES = ('uol-instagram-monitor', 'uol-instagram-push', 'beeper-preview-gateway', 'saquetto-drops')
# An open problem is repeated once a day: a single missed notice must not silence it forever.
REMINDER_SECONDS = 86400
# The phone notification is the trigger that actually delivers Stories: warn when it goes quiet.
PHONE_SILENCE_SECONDS = 72 * 3600
# Rejections of the server receiver stop mattering after a quiet week.
REJECTION_QUIET_SECONDS = 7 * 86400
# Sparse sources: one observation newer than the failure is the whole evidence.
SINGLE_EVIDENCE = ('phone_silent', 'push_rejections', 'code_drift', 'code_drift_unchecked')
MAX_ATTEMPTS = 20
# Avisos na hora só para o que pede ação do dono ou impede entrega (dono, 10/12/2026: "acho eles chatíssimos").
# O resto (métricas, cota, Story recusado, coletas do Instagram, código diferente do main) vai num resumo diário
# às DIGEST_HOUR_UTC (09h BRT), com o que abriu, o que fechou e o que continua aberto.
IMMEDIATE_PREFIXES = ('service:', 'monitor_loop', 'push_blocked', 'instagram_auth', 'delivery_backlog',
                      'capacity:', 'oracle_disk', 'credential:')
DIGEST_HOUR_UTC = 12
DIGEST_MAX_LINES = 40
RESERVED_ATTEMPTS = 5
MAX_OUTBOX = 100
RECOVERY_SECONDS = 300
RECOVERY_MAX_GAP = 600
# Push connection alert: continuous bad samples required before it is raised.
PUSH_DOWN_SECONDS = 600
# Samples further apart than this are not a continuous run (supervisor was not running).
PUSH_SAMPLE_GAP_SECONDS = 900
# UTC rollover grace: matches the Worker's 45-minute window after 00:00 UTC
# while waiting for the first 15-minute Analytics collection of the new day.
METRICS_ROLLOVER_GRACE_SECONDS = 45 * 60
# Self-healing Cloudflare conditions (metrics sampling hiccup, optional work deferred by the
# quota guard) only notify after this many continuous seconds; shorter blips recover by themselves.
SUSTAINED_SECONDS = {'metrics_failed': 3600, 'quota_deferred': 7200}
# Story destinations in the Worker receipt, with the names the owner knows them by.
STORY_TARGET_LABELS = {'main': 'Telegram', 'canal2': 'Canal 2', 'discord': 'Discord', 'beeper': 'WhatsApp'}
STORY_DONE_STATUSES = ('confirmed', 'skipped', 'expired')
# Installed code compared with the public main branch once a day (three small GETs).
DRIFT_SOURCES = (('/opt/uol-instagram-monitor', 'services/uol-ticket-research'),
                 ('/opt/beeper-preview-gateway/src', 'services/beeper-preview-gateway/src'),
                 ('/opt/saquetto-drops/src', 'services/saquetto-drops/src'))
DRIFT_TREE_URL = 'https://api.github.com/repos/leosaquetto/uol-bot/git/trees/main:{}'
DRIFT_FILE = re.compile(r'[A-Za-z0-9_.-]{1,80}\.(?:py|js|mjs|cjs)')
DRIFT_CHECK_SECONDS = 86400
DRIFT_RETRY_SECONDS = 3600
# A merge is normally installed the same day; only a difference older than this is reported.
DRIFT_GRACE_SECONDS = 86400
DRIFT_UNCHECKED_SECONDS = 3 * 86400
PUSH_REJECTION_KEYS = frozenset({
    'frames_rejected_' + reason for reason in
    ('type', 'size', 'json', 'shape', 'hello', 'ready', 'channel', 'version', 'data')
} | {'frames_unknown_message_type', 'notifications_ignored_decryption',
     'notifications_ignored_classification', 'ack_failed'} | {
    'storage_rejected_' + reason for reason in
    ('pending_limit', 'payload_limit', 'identity_limit', 'packet_limit',
     'version_conflict', 'unavailable')
})
PUSH_DIAGNOSTIC_KEYS = PUSH_REJECTION_KEYS | frozenset({
    'receiver_start', 'connect_attempt', 'connection_open', 'connection_ready',
    'connection_error', 'connection_closed', 'frames_received',
    'notifications_persisted', 'notifications_replayed', 'notifications_signalled',
    'ack_attempted', 'ack_sent',
})


def instant(value):
    try:
        parsed = dt.datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return parsed.timestamp() if parsed.tzinfo else None
    except (ValueError, TypeError, OverflowError):
        return None


def iso(now):
    return dt.datetime.fromtimestamp(now, dt.timezone.utc).isoformat().replace('+00:00', 'Z')


def utc_day_bounds(now):
    day_start = dt.datetime.fromtimestamp(now, dt.timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0)
    midnight = day_start.timestamp()
    day = day_start.date().isoformat()
    previous_day = (day_start.date() - dt.timedelta(days=1)).isoformat()
    return day, previous_day, midnight


def metric_fresh(observed_at, observed_day, now, allow_rollover=False):
    if observed_at is None:
        return False
    day, previous_day, midnight = utc_day_bounds(now)
    if observed_day == day and -60 <= now - observed_at <= 1800:
        return True
    if not allow_rollover:
        return False
    since_midnight = now - midnight
    return (observed_day == previous_day
            and 0 <= since_midnight <= METRICS_ROLLOVER_GRACE_SECONDS
            and observed_at <= midnight
            and midnight - observed_at <= 1800)
def instagram_accounts(status):
    """Per-account state written by the monitor; empty for the old single-account status."""
    accounts = status.get('instagramAccounts')
    if not isinstance(accounts, dict):
        return {}
    return {key: value for key, value in sorted(accounts.items())
            if isinstance(key, str) and re.fullmatch(r'[a-z]', key) and isinstance(value, dict)}


def account_label(account):
    return 'conta ' + account.upper()


def account_summary(status):
    """Small panel line per account: state, reads and when it last read."""
    return {key: {'status': value.get('status') if value.get('status') in ('active', 'auth_required') else 'unknown',
                  'reason': str(value.get('reason') or '')[:48], 'reads': value.get('reads', 0),
                  'lastSuccessAt': value.get('lastSuccessAt'), 'failedAt': value.get('failedAt'),
                  'recoveredAt': value.get('recoveredAt')}
            for key, value in instagram_accounts(status).items()}


def story_items(progress):
    """Per-destination Story rows exported by the monitor, or None when it does not export them."""
    items = progress.get('items')
    if not isinstance(items, list):
        return None
    valid = []
    for item in items:
        if (isinstance(item, dict) and isinstance(item.get('storyId'), str)
                and re.fullmatch(r'[0-9A-Za-z_]{1,40}', item['storyId'])
                and isinstance(item.get('targets'), dict)):
            valid.append(item)
    return valid


def story_label(item):
    slug = item.get('slug')
    return slug if isinstance(slug, str) and re.fullmatch(r'[A-Za-z0-9-]{1,80}', slug) else 'sem link'


def target_state(target):
    """done, refused (the Worker will not try again) or waiting."""
    if not isinstance(target, dict):
        return 'waiting'
    status, error = target.get('status'), str(target.get('error') or '')
    if status in STORY_DONE_STATUSES:
        return 'done'
    if status == 'held' and (re.fullmatch(r'upstream_http_[0-9]{3}', error) or error == 'retry_limit_reached'):
        return 'refused'
    return 'waiting'


def targets_in(item, state):
    return [name for name in STORY_TARGET_LABELS
            if name in item['targets'] and target_state(item['targets'][name]) == state]


def refusal_reason(target):
    error = str((target or {}).get('error') or '')
    if re.fullmatch(r'upstream_http_[0-9]{3}', error):
        return 'HTTP ' + error[-3:]
    return 'tentativas esgotadas'


def labels(names):
    names = [STORY_TARGET_LABELS[name] for name in names]
    return names[0] if len(names) == 1 else ', '.join(names[:-1]) + ' e ' + names[-1]


def refusal_message(item, refused):
    confirmed = [name for name in STORY_TARGET_LABELS
                 if (item['targets'].get(name) or {}).get('status') == 'confirmed']
    reasons = sorted({refusal_reason(item['targets'][name]) for name in refused})
    text = ('Stories: ' + labels(refused) + (' recusou' if len(refused) == 1 else ' recusaram') + ' o Story '
            + story_label(item) + ' (' + ', '.join(reasons) + ') e o Worker não tenta de novo. ')
    text += ('Já saiu no ' + labels(confirmed) + '. ') if confirmed else 'Nenhum outro destino confirmou ainda. '
    return text + 'Conferir o serviço desse destino na Oracle.'


def git_blob_sha(path):
    data = Path(path).read_bytes()
    return hashlib.sha1(b'blob ' + str(len(data)).encode() + b'\0' + data).hexdigest()


def fetch_tree(repo_dir):
    """Blob SHAs of one directory of the public main branch; no credential is sent."""
    request = urllib.request.Request(DRIFT_TREE_URL.format(repo_dir), headers={
        'User-Agent': 'uol-oracle-supervisor', 'Accept': 'application/vnd.github+json'})
    with urllib.request.urlopen(request, timeout=10) as response:
        body = response.read(1024 * 1024 + 1)
    if len(body) > 1024 * 1024:
        raise ValueError('tree_limit')
    tree = json.loads(body)
    if tree.get('truncated') or not isinstance(tree.get('tree'), list):
        raise ValueError('tree_incomplete')
    return {entry['path']: entry['sha'] for entry in tree['tree']
            if isinstance(entry, dict) and entry.get('type') == 'blob'
            and isinstance(entry.get('path'), str) and isinstance(entry.get('sha'), str)
            and DRIFT_FILE.fullmatch(entry['path']) and not entry['path'].startswith('test')}


def private_json(path, maximum=1024 * 1024):
    fd = os.open(path, os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0))
    with os.fdopen(fd) as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_uid != os.getuid()):
            raise ValueError('private_file_required')
        text = stream.read(maximum + 1)
    if len(text.encode('utf-8')) > maximum:
        raise ValueError('private_file_limit')
    value = json.loads(text)
    if not isinstance(value, dict):
        raise ValueError('private_object_required')
    return value


def read_optional(path):
    try:
        return private_json(path)
    except (OSError, ValueError):
        return {}


def unit_state(name):
    if name not in SERVICES:
        raise ValueError('service_not_allowed')
    try:
        result = subprocess.run(['systemctl', 'show', name + '.service',
                                 '--property=ActiveState', '--value'],
                                capture_output=True, text=True, timeout=5)
        return result.stdout.strip() if result.returncode == 0 else 'unavailable'
    except (OSError, subprocess.TimeoutExpired):
        return 'unavailable'


def push_summary(directory):
    path = Path(directory) / 'push.sqlite'
    try:
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_uid != os.getuid()):
            return {'status': 'unavailable'}
        with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
            receiver = db.execute('SELECT status,observed_at FROM receiver_state WHERE id=1').fetchone()
            row = db.execute("SELECT count(*),coalesce(sum(state='pending'),0),"
                             "coalesce(sum(length(CAST(packet AS BLOB))),0) FROM push_events").fetchone()
            has_diagnostics = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                         "AND name='receiver_diagnostics'").fetchone() is not None
            diagnostics = {}
            if has_diagnostics:
                for key, count, last_at in db.execute('SELECT key,count,last_at FROM receiver_diagnostics'):
                    if (key in PUSH_DIAGNOSTIC_KEYS and type(count) is int and count >= 0
                            and isinstance(last_at, (int, float)) and 0 <= last_at < 1e15):
                        diagnostics[key] = {'count': count, 'lastEpoch': last_at / 1000}
            signals = {}
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='signals'").fetchone():
                # The phone relay stores JSON with its origin; the server receiver stores a fixed evidence name.
                phone = db.execute("SELECT max(received_at) FROM signals WHERE profile='clubeuol' "
                                   "AND evidence LIKE '%external_notification%'").fetchone()[0]
                native = db.execute("SELECT count(*) FROM signals WHERE profile='clubeuol' "
                                    "AND evidence IN ('story_uri','structured_story_owner')").fetchone()[0]
                signals = {'lastPhoneEpoch': phone / 1000 if phone else None, 'serverStories': native}
        return {'status': receiver[0] if receiver else 'starting', 'signals': signals,
                'observedEpoch': receiver[1] / 1000 if receiver else None,
                'eventCount': row[0], 'pendingCount': row[1], 'payloadBytes': row[2],
                'diagnosticsStatus': 'available' if has_diagnostics else 'legacy_unavailable',
                'diagnostics': diagnostics}
    except (OSError, ValueError, sqlite3.Error):
        return {'status': 'unavailable'}


def valid_destination(value):
    """Private ntfy destination (the saquettoOS bridge). Never kept in the repository."""
    value = value if isinstance(value, dict) else {}
    server, topic, token = (value.get(key, '') for key in ('server', 'topic', 'token'))
    if (not all(isinstance(item, str) for item in (server, topic, token)) or not server.startswith('https://')
            or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', topic) or any(char in token for char in '\r\n')):
        raise ValueError('notification_destination_not_allowed')
    return {'server': server.rstrip('/') + '/', 'topic': topic, 'token': token}


def publish(payload, destination):
    """No redirects, attachments, cookies, or credentials in messages."""
    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *args, **kwargs):
            return None
    body = ''.join(char for char in payload['message'] if char == '\n' or char.isprintable())[:3000]
    title = payload.get('title') or 'UOL - supervisao'
    envelope = {'id': 'uol-supervisor-' + payload['id'], 'source': 'saquettoos', 'title': title,
                'body': body, 'route': 'saquettoOS://home'}
    message = {'topic': destination['topic'], 'title': title,
               'priority': 4 if payload['critical'] else 3,
               'message': json.dumps(envelope, ensure_ascii=False, separators=(',', ':'))}
    headers = {'Content-Type': 'application/json', 'User-Agent': 'UOLOperations/1.0'}
    if destination['token']:
        headers['Authorization'] = 'Bearer ' + destination['token']
    request = urllib.request.Request(destination['server'], method='POST', headers=headers,
                                     data=json.dumps(message, ensure_ascii=False).encode('utf-8'))
    try:
        with urllib.request.build_opener(NoRedirect()).open(request, timeout=10) as response:
            body = response.read(8193)
            if len(body) > 8192:
                return {'outcome': 'uncertain'}
            result = json.loads(body)
            return {'outcome': 'accepted' if isinstance(result.get('id'), str) else 'uncertain'}
    except urllib.error.HTTPError as error:
        try:
            retry = error.headers.get('Retry-After', '')
            try:
                retry_seconds = min(86400, max(0, int(retry)))
            except ValueError:
                try:
                    import email.utils
                    retry_seconds = min(86400, max(0, email.utils.parsedate_to_datetime(retry).timestamp() - time.time()))
                except (ValueError, TypeError, AttributeError):
                    retry_seconds = 0
            return {'outcome': 'retry' if error.code == 429 or error.code >= 500 else 'rejected',
                    'retryAfter': retry_seconds}
        finally:
            error.close()
    except (TimeoutError, urllib.error.URLError, OSError, ValueError):
        return {'outcome': 'uncertain'}


class Supervisor:
    def __init__(self, directory, config, clock=time.time, sender=None):
        self.directory, self.config = Path(directory), config
        destination = valid_destination(config.get('ntfy'))
        self.clock, self.sender = clock, sender or (lambda payload: publish(payload, destination))
        expiries = config.get('credentialExpiries', [])
        if not isinstance(expiries, list) or len(expiries) > 20:
            raise ValueError('credential_metadata_invalid')
        for entry in expiries:
            if (not isinstance(entry, dict) or entry.get('name') != 'analytics-read'
                    or instant(entry.get('expiresAt')) is None):
                raise ValueError('credential_metadata_invalid')
        self.path = self.directory / 'supervisor-state.json'
        self.state = private_json(self.path) if self.path.exists() else {
            'startedAt': iso(clock()), 'lastRunAt': None, 'incidents': {},
            'serviceFailures': {}, 'outbox': [], 'publicationAttempts': [],
        }
        # A reserved request may already have reached the remote service. Recover
        # it before any queue compaction, including observe-only executions.
        self.recover_reservations()

    def recover_reservations(self):
        changed = False
        for entry in self.state['outbox']:
            if entry.get('outcome') == 'in_flight':
                entry['outcome'] = 'uncertain'
                changed = True
        if changed:
            self.save()

    def save(self):
        atomic_json(self.path, self.state)

    def collect(self):
        try:
            self.update_drift(self.clock())
        except Exception:
            pass  # The comparison never blocks the delivery checks.
        return {'units': {name: unit_state(name) for name in SERVICES},
                'status': read_optional(self.directory / 'status.json'),
                'loop': read_optional(self.directory / 'loop-heartbeat.json'),
                'usage': read_optional(self.directory / 'storage-usage-state.json'),
                'push': push_summary(self.directory),
                'disk': os.statvfs(self.directory)}

    def push_down_since(self, bad, now):
        """Start of the current run of bad push samples; a good sample or a gap restarts it."""
        if not bad:
            self.state.pop('pushDownSince', None)
            self.state.pop('pushDownLastSeen', None)
            return None
        since = instant(self.state.get('pushDownSince'))
        last = instant(self.state.get('pushDownLastSeen'))
        if since is None or last is None or not 0 <= now - last <= PUSH_SAMPLE_GAP_SECONDS:
            since = now
        self.state['pushDownSince'] = iso(since)
        self.state['pushDownLastSeen'] = iso(now)
        return since

    def sustained_since(self, key, bad, now):
        """Start of the current continuous run of bad samples for key; a good sample or a gap restarts it."""
        runs = self.state.setdefault('badRuns', {})
        if not bad:
            runs.pop(key, None)
            return None
        run = runs.get(key) or {}
        since, last = instant(run.get('since')), instant(run.get('lastSeen'))
        if since is None or last is None or not 0 <= now - last <= PUSH_SAMPLE_GAP_SECONDS:
            since = now
        runs[key] = {'since': iso(since), 'lastSeen': iso(now)}
        return since

    def long_enough(self, key, bad, now):
        since = self.sustained_since(key, bad, now)
        return since is not None and now - since >= SUSTAINED_SECONDS[key]

    def evaluate(self, sources, now):
        issues = {}
        def add(key, message, critical=False):
            issues[key] = {'message': message, 'critical': critical}
        for name in SERVICES:
            active = sources.get('units', {}).get(name) == 'active'
            failures = 0 if active else self.state['serviceFailures'].get(name, 0) + 1
            self.state['serviceFailures'][name] = failures
            if failures >= 2:
                add('service:' + name, name + ': serviço sem atividade em duas verificações.', True)
        started = instant(self.state['startedAt']) or now
        status, loop = sources.get('status', {}), sources.get('loop', {})
        alive = instant(loop.get('loopAliveAt') or status.get('loopAliveAt'))
        if now - started >= 300 and (alive is None or alive > now + 60 or now - alive > 300):
            add('monitor_loop', 'Monitor: indicador de vida ausente ou antigo por mais de cinco minutos.', True)
        push = sources.get('push', {})
        observed = push.get('observedEpoch')
        push_bad = (push.get('status') != 'connected' or observed is None
                    or observed > now + 60 or now - observed > 600)
        # A single sample during a normal reconnect is not an outage: alert only
        # after ten continuous minutes of bad samples, as the message says.
        down_since = self.push_down_since(push_bad, now)
        if now - started >= 600 and down_since is not None and now - down_since >= PUSH_DOWN_SECONDS:
            add('push_connection', 'Instagram push: conexão sem confirmação recente há dez minutos.')
        if push.get('status') in ('registration_requires_review', 'push_storage_unavailable',
                'push_pending_limit', 'push_payload_limit', 'push_identity_limit'):
            add('push_blocked', 'Instagram push: recepção interrompida; inscrição ou armazenamento exige revisão.', True)
        diagnostics = push.get('diagnostics') or {}
        recent_rejection = any(isinstance(item, dict) and type(item.get('count')) is int and item['count'] > 0
               and isinstance(item.get('lastEpoch'), (int, float))
               and -60 <= now - item['lastEpoch'] <= 1800
               for key, item in diagnostics.items() if key in PUSH_REJECTION_KEYS)
        if recent_rejection and not self.can_recover('push_rejections', sources, now):
            add('push_rejections', 'Instagram push: recepção registrou descarte, falha de interpretação ou ACK. Revisar os contadores protegidos.')
        phone = (push.get('signals') or {}).get('lastPhoneEpoch')
        if isinstance(phone, (int, float)) and now - phone > PHONE_SILENCE_SECONDS:
            add('phone_silent', 'Stories: o aviso do iPhone não dispara há mais de 72 horas. Conferir o Atalho e as '
                'notificações; sem ele nenhum Story é buscado.', True)
        settlement = status.get('pushSettlement') or {}
        exhausted = settlement.get('exhaustedBatches')
        seen_exhausted = self.state.get('pushSettlementExhaustedSeen', 0)
        if type(seen_exhausted) is not int or seen_exhausted < 0:
            seen_exhausted = 0
        new_exhaustion = type(exhausted) is int and exhausted > seen_exhausted
        if type(exhausted) is int and exhausted >= seen_exhausted:
            self.state['pushSettlementExhaustedSeen'] = exhausted
        if settlement.get('status') == 'unresolved' or new_exhaustion:
            add('push_settlement', 'Instagram push: tentativas do sinal terminaram sem confirmar o Story esperado. Nenhum polling foi reativado.')
        accounts = instagram_accounts(status)
        if len(accounts) > 1:
            # One alert per fallen account, at once, saying which one fell and which keeps reading.
            up = [key for key, value in accounts.items() if value.get('status') == 'active']
            for key, value in accounts.items():
                if value.get('status') != 'auth_required':
                    continue
                reason = value.get('reason')
                fell = ('foi suspensa' if reason == 'account_suspended'
                        else 'deslogou' if reason == 'invalid_session_file'
                        else 'pediu verificação (por exemplo, "não sou robô")')
                follow = ('A ' + ' e a '.join(account_label(item) for item in up) + ' segue lendo os Stories sozinha. '
                          if up else 'Nenhuma conta está lendo os Stories agora; confira-os à mão. ')
                # A lost login never comes back by itself: only a new import restores the session.
                action = ('Entre de novo no saquettoOS (Clube UOL → Contas do Instagram); se o botão ainda não '
                          'estiver no app, peça a um agente "login da ' + account_label(key) + ' do Instagram".'
                          if reason == 'invalid_session_file' else
                          'Resolva no app do Instagram com ela: no próximo aviso do atalho (no máximo a cada 30 min) '
                          'ela tenta de novo e volta ao revezamento.')
                add('instagram_auth:' + key, 'Instagram: a ' + account_label(key) + ' ' + fell + '. ' + follow
                    + action, True)
        if status.get('sourceStatus') == 'auth_required' and len(accounts) > 1:
            add('instagram_auth', 'Instagram: todas as contas que leem os Stories caíram. Nenhum Story é lido até uma '
                'voltar; confira os Stories à mão.', True)
        elif status.get('sourceStatus') == 'auth_required':
            if (status.get('lastResult') or {}).get('reason') == 'account_suspended':
                add('instagram_auth', 'Instagram: a conta que lê os Stories foi suspensa. Nenhum Story é lido até você '
                    'abrir a conta e resolver; confira os Stories à mão.', True)
            else:
                add('instagram_auth', 'Instagram: sessão exige autenticação. Backoff preservado.', True)
        last_success = instant(status.get('lastSuccessAt'))
        if (status.get('sourceStatus') not in ('found', 'empty', 'starting', 'budget_wait', 'auth_required')
                and status.get('failures', 0) >= 3
                and (last_success is None or now - last_success > 600)):
            add('instagram_collection', 'Instagram: três coletas falharam sem confirmação recente. Estado desconhecido; ausência de Stories não foi comprovada.')
        progress = status.get('outboxProgress') or {}
        items = story_items(progress)
        for item in items or []:
            refused = targets_in(item, 'refused')
            if refused:
                # A refusal is final for this Story: say once what failed and where, not "pending" for a day.
                add('delivery_refused:' + item['storyId'], refusal_message(item, refused), True)
        pending, waiting = self.waiting_stories(progress)
        if pending:
            self.state.setdefault('backlogObservedAt', iso(now))
            last_progress = instant(progress.get('lastProgressAt'))
            known = [item['firstSeenEpoch'] for item in waiting
                     if isinstance(item.get('firstSeenEpoch'), (int, float))]
            oldest = min(known) if known and len(waiting) == pending else progress.get('oldestPendingEpoch')
            if not isinstance(oldest, (int, float)) or oldest > now + 60:
                oldest = instant(progress.get('oldestPendingAt'))
            if oldest is None or oldest > now + 60:
                oldest = instant(self.state['backlogObservedAt']) or now
            if last_progress is not None and last_progress > now + 60:
                last_progress = None
            since = max(oldest, last_progress or 0)
            if now - since > 900:
                add('delivery_backlog', self.backlog_message(waiting), True)
        elif 'pending' in progress:
            self.state.pop('backlogObservedAt', None)
        usage = sources.get('usage', {})
        sample = usage.get('lastSample') or {}
        sample_at = instant(sample.get('observedAt'))
        if now - started >= 1800 and not metric_fresh(sample_at, sample.get('day'), now, allow_rollover=True):
            add('metrics_stale', 'Cloudflare: métricas essenciais ausentes ou antigas; proteção conservadora permanece ativa.', True)
        published_at = instant(usage.get('lastPublishedAt'))
        published_day = iso(published_at)[:10] if published_at is not None else None
        if now - started >= 1800 and not metric_fresh(published_at, published_day, now, allow_rollover=True):
            add('metrics_unpublished', 'Cloudflare: Worker sem ingestão de métricas confirmada há mais de 30 minutos; amostra local não comprova recebimento.', True)
        failed_now = (usage.get('lastOutcome') == 'failed' and usage.get('lastError') in
                      ('analytics_unavailable', 'ingestion_unavailable', 'configuration_unavailable'))
        if self.long_enough('metrics_failed', failed_now, now):
            add('metrics_failed', 'Cloudflare: observação ou publicação de métricas falhou; última amostra preservada.')
        budget = usage.get('budgetState') or {}
        if self.long_enough('quota_deferred', bool(budget.get('optionalWorkDeferred')), now):
            add('quota_deferred', 'Cloudflare: pesquisas extras e enriquecimentos adiados; descoberta principal e entregas preservadas.', True)
        for dimension in budget.get('warnings') or []:
            if isinstance(dimension, str) and dimension in ('rowsWritten', 'rowsRead', 'duration',
                    'workersRequests', 'doRequests', 'storedBytes', 'storageBytes'):
                add('quota:' + dimension, 'Cloudflare: consumo de ' + dimension + ' atingiu faixa de atenção.')
        limits = {'pendingCount': 5000, 'payloadBytes': 32 * 1024 * 1024, 'eventCount': 100000}
        for key, limit in limits.items():
            if isinstance(push.get(key), (int, float)) and push[key] >= 0.8 * limit:
                add('capacity:' + key, 'Instagram push: armazenamento atingiu 80% do limite de ' + key + '.', True)
        disk = sources.get('disk')
        if disk and disk.f_blocks and disk.f_bavail / disk.f_blocks < 0.2:
            add('oracle_disk', 'Oracle: menos de 20% do volume disponível.', True)
        drifted, unchecked = self.drift_findings(now)
        if drifted:
            names = [name.rsplit('/', 1)[-1] for name in drifted]
            add('code_drift', 'Oracle: ' + str(len(drifted)) + ' arquivo(s) instalado(s) diferente(s) do main há mais de '
                'um dia (' + ', '.join(names[:5]) + ('…' if len(names) > 5 else '') + '). Instalar a versão do main '
                'com backup e hash.')
        if unchecked:
            add('code_drift_unchecked', 'Oracle: há três dias sem conseguir comparar o código instalado com o main '
                '(GitHub inacessível). A comparação segue tentando a cada hora.')
        for entry in self.config.get('credentialExpiries', []):
            remaining = instant(entry['expiresAt']) - now
            level = 'expired' if remaining <= 0 else '48h' if remaining <= 48 * 3600 else '7d' if remaining <= 7 * 86400 else None
            if level:
                text = {'expired': 'Token Analytics vencido; renovar com escopo somente leitura.',
                        '48h': 'Token Analytics vence em até 48 horas; preparar renovação.',
                        '7d': 'Token Analytics vence em até sete dias; preparar renovação.'}[level]
                add('credential:' + entry['name'] + ':' + level, text, level != '7d')
        return issues

    @staticmethod
    def waiting_stories(progress):
        """(count, rows) of Stories still waiting for a retry; refused or finished ones do not count."""
        items = story_items(progress)
        pending = progress.get('pending', 0) + progress.get('inFlight', 0)
        if not isinstance(pending, int) or pending < 0:
            pending = 0
        if items is None:
            return pending, []
        waiting = [item for item in items if targets_in(item, 'waiting')
                   or not any(target_state(target) != 'waiting' for target in item['targets'].values())]
        # Rows beyond the exported bound are unknown and stay counted as waiting.
        return len(waiting) + max(0, pending - len(items)), waiting

    @staticmethod
    def backlog_message(waiting):
        if not waiting:
            return 'Stories: entrega parada há mais de 15 minutos; conferir o outbox do monitor na Oracle.'
        first = waiting[0]
        names = targets_in(first, 'waiting') or [name for name in STORY_TARGET_LABELS if name in first['targets']]
        where = ('no ' + labels(names)) if names else 'em todos os destinos'
        more = ' e mais ' + str(len(waiting) - 1) + ' Story(s)' if len(waiting) > 1 else ''
        return ('Stories: o Story ' + story_label(first) + more + ' está parado há mais de 15 minutos ' + where
                + '. O Worker ainda vai tentar de novo; se não andar, conferir esse destino.')

    def update_drift(self, now, fetch=None, sources=DRIFT_SOURCES):
        """Once a day, record installed files that differ from main; failures retry hourly, forever."""
        drift = self.state.setdefault('codeDrift', {'files': {}})
        attempted = instant(drift.get('attemptedAt'))
        checked = instant(drift.get('checkedAt'))
        if checked is not None and 0 <= now - checked < DRIFT_CHECK_SECONDS:
            return
        if attempted is not None and 0 <= now - attempted < DRIFT_RETRY_SECONDS:
            return
        drift['attemptedAt'] = iso(now)
        fetch = fetch or fetch_tree
        different = {}
        try:
            for installed_dir, repo_dir in sources:
                for name, sha in fetch(repo_dir).items():
                    path = Path(installed_dir) / name
                    if path.is_file() and not path.is_symlink() and path.stat().st_size <= 5 * 1024 * 1024:
                        if git_blob_sha(path) != sha:
                            different[repo_dir + '/' + name] = True
        except Exception:
            drift['lastError'] = 'fetch_failed'
            drift.setdefault('failingSince', iso(now))
            return
        previous = drift.get('files') or {}
        drift['files'] = {name: previous.get(name) or iso(now) for name in sorted(different)}
        drift['checkedAt'] = iso(now)
        drift.pop('lastError', None)
        drift.pop('failingSince', None)

    def drift_findings(self, now):
        drift = self.state.get('codeDrift') or {}
        old = sorted(name for name, since in (drift.get('files') or {}).items()
                     if instant(since) is not None and now - instant(since) >= DRIFT_GRACE_SECONDS)
        failing = instant(drift.get('failingSince'))
        return old, failing is not None and now - failing >= DRIFT_UNCHECKED_SECONDS

    def can_recover(self, key, sources, now):
        """Missing/unreadable state is never affirmative evidence of recovery."""
        status, usage, push = (sources.get(name, {}) for name in ('status', 'usage', 'push'))
        if key.startswith('service:'):
            return sources.get('units', {}).get(key.split(':', 1)[1]) == 'active'
        if key == 'monitor_loop':
            alive = instant(sources.get('loop', {}).get('loopAliveAt') or status.get('loopAliveAt'))
            return alive is not None and -60 <= now - alive <= 300
        if key in ('push_connection', 'push_blocked'):
            seen = push.get('observedEpoch')
            return push.get('status') == 'connected' and seen is not None and -60 <= now - seen <= 600
        if key == 'phone_silent':
            phone = (push.get('signals') or {}).get('lastPhoneEpoch')
            return isinstance(phone, (int, float)) and -60 <= now - phone <= PHONE_SILENCE_SECONDS
        if key == 'push_rejections':
            if self.rejections_quiet(push, now):
                return True
            diagnostics = push.get('diagnostics') or {}
            rejected = [item.get('lastEpoch') for name, item in diagnostics.items()
                        if name in PUSH_REJECTION_KEYS and isinstance(item, dict)
                        and type(item.get('count')) is int and item['count'] > 0
                        and isinstance(item.get('lastEpoch'), (int, float))]
            observed = push.get('observedEpoch')
            # Durable success counters do not expire between supervisor runs.
            # Require a later persisted notification, local ACK send and signal;
            # processing an old pending packet alone cannot recover an ACK failure.
            threshold = max(rejected) if rejected else None
            successful = all(
                isinstance(diagnostics.get(name), dict)
                and type(diagnostics[name].get('count')) is int and diagnostics[name]['count'] > 0
                and isinstance(diagnostics[name].get('lastEpoch'), (int, float))
                and threshold is not None and threshold < diagnostics[name]['lastEpoch'] <= now + 60
                for name in ('notifications_persisted', 'ack_sent', 'notifications_signalled'))
            return (push.get('diagnosticsStatus') == 'available'
                    and push.get('status') == 'connected'
                    and isinstance(observed, (int, float)) and -60 <= now - observed <= 600
                    and successful)
        if key == 'push_settlement':
            settlement = status.get('pushSettlement') or {}
            count = settlement.get('exhaustedBatches')
            # A later batch that finished well proves the pipeline works again, exact match or phone hint.
            return (settlement.get('status') in ('matched_exact', 'external_hint_processed') and type(count) is int
                    and count >= self.state.get('pushSettlementExhaustedSeen', 0))
        if key in ('instagram_auth', 'instagram_collection'):
            return status.get('sourceStatus') in ('found', 'empty')
        if key.startswith('instagram_auth:'):
            return (instagram_accounts(status).get(key.split(':', 1)[1]) or {}).get('status') == 'active'
        if key == 'delivery_backlog':
            progress = status.get('outboxProgress') or {}
            if 'pending' not in progress:
                return False
            last = instant(progress.get('lastProgressAt'))
            return self.waiting_stories(progress)[0] == 0 or (last is not None and -60 <= now - last <= 900)
        if key.startswith('delivery_refused:'):
            items = story_items(status.get('outboxProgress') or {})
            story = key.split(':', 1)[1]
            # Delivered or expired Stories leave the export; a missing export proves nothing.
            return items is not None and not any(item['storyId'] == story and targets_in(item, 'refused')
                                                 for item in items)
        if key == 'code_drift':
            return not self.drift_findings(now)[0]
        if key == 'code_drift_unchecked':
            return not self.drift_findings(now)[1]
        sample = usage.get('lastSample') or {}
        seen = instant(sample.get('observedAt'))
        metrics_fresh = metric_fresh(seen, sample.get('day'), now, allow_rollover=False)
        if key == 'metrics_stale':
            return metrics_fresh
        if key == 'metrics_unpublished':
            published = instant(usage.get('lastPublishedAt'))
            published_day = iso(published)[:10] if published is not None else None
            return metrics_fresh and metric_fresh(published, published_day, now, allow_rollover=False)
        if key == 'metrics_failed':
            return usage.get('lastOutcome') == 'published' and metrics_fresh
        if key == 'quota_deferred':
            return metrics_fresh and (usage.get('budgetState') or {}).get('optionalWorkDeferred') is False
        if key.startswith('quota:'):
            item = ((usage.get('budgetState') or {}).get('metrics') or {}).get(key.split(':', 1)[1], {})
            at = instant(item.get('observedAt'))
            return (item.get('status') == 'known' and at is not None and -60 <= now - at <= 1800
                    and item.get('value') is not None and item.get('limit', 0) > 0
                    and item['value'] < item['limit'] * .7)
        if key.startswith('capacity:'):
            name = key.split(':', 1)[1]
            limit = {'pendingCount': 5000, 'payloadBytes': 32 * 1024 * 1024, 'eventCount': 100000}.get(name)
            return limit is not None and isinstance(push.get(name), (int, float)) and push[name] < .8 * limit
        if key == 'oracle_disk':
            disk = sources.get('disk')
            return bool(disk and disk.f_blocks and disk.f_bavail / disk.f_blocks >= .2)
        if key.startswith('credential:'):
            return metrics_fresh and any(instant(entry['expiresAt']) - now > 7 * 86400
                                        for entry in self.config.get('credentialExpiries', []))
        return False

    def collect_digest(self, lines, now):
        """Accumulate non-urgent lines; once a day after DIGEST_HOUR_UTC queue one summary, if there is anything."""
        pending = self.state.setdefault('digest', [])
        pending.extend(lines)
        del pending[:-DIGEST_MAX_LINES]
        moment = dt.datetime.fromtimestamp(now, dt.timezone.utc)
        day = moment.strftime('%Y-%m-%d')
        if moment.hour < DIGEST_HOUR_UTC or self.state.get('digestDay') == day:
            return
        self.state['digestDay'] = day
        still = [str(item.get('message', key))[:160] for key, item in self.state['incidents'].items()
                 if item.get('active') and not (item.get('criticalQueued') and key.startswith(IMMEDIATE_PREFIXES))]
        if not pending and not still:
            return
        summary = []
        if pending:
            summary.append('Nas últimas 24 h:')
            summary.extend('• ' + line for line in dict.fromkeys(pending))
        if still:
            summary.append('Ainda aberto (nada a fazer agora):')
            summary.extend('• ' + line for line in still[:10])
        self.queue([(line, False) for line in summary], now, title='UOL: resumo do dia (Oracle)')
        self.state['digest'] = []

    def queue(self, changes, now, title='UOL - supervisao'):
        self.recover_reservations()
        if not changes:
            return
        # One bounded message per run; each line is generated from fixed labels.
        lines = [line for line, _ in changes]
        message = '\n'.join(lines)[:1800]
        while len(message.encode('utf-8')) > 3500:
            message = message[:-1]
        self.state['outbox'].append({'id': uuid.uuid4().hex, 'message': message, 'title': title,
            'critical': any(priority for _, priority in changes), 'createdAt': iso(now),
            'due': now, 'attempts': 0, 'outcome': 'pending'})
        if len(self.state['outbox']) > MAX_OUTBOX:
            # MAX_OUTBOX is a soft bound: receipts and reservations are evidence,
            # not expendable backlog. Only notices never attempted can coalesce.
            pending = [x for x in self.state['outbox']
                       if x['outcome'] == 'pending' and x.get('attempts', 0) == 0]
            protected = [x for x in self.state['outbox']
                         if x['outcome'] != 'pending' or x.get('attempts', 0) != 0]
            slots = max(1, MAX_OUTBOX - len(protected))
            if len(pending) > slots:
                kept, overflow = pending[:slots-1], pending[slots-1:]
                last = overflow[-1]
                last['message'] = 'UOL — supervisão\nDiversos incidentes ocorreram; revisar estado operacional no Oracle.'
                last['critical'] = any(x['critical'] for x in overflow)
                pending = kept + [last]
            self.state['outbox'] = protected + pending

    @staticmethod
    def phone_batch(sources):
        return ((sources.get('status') or {}).get('pushSettlement') or {}).get('status') == 'external_hint_processed'

    def rejections_quiet(self, push, now):
        diagnostics = push.get('diagnostics') or {}
        rejected = [item.get('lastEpoch') for name, item in diagnostics.items()
                    if name in PUSH_REJECTION_KEYS and isinstance(item, dict)
                    and isinstance(item.get('lastEpoch'), (int, float))]
        observed = push.get('observedEpoch')
        return (bool(rejected) and now - max(rejected) >= REJECTION_QUIET_SECONDS and push.get('status') == 'connected'
                and isinstance(observed, (int, float)) and -60 <= now - observed <= 600)

    def recovery_evidence(self, key, sources, now):
        """Timestamp of an affirmative observation, never the timer invocation alone."""
        if not self.can_recover(key, sources, now):
            return None
        status, usage, push = (sources.get(name, {}) for name in ('status', 'usage', 'push'))
        if key.startswith('service:') or key == 'oracle_disk':
            return now  # These are synchronous systemctl/statvfs observations.
        if key == 'monitor_loop':
            return instant(sources.get('loop', {}).get('loopAliveAt') or status.get('loopAliveAt'))
        if key == 'phone_silent':
            return (push.get('signals') or {}).get('lastPhoneEpoch')
        if key == 'push_settlement' and self.phone_batch(sources):
            return instant((status.get('pushSettlement') or {}).get('finishedAt'))
        if key.startswith('push_') or key.startswith('capacity:'):
            seen = push.get('observedEpoch')
            return seen if isinstance(seen, (int, float)) and -60 <= now - seen <= 600 else None
        if key == 'instagram_auth' and status.get('sourceStatus') in ('found', 'empty'):
            # Push-only reads come hours apart: the last good read stays valid evidence
            # while nothing failed after it (10/12/2026: the alert never closed).
            seen = instant(status.get('lastSuccessAt'))
            return seen if seen is not None and seen <= now + 60 else None
        if key in ('instagram_auth', 'instagram_collection'):
            seen = instant(status.get('lastSuccessAt'))
            return seen if seen is not None and -60 <= now - seen <= 1800 else None
        if key.startswith('instagram_auth:'):
            account = instagram_accounts(status).get(key.split(':', 1)[1]) or {}
            seen = instant(account.get('lastSuccessAt')) if account.get('status') == 'active' else None
            return seen if seen is not None and -60 <= now - seen <= 1800 else None
        if key in ('code_drift', 'code_drift_unchecked'):
            return instant((self.state.get('codeDrift') or {}).get('checkedAt'))
        if key in ('delivery_backlog', 'push_settlement') or key.startswith('delivery_refused:'):
            seen = instant(sources.get('loop', {}).get('loopAliveAt') or status.get('loopAliveAt'))
            return seen if seen is not None and -60 <= now - seen <= 300 else None
        if key == 'metrics_unpublished':
            return instant(usage.get('lastPublishedAt'))
        if key.startswith('quota:'):
            item = ((usage.get('budgetState') or {}).get('metrics') or {}).get(key.split(':', 1)[1], {})
            return instant(item.get('observedAt'))
        return instant((usage.get('lastSample') or {}).get('observedAt'))

    def stable_recovery(self, old, key, sources, now):
        evidence = self.recovery_evidence(key, sources, now)
        failed = instant(old.get('lastFailureAt') or old.get('openedAt'))
        if (not isinstance(evidence, (int, float)) or evidence > now + 60
                or failed is None or evidence <= failed):
            old.pop('recovery', None)
            return False
        # One successful read by that very account proves it is back.
        if (key in SINGLE_EVIDENCE or key.startswith('instagram_auth:')
                or key == 'push_settlement' and self.phone_batch(sources)):
            return True
        recovery = old.get('recovery') or {}
        checked = instant(recovery.get('lastCheckedAt'))
        since = instant(recovery.get('since'))
        if checked is None or since is None or not 0 <= now - checked <= RECOVERY_MAX_GAP:
            recovery = {'since': iso(now), 'lastEvidenceAt': iso(evidence), 'observations': 1}
            since = now
        elif evidence > (instant(recovery.get('lastEvidenceAt')) or 0) or key == 'instagram_auth':
            # For authentication each clean check counts: a new read is not due without a signal.
            recovery['lastEvidenceAt'] = iso(evidence)
            recovery['observations'] = recovery.get('observations', 0) + 1
        recovery['lastCheckedAt'] = iso(now)
        old['recovery'] = recovery
        return now - since >= RECOVERY_SECONDS and recovery['observations'] >= 2

    def run_once(self, sources=None, deliver=True):
        now = self.clock()
        sources = sources if sources is not None else self.collect()
        issues = self.evaluate(sources, now)
        changes, digest = [], []
        previous_run = instant(self.state.get('lastRunAt'))
        if previous_run is not None and now - previous_run > 600:
            digest.append('A supervisão ficou parada por um tempo e voltou.')
        previous = self.state['incidents']
        for key, issue in issues.items():
            old = previous.get(key, {})
            if not old.get('active') and key.startswith('credential:'):
                # A deadline escalation belongs to the same incident episode.
                prefix = ':'.join(key.split(':')[:2]) + ':'
                sibling = next((item for name, item in previous.items()
                                if name.startswith(prefix) and item.get('active')), None)
                if sibling is not None:
                    old = dict(sibling)
                    sibling.update(active=False, recoveredAt=iso(now), supersededBy=key)
                    previous[key] = old
            immediate = issue['critical'] and key.startswith(IMMEDIATE_PREFIXES)
            if not old.get('active'):
                if immediate:
                    changes.append((issue['message'], True))
                else:
                    digest.append('Abriu: ' + issue['message'])
                old = previous[key] = {**issue, 'active': True, 'openedAt': iso(now),
                                       'lastNoticeAt': iso(now), 'criticalQueued': bool(issue['critical'])}
            else:
                # Legacy active incidents already produced their initial alert.
                old.setdefault('criticalQueued', bool(old.get('critical')))
                noticed = instant(old.get('lastNoticeAt') or old.get('openedAt'))
                if immediate and not old['criticalQueued']:
                    changes.append((issue['message'], True))
                    old.update(criticalQueued=True, lastNoticeAt=iso(now))
                elif immediate and noticed is not None and now - noticed >= REMINDER_SECONDS:
                    changes.append(('Continua desde ' + str(old.get('openedAt', ''))[:10] + ': ' + issue['message'], True))
                    old['lastNoticeAt'] = iso(now)
                old.update(issue)
            old['lastFailureAt'] = iso(now)
            old.pop('recovery', None)
        for key, old in previous.items():
            if old.get('active') and key not in issues:
                if not self.stable_recovery(old, key, sources, now):
                    # The condition stopped showing but nothing proved it recovered: it is still open.
                    noticed = instant(old.get('lastNoticeAt') or old.get('openedAt'))
                    if (old.get('criticalQueued') and key.startswith(IMMEDIATE_PREFIXES) and not old.get('recovery')
                            and noticed is not None and now - noticed >= REMINDER_SECONDS):
                        changes.append(('Sem confirmação de que resolveu, desde ' + str(old.get('openedAt', ''))[:10] + ': '
                                        + str(old.get('message', key))[:200], True))
                        old['lastNoticeAt'] = iso(now)
                    continue
                if key.startswith('delivery_refused:'):
                    digest.append('Fechou: o Story recusado saiu da fila do monitor (entregue ou expirado).')
                elif key == 'code_drift':
                    digest.append('Fechou: o código instalado na Oracle voltou a ser igual ao main.')
                elif key == 'push_rejections' and self.rejections_quiet(sources.get('push', {}), now):
                    digest.append('Fechou: o receptor do servidor está há 7 dias sem novos descartes.')
                elif old.get('criticalQueued') and key.startswith(IMMEDIATE_PREFIXES):
                    changes.append(('Resolvido: ' + str(old.get('message', key))[:200], True))
                else:
                    digest.append('Fechou: ' + str(old.get('message', key))[:200])
                old.update(active=False, recoveredAt=iso(now))
        # First proof that the server receiver delivers a Story on its own.
        served = (sources.get('push', {}).get('signals') or {}).get('serverStories')
        if type(served) is int and served > self.state.get('nativeStoriesSeen', 0):
            digest.append('O receptor do servidor recebeu um aviso de Story do Clube UOL sem depender do iPhone.')
            self.state['nativeStoriesSeen'] = served
        self.state.pop('serverStoriesSeen', None)  # counted phone hints by mistake on 30/11
        # Retain only current incidents and recent recoveries; the notification
        # outbox keeps its independent bounded delivery evidence.
        self.state['incidents'] = {key: value for key, value in previous.items()
            if value.get('active') or now - (instant(value.get('recoveredAt')) or now) < 30 * 86400}
        self.queue(changes, now)
        self.collect_digest(digest, now)
        self.state['lastRunAt'] = iso(now)
        self.state['publicationAttempts'] = [x for x in self.state['publicationAttempts'] if x > now - 86400]
        self.save()
        if deliver:
            self.flush()
        return {'activeIncidents': sum(bool(x.get('active')) for x in previous.values()),
                'pendingNotices': sum(x['outcome'] == 'pending' for x in self.state['outbox']),
                'attempts24h': len(self.state['publicationAttempts']),
                'instagramAccounts': account_summary(sources.get('status') or {})}

    def flush(self):
        self.recover_reservations()
        now = self.clock()
        if now < self.state.get('publicationNotBefore', 0):
            return
        for entry in sorted(self.state['outbox'], key=lambda x: (not x['critical'], x['due'])):
            if entry['outcome'] != 'pending' or entry['due'] > now:
                continue
            count = len(self.state['publicationAttempts'])
            ceiling = MAX_ATTEMPTS if entry['critical'] else MAX_ATTEMPTS - RESERVED_ATTEMPTS
            if count >= ceiling:
                continue
            entry.update(outcome='in_flight', attempts=entry['attempts'] + 1)
            self.state['publicationAttempts'].append(now)
            self.save()  # Reserve attempt before HTTP, including uncertain outcomes.
            try:
                result = self.sender(entry)
            except Exception:
                result = {'outcome': 'uncertain'}
            outcome = result.get('outcome', 'uncertain')
            retry_after = result.get('retryAfter', 0)
            if isinstance(retry_after, (int, float)) and retry_after > 0:
                self.state['publicationNotBefore'] = now + retry_after
            if outcome == 'retry' and entry['attempts'] < 3:
                delay = 60 if entry['attempts'] == 1 else 300
                entry.update(outcome='pending', due=now + max(delay, retry_after))
            else:
                entry['outcome'] = outcome if outcome in ('accepted', 'rejected', 'uncertain') else 'failed'
            entry['lastAttemptAt'] = iso(now)
            self.save()
            break  # Grouped notifications, bounded network work per timer execution.


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--data-dir', required=True)
    parser.add_argument('--config-file', required=True)
    parser.add_argument('--observe-only', action='store_true')
    args = parser.parse_args()
    directory = Path(args.data_dir)
    info = directory.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_mode & 0o077 or info.st_uid != os.getuid()):
        raise ValueError('private_directory_required')
    config = private_json(args.config_file, 16384)
    config['ntfy'] = private_json(config.get('ntfyConfigFile') or directory / 'ntfy.json', 4096)
    with open(directory / 'supervisor.lock', 'a') as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = Supervisor(directory, config).run_once(deliver=not args.observe_only)
    print(json.dumps(result))


if __name__ == '__main__':
    try:
        main()
    except Exception:
        print(json.dumps({'ok': False, 'error': 'supervisor_failed'}))
        raise SystemExit(1)
