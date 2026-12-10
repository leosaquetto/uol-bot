#!/usr/bin/env python3
"""UOL readiness monitor on the GCP Always Free box (replaces the 5-minute Actions schedule on the Simular runners).

Runs the repository's monitor-ready.mjs without a GitHub token (no issue updates) and sends at most one notice per
real episode through the ntfy -> saquettoOS bridge (NotificationEnvelope JSON), plus one "normalizado" when it ends.
Light by design: one node process every 5 minutes.
"""
import datetime, hashlib, json, os, subprocess, sys, time, urllib.error, urllib.request

APP = os.environ.get('APP_DIR', '/opt/uol-ready-monitor')
NTFY_CONFIG = os.environ.get('NTFY_CONFIG', '/etc/uol-ready-monitor/ntfy.json')
STATE_FILE = os.environ.get('STATE_FILE', '/var/lib/uol-ready-monitor/state.json')
READY_URL = os.environ.get('READY_URL', 'https://uol-telegram-shadow-pilot.leosaquetto.workers.dev/readyz')
HISTORY_FILE = os.environ.get('HISTORY_FILE', os.path.join(os.path.dirname(STATE_FILE), 'history.jsonl'))
HISTORY_MAX_BYTES = 1_000_000
HISTORY_KEEP_LINES = 1500
# Policy (owner, 10/12/2026: "acho eles chatíssimos"): one notice per real episode, never on a blip.
# - "degraded" alone never notifies: readyz still serves and the Worker sends its own alert for anything that needs
#   the owner (ticket delivery stuck, credentials). It only goes to the history file.
# - The Clube not answering notifies after CLUBE_GRACE_SECONDS of the same episode (nothing to do but wait).
# - Any other outage (Worker, gateway, a release that never took over) notifies after OUTAGE_GRACE_SECONDS.
# - Flapping between reasons or states keeps the same episode; one notice, then one "normalizado" after the bot has
#   been healthy for RECOVERY_SETTLE_SECONDS. An episode still open reminds once a day.
OUTAGE_GRACE_SECONDS = int(os.environ.get('OUTAGE_GRACE_SECONDS', str(15 * 60)))
CLUBE_GRACE_SECONDS = int(os.environ.get('CLUBE_GRACE_SECONDS', str(30 * 60)))
RECOVERY_SETTLE_SECONDS = int(os.environ.get('RECOVERY_SETTLE_SECONDS', str(10 * 60)))
REMINDER_SECONDS = 86400
# While a release propagates, readyz still answers from the previous version: these travel with version_mismatch.
OLD_VERSION_REASONS = {'critical_incidents', 'dead_letters', 'unknown_deliveries', 'blocked_configuration',
                       'maintenance_dead_letters', 'maintenance_deferred', 'version_mismatch'}
# Reasons that mean "the Clube does not answer" when the public readyz confirms the sources fail.
CLUBE_REASONS = {'scan_stale', 'critical_incidents', 'maintenance_deferred', 'maintenance_stale'}


def notify(identifier, title, body):
    with open(NTFY_CONFIG) as handle:
        config = json.load(handle)
    envelope = {'id': identifier, 'source': 'saquettoos', 'title': title, 'body': body[:3800], 'route': 'saquettoOS://home'}
    payload = {'topic': config['topic'], 'title': title, 'priority': 4,
               'message': json.dumps(envelope, ensure_ascii=False, separators=(',', ':'))}
    headers = {'Content-Type': 'application/json', 'Accept': 'application/json'}
    if config.get('token'):
        headers['Authorization'] = 'Bearer ' + config['token']
    request = urllib.request.Request(config['server'].rstrip('/') + '/', method='POST', headers=headers,
                                     data=json.dumps(payload, ensure_ascii=False).encode())
    with urllib.request.urlopen(request, timeout=20) as response:
        receipt = json.loads(response.read(65536))
    if receipt.get('event') != 'message' or receipt.get('topic') != config['topic']:
        raise RuntimeError('ntfy did not confirm the message')


def fetch_sources():
    """Why each Clube source failed, from the public /readyz (short codes only, no credential). Best effort."""
    try:
        request = urllib.request.Request(READY_URL, headers={'Accept': 'application/json', 'Cache-Control': 'no-cache',
                                                             'User-Agent': 'uol-ready-monitor/1.0'})
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                body = response.read(262144)
        except urllib.error.HTTPError as error:  # readyz answers 503 while degraded; the body is what we want
            body = error.read(262144)
        sources = json.loads(body).get('sources')
    except Exception:
        return None
    if not isinstance(sources, dict):
        return None
    clean = {}
    for name in ('api', 'ticketListing'):
        item = sources.get(name)
        if isinstance(item, dict):
            clean[name] = {key: item[key] for key in ('lastError', 'lastSuccessAt', 'lastElapsedMs', 'failureStreak')
                           if key in item and isinstance(item[key], (str, int, float)) and len(str(item[key])) <= 64}
    return clean or None


def describe_sources(sources):
    if not sources:
        return ''
    def one(label, item):
        if not item:
            return ''
        error = item.get('lastError') or 'sem erro'
        extra = f", {item['failureStreak']} falhas seguidas" if item.get('failureStreak') else ''
        return f"{label}: {error} ({item.get('lastElapsedMs', 0)} ms{extra})"
    parts = [part for part in (one('API', sources.get('api')), one('página de ingressos', sources.get('ticketListing'))) if part]
    return ('\nFontes: ' + '; '.join(parts)) if parts else ''


def sources_failing(sources):
    """True/False when the public readyz says the Clube sources fail; None when unknown (older Worker)."""
    if not sources:
        return None
    items = [item for item in (sources.get('api'), sources.get('ticketListing')) if item]
    if not items:
        return None
    return any(item.get('lastError') or item.get('failureStreak') for item in items)


def clube_summary(sources):
    parts = []
    for label, key in (('API', 'api'), ('página de ingressos', 'ticketListing')):
        item = (sources or {}).get(key)
        if item:
            parts.append(f"{label}: {item.get('lastError') or 'ok'}")
    return '; '.join(parts)


def record_history(entry):
    """One JSON line per unhealthy run, so the cause of an episode survives it. Bounded; never raises."""
    try:
        os.makedirs(os.path.dirname(HISTORY_FILE), exist_ok=True)
        with open(HISTORY_FILE, 'a') as handle:
            handle.write(json.dumps(entry, ensure_ascii=False, separators=(',', ':')) + '\n')
        if os.path.getsize(HISTORY_FILE) > HISTORY_MAX_BYTES:
            with open(HISTORY_FILE) as handle:
                lines = handle.readlines()[-HISTORY_KEEP_LINES:]
            with open(HISTORY_FILE + '.tmp', 'w') as handle:
                handle.writelines(lines)
            os.replace(HISTORY_FILE + '.tmp', HISTORY_FILE)
    except Exception as error:
        print(f'uol-ready-monitor history failed: {type(error).__name__}', file=sys.stderr)


def main():
    env = {k: v for k, v in os.environ.items() if not k.startswith('GITHUB_')}
    run = subprocess.run(['node', 'scripts/monitor-ready.mjs'], cwd=APP, env=env, capture_output=True, text=True, timeout=120)
    lines = [line for line in run.stdout.splitlines() if line.startswith('{')]
    if run.returncode != 0 or not lines:
        raise RuntimeError(f'monitor exit {run.returncode}: {run.stderr[-300:]}')
    result = json.loads(lines[-1])
    state, reasons = result.get('state', 'unknown'), sorted(set(result.get('reasons') or []))
    signature = hashlib.sha256(json.dumps({'state': state, 'reasons': reasons}).encode()).hexdigest()[:16]
    print(json.dumps({'state': state, 'reasons': reasons, 'signature': signature}))
    previous_state = None
    try:
        with open(STATE_FILE) as handle:
            previous_state = json.load(handle).get('state')
    except (OSError, ValueError, AttributeError):
        pass
    sources = fetch_sources() if state != 'healthy' else None
    if state != 'healthy' or previous_state not in (None, 'healthy'):
        record_history({'at': datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
                        'state': state, 'reasons': reasons, 'sources': sources,
                        'readinessStatus': (result.get('snapshot') or {}).get('readinessStatus')})
    try:
        with open(STATE_FILE) as handle:
            previous = json.load(handle)
    except (FileNotFoundError, ValueError):
        previous = {}
    if not isinstance(previous, dict):
        previous = {}
    now = time.time()
    episode = previous.get('episode') if isinstance(previous.get('episode'), dict) else None
    if state == 'healthy':
        if episode and episode.get('alertedAt'):
            settled = episode.get('healthySince') or now
            if now - settled >= RECOVERY_SETTLE_SECONDS:
                minutes = int((settled - episode['since']) // 60)
                notify(f'uol-ready-ok-{os.urandom(4).hex()}', 'UOL normalizado',
                       f'O bot voltou ao normal (o problema durou cerca de {minutes} min).')
                episode = None
            else:
                episode['healthySince'] = settled
        else:
            episode = None
        save({'state': state, 'signature': signature, 'episode': episode})
        return
    failing = sources_failing(sources)
    clube = failing is True and set(reasons) <= CLUBE_REASONS
    releasing = 'version_mismatch' in reasons and set(reasons) <= OLD_VERSION_REASONS
    serious = state != 'degraded' or clube
    if not episode:
        episode = {'since': now}
    episode.pop('healthySince', None)
    if serious:
        episode.setdefault('seriousSince', now)
    else:
        episode.pop('seriousSince', None)
    grace = CLUBE_GRACE_SECONDS if clube else OUTAGE_GRACE_SECONDS
    serious_for = now - episode['seriousSince'] if serious else 0
    due = serious and serious_for >= grace and not episode.get('alertedAt')
    remind = bool(episode.get('alertedAt')) and serious and now - episode.get('noticedAt', now) >= REMINDER_SECONDS
    if due or remind:
        snap = result.get('snapshot') or {}
        minutes = int(serious_for // 60)
        technical = (f"Estado: {state}\nMotivos: {', '.join(reasons) or '-'}\n"
                     f"Worker readyz HTTP {snap.get('readinessStatus')}, livez HTTP {snap.get('livenessStatus')}."
                     + describe_sources(sources))
        again = 'Continua: ' if remind else ''
        if clube:
            title = 'UOL: Clube fora do ar'
            body = (f"{again}há {minutes} min o bot não consegue ler o Clube UOL ({clube_summary(sources)}). "
                    'Ofertas novas podem atrasar até ele voltar; aviso de novo quando normalizar.')
        elif releasing:
            title = 'UOL: versão nova não assumiu'
            body = f'{again}há {minutes} min a versão nova do bot não passou a responder sozinha.'
        elif 'beeper_gateway_unavailable' in reasons or 'delivery_unconfigured' in reasons:
            title = 'UOL: WhatsApp sem resposta'
            body = f'{again}há {minutes} min o gateway do WhatsApp não responde. Telegram e Discord seguem.'
        else:
            title = 'UOL: bot com problema'
            body = f'{again}há {minutes} min o bot do UOL não está funcionando direito.'
        notify(f'uol-ready-{signature}-{os.urandom(4).hex()}', title, body + '\n\n' + technical)
        episode.setdefault('alertedAt', now)
        episode['noticedAt'] = now
    save({'state': state, 'signature': signature, 'episode': episode})


# The monitor itself can break. After three failed runs in a row it says so, and again once a day while broken.
FAILURES_BEFORE_NOTICE = 3


def report_failure(error):
    path = STATE_FILE + '.failures'
    try:
        with open(path) as handle:
            record = json.load(handle)
    except (OSError, ValueError):
        record = {}
    record['count'] = record.get('count', 0) + 1
    if record['count'] >= FAILURES_BEFORE_NOTICE and time.time() - record.get('noticedAt', 0) >= 86400:
        notify(f'uol-monitor-failed-{os.urandom(4).hex()}', 'UOL: monitor com falha',
               f"O monitor do UOL falhou {record['count']} vezes seguidas ({type(error).__name__}). "
               'Enquanto isso, problemas do Worker podem não ser avisados.')
        record['noticedAt'] = time.time()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w') as handle:
        json.dump(record, handle)


def clear_failures():
    try:
        os.remove(STATE_FILE + '.failures')
    except FileNotFoundError:
        pass


def run():
    try:
        main()
        clear_failures()
    except Exception as error:  # visible in the journal; the next run retries
        print(f'uol-ready-monitor failed: {type(error).__name__}: {str(error)[:300]}', file=sys.stderr)
        try:
            report_failure(error)
        except Exception as notice_error:
            print(f'uol-ready-monitor notice failed: {type(notice_error).__name__}', file=sys.stderr)
        return 1
    return 0


def save(data):
    os.makedirs(os.path.dirname(STATE_FILE), exist_ok=True)
    with open(STATE_FILE + '.tmp', 'w') as handle:
        json.dump(data, handle)
    os.replace(STATE_FILE + '.tmp', STATE_FILE)


if __name__ == '__main__':
    sys.exit(run())
