#!/usr/bin/env python3
"""UOL readiness monitor on the GCP Always Free box (replaces the 5-minute Actions schedule on the Simular runners).

Runs the repository's monitor-ready.mjs without a GitHub token (no issue updates) and, when the state or its reasons
change, sends one notice through the ntfy -> saquettoOS bridge (NotificationEnvelope JSON). A healthy first run is
silent; a later return to healthy sends a recovery notice. Light by design: one node process every 5 minutes.
"""
import datetime, hashlib, json, os, subprocess, sys, time, urllib.error, urllib.request

APP = os.environ.get('APP_DIR', '/opt/uol-ready-monitor')
NTFY_CONFIG = os.environ.get('NTFY_CONFIG', '/etc/uol-ready-monitor/ntfy.json')
STATE_FILE = os.environ.get('STATE_FILE', '/var/lib/uol-ready-monitor/state.json')
READY_URL = os.environ.get('READY_URL', 'https://uol-telegram-shadow-pilot.leosaquetto.workers.dev/readyz')
HISTORY_FILE = os.environ.get('HISTORY_FILE', os.path.join(os.path.dirname(STATE_FILE), 'history.jsonl'))
HISTORY_MAX_BYTES = 1_000_000
HISTORY_KEEP_LINES = 1500
# Reasons that are the Worker protecting the free tier on purpose, with readyz still 200: the
# Oracle quota observer defers optional maintenance when the day's forecast passes 85%
# (17/11 09:30-10:50 BRT). Alone they only alert if they last longer than SOFT_GRACE_SECONDS.
# version_mismatch: right after a deploy /livez (stateless) already answers with the new version
# while /readyz (through the Durable Object) keeps the previous one until it restarts. It sent a
# false "UOL: outage" during the 18/11 release; it only alerts if it lasts past its grace.
SOFT_GRACE = {
    'maintenance_deferred': int(os.environ.get('SOFT_GRACE_SECONDS', str(2 * 3600))),
    # 30/11 21:25 UTC: one gateway probe took 6.5 s, the Worker's 5 s timeout marked it down, and
    # delivery_unconfigured alerted "outage" at once. The next probe answered in 2 ms. A real
    # gateway outage outlasts this grace (the monitor runs every 5 min, so it alerts after ~15 min).
    'delivery_unconfigured': int(os.environ.get('DELIVERY_GRACE_SECONDS', str(15 * 60))),
    'version_mismatch': int(os.environ.get('VERSION_GRACE_SECONDS', str(15 * 60))),
    # 10/12 01:55 and 02:05 UTC: two isolated probes from here to the WhatsApp gateway took 23 s and 11 s and
    # alerted "outage" at once; the gateway never restarted and the probes around them answered in ~0.1 s.
    'beeper_gateway_unavailable': int(os.environ.get('GATEWAY_GRACE_SECONDS', str(15 * 60))),
}
SOFT_REASONS = set(SOFT_GRACE)
# The Worker closes a source incident only after >= 5 min stable and two checks (5 min apart, on purpose: it stops
# flapping), so after the Clube answers again readyz keeps 'critical_incidents' for ~10-16 min (09/12: 14:58-15:29 UTC).
# When both sources already read fine, that tail is not news: it only alerts if it outlasts this grace.
RECOVERY_GRACE_SECONDS = int(os.environ.get('RECOVERY_GRACE_SECONDS', str(20 * 60)))
# While a release propagates, readyz still answers from the previous version, so its pending items travel with
# version_mismatch (30/11 01:35 BRT: a false "UOL: outage"). Anything about the Worker itself still alerts at once.
OLD_VERSION_REASONS = {'critical_incidents', 'dead_letters', 'unknown_deliveries', 'blocked_configuration',
                       'maintenance_dead_letters', 'maintenance_deferred', 'version_mismatch'}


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
        previous = None
    releasing = 'version_mismatch' in reasons and set(reasons) <= OLD_VERSION_REASONS
    failing = sources_failing(sources)
    recovering = state != 'healthy' and reasons == ['critical_incidents'] and failing is False
    soft = state != 'healthy' and bool(reasons) and (releasing or recovering or set(reasons) <= SOFT_REASONS)
    # One clock for the whole release: pending items changing meanwhile must not restart it.
    soft_key = 'version_mismatch' if releasing else 'recovering' if recovering else signature
    if (previous or {}).get('signature') == signature:
        if (previous or {}).get('softSince'):
            save({'state': previous.get('state'), 'signature': signature})
        return
    if soft:
        now = time.time()
        since = previous.get('softSince') if (previous or {}).get('softSignature') == soft_key else None
        since = since or now
        grace = (SOFT_GRACE['version_mismatch'] if releasing else RECOVERY_GRACE_SECONDS if recovering
                 else min(SOFT_GRACE[reason] for reason in reasons))
        if now - since < grace:
            save({**{k: v for k, v in (previous or {}).items() if k in ('state', 'signature')},
                  'softSignature': soft_key, 'softSince': since})
            return
        cause = ('incidente do Clube que não fechou, mesmo com as fontes lendo' if recovering
                 else 'versão nova sem propagar' if 'version_mismatch' in reasons
                 else 'gateway de entrega sem resposta' if 'delivery_unconfigured' in reasons
                 else 'gateway do WhatsApp sem resposta' if 'beeper_gateway_unavailable' in reasons
                 else 'proteção de cota que não liberou')
        reasons_note = f"\nHá {int((now - since) // 60)} min ({cause})."
    else:
        reasons_note = ''
    if state == 'healthy':
        # Only recovery from an announced problem; a blip that never alerted stays silent.
        if (previous or {}).get('state') not in (None, 'healthy'):
            notify(f'uol-ready-{signature}-{os.urandom(4).hex()}', 'UOL normalizado', 'O Worker e o gateway UOL voltaram ao normal.')
    else:
        snap = result.get('snapshot') or {}
        technical = (f"Estado: {state}\nMotivos: {', '.join(reasons) or '-'}\n"
                     f"Worker readyz HTTP {snap.get('readinessStatus')}, livez HTTP {snap.get('livenessStatus')}." + reasons_note
                     + describe_sources(sources))
        if failing and ({'scan_stale', 'critical_incidents'} & set(reasons)) and not soft:
            # The Worker is up; the Clube is what does not answer. Say so first, in plain words.
            title = 'UOL: Clube não responde'
            body = (f"O bot não está conseguindo ler o Clube UOL ({clube_summary(sources)}). "
                    'Ofertas novas podem atrasar até ele voltar; avisamos quando normalizar.\n\n' + technical)
        else:
            title, body = f'UOL: {state}', technical
        notify(f'uol-ready-{signature}-{os.urandom(4).hex()}', title, body)
    save({'state': state, 'signature': signature})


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
