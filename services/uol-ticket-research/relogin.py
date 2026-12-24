"""Install a login the owner made on the phone (24/12/2026); nothing secret is printed or logged.

The phone sends only Instagram's login cookies. The browser identity stays the one the monitor
already uses, so the phone's own user agent never reaches Instagram from this server. The new
session must read the Stories before it replaces the current one.
"""
import json
import os
from pathlib import Path
import tempfile
import urllib.request

from instagram import InstagramClient, NoRedirect, SessionError

RELOGIN_URL = 'https://uol-telegram-shadow-pilot.leosaquetto.workers.dev/instagram-relogin'
PERIOD = 60
TIMEOUT = 10


def exchange(config, payload=None):
    """GET the waiting login, or POST its result. None when the Worker did not answer."""
    request = urllib.request.Request(
        RELOGIN_URL, data=None if payload is None else json.dumps(payload).encode(),
        method='GET' if payload is None else 'POST', headers={
            'Authorization': 'Bearer ' + config['ingestToken'], 'Content-Type': 'application/json',
            'Accept': 'application/json', 'User-Agent': 'UOLInstagramMonitor/1.0'})
    try:
        with urllib.request.build_opener(NoRedirect()).open(request, timeout=TIMEOUT) as response:
            value = json.loads(response.read(65537))
        return value if value.get('ok') is True else None
    except Exception:
        return None


def _stored(path):
    try:
        data = json.loads(path.read_text())
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def apply_login(directory, account, target, cookies, client=InstagramClient):
    """Returns '' when installed, else the reason shown on the phone."""
    # Imported here: session_import reads names from monitor.py, which imports this module.
    from session_import import account_user_id, install
    directory = Path(directory)
    current = _stored(target)
    # Without its own file, the account borrows the first account's browser identity.
    browser = current if current.get('headers') else _stored(directory / 'session.json')
    phone = {'cookies': cookies if isinstance(cookies, list) else []}
    user = account_user_id(phone)
    if not user:
        return 'not_logged_in'
    if account_user_id(current) not in ('', user):
        return 'different_account'
    candidate = {'user_agent': browser.get('user_agent'), 'headers': browser.get('headers'),
                 'cookie_header': '', 'cookies': phone['cookies']}
    with tempfile.TemporaryDirectory(prefix='.relogin-', dir=directory) as temporary:
        path = Path(temporary) / 'session.json'
        with open(path, 'w', encoding='utf-8') as handle:
            os.fchmod(handle.fileno(), 0o600)
            json.dump(candidate, handle)
        try:
            result = client(path).collect()
        except SessionError:
            return 'login_refused'
        if result['status'] == 'rate_limited':
            return 'rate_limited'
        if result['status'] == 'auth_required':
            return 'login_refused'
        if result['status'] not in ('found', 'empty'):
            return 'read_inconclusive'
        # The read may have refreshed cookies; keep those.
        outcome = install(path.read_bytes(), account, directory)
    if outcome['ok']:
        return ''
    return 'same_account' if outcome['error'].startswith('same_account_as_') else 'install_failed'
