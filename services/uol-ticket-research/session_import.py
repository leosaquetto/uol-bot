"""Install one Instagram session for the Story monitor from stdin, printing no session data.

Runs on the Oracle as the monitor user, fed by import_session.mjs on the owner's Mac:
    ... | sudo -u uol-instagram-monitor python3 -B session_import.py --account b

The session is validated with the monitor's own loader before it replaces anything, then
written atomically as 0600. Only the account letter, the cookie count and a result code
are printed. A changed session file makes the monitor bring that account back into the turn.
"""
import argparse
import json
import os
from pathlib import Path
import re
import sys
import tempfile

from instagram import COOKIE_DOMAINS, COOKIE_NAMES, InstagramClient, SessionError
from monitor import ACCOUNT_ID, account_session_name

MAX_INPUT_BYTES = 64 * 1024
DATA_DIR = Path('/var/lib/uol-instagram-monitor')


def account_user_id(data):
    for cookie in data.get('cookies', []):
        if isinstance(cookie, dict) and cookie.get('name') == 'ds_user_id' and isinstance(cookie.get('value'), str):
            return cookie['value']
    return ''


def stored_user_id(path):
    try:
        return account_user_id(json.loads(path.read_text()))
    except (OSError, ValueError, AttributeError):
        return ''


def install(raw, account, directory):
    if not ACCOUNT_ID.fullmatch(account):
        return {'ok': False, 'error': 'invalid_account'}
    if len(raw) > MAX_INPUT_BYTES:
        return {'ok': False, 'error': 'input_limit'}
    try:
        data = json.loads(raw)
    except ValueError:
        return {'ok': False, 'error': 'invalid_json'}
    if not isinstance(data, dict) or not isinstance(data.get('cookies'), list):
        return {'ok': False, 'error': 'invalid_session'}
    # Keep only what the monitor reads; nothing else from the browser reaches the server disk.
    clean = {'user_agent': data.get('user_agent'), 'cookie_header': '',
             'cookies': [c for c in data['cookies'] if isinstance(c, dict) and c.get('name') in COOKIE_NAMES
                         and c.get('domain', '.instagram.com') in COOKIE_DOMAINS]}
    user = account_user_id(clean)
    if not re.fullmatch(r'[0-9]{1,24}', user):
        return {'ok': False, 'error': 'not_logged_in'}
    target = directory / account_session_name(account)
    # Two letters must never be the same Instagram account: the turn would not halve anything.
    for other in sorted(directory.glob('session*.json')):
        if other.name != target.name and stored_user_id(other) == user:
            return {'ok': False, 'error': 'same_account_as_' + other.name}
    fd, temporary = tempfile.mkstemp(prefix='.session-import-', dir=directory)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as handle:
            os.fchmod(handle.fileno(), 0o600)
            json.dump(clean, handle, ensure_ascii=True)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            # The monitor's own loader, with no network: same checks as a real read.
            InstagramClient(temporary, opener_factory=lambda: None)
        except SessionError as error:
            return {'ok': False, 'error': error.reason}
        os.replace(temporary, target)
        temporary = None
    finally:
        if temporary is not None:
            os.unlink(temporary)
    return {'ok': True, 'account': account, 'cookies': len(clean['cookies'])}


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--account', required=True)
    parser.add_argument('--data-dir', type=Path, default=DATA_DIR)
    args = parser.parse_args()
    result = install(sys.stdin.buffer.read(MAX_INPUT_BYTES + 1), args.account, args.data_dir)
    print(json.dumps(result))
    raise SystemExit(0 if result['ok'] else 1)


if __name__ == '__main__':
    main()
