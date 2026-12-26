import json
from pathlib import Path
import tempfile
import unittest

import relogin
from monitor import Monitor

HEADERS = {'accept': 'text/html'}


def cookies(user='101', sessionid='phone-session'):
    return [{'name': 'sessionid', 'value': sessionid, 'domain': '.instagram.com', 'path': '/'},
            {'name': 'ds_user_id', 'value': user, 'domain': '.instagram.com', 'path': '/'}]


def reads(status):
    class Client:
        def __init__(self, path):
            self.path = path

        def collect(self):
            return {'status': status}
    return Client


class ReloginTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.target = self.dir/'session.json'
        self.target.write_text(json.dumps({'user_agent': 'server-agent', 'headers': HEADERS,
                                           'cookies': cookies(sessionid='old-session')}))
        self.target.chmod(0o600)

    def saved(self):
        return json.loads(self.target.read_text())

    def test_keeps_the_server_browser_identity_and_replaces_only_after_a_read(self):
        self.assertEqual(relogin.apply_login(self.dir, 'a', self.target, cookies(), reads('found')), '')
        self.assertEqual(self.saved()['user_agent'], 'server-agent')
        self.assertEqual(self.saved()['cookies'][0]['value'], 'phone-session')
        self.assertEqual([p.name for p in self.dir.iterdir()], ['session.json'])

    def test_a_login_that_does_not_read_leaves_the_current_session(self):
        for status, error in (('auth_required', 'login_refused'), ('unknown', 'read_inconclusive'),
                              ('rate_limited', 'rate_limited')):
            self.assertEqual(relogin.apply_login(self.dir, 'a', self.target, cookies(), reads(status)), error)
            self.assertEqual(self.saved()['cookies'][0]['value'], 'old-session')

    def test_refuses_another_instagram_account_under_the_same_letter(self):
        self.assertEqual(relogin.apply_login(self.dir, 'a', self.target, cookies('202'), reads('found')),
                         'different_account')
        self.assertEqual(relogin.apply_login(self.dir, 'b', self.dir/'session-b.json', cookies(), reads('found')),
                         'same_account')

    def test_monitor_reactivates_the_account_and_answers_the_worker(self):
        sent = []

        def exchange(config, payload=None):
            if payload is None:
                return {'ok': True, 'request': {'id': 'request-1', 'account': 'a', 'cookies': cookies()}}
            sent.append(payload)

        monitor = Monitor(self.dir, {'ingestToken': 'a'*64}, clock=lambda: 1000000.0)
        monitor.state['instagramAccounts']['a'].update(status='auth_required', blockedUntil=2000000.0)
        monitor.check_relogin(exchange, lambda *args: '')
        monitor.check_relogin(exchange, lambda *args: '')
        self.assertEqual(sent, [{'id': 'request-1', 'ok': True, 'error': ''}])
        self.assertFalse(monitor.account_summary()['a']['loggedOut'])
        self.assertNotIn('phone-session', json.dumps(monitor.state))


if __name__ == '__main__':
    unittest.main()
