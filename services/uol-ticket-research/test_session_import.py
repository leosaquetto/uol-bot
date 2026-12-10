import json
import os
from pathlib import Path
import stat
import tempfile
import unittest

from session_import import install


def session(user='101', sessionid='fixture-session'):
    return json.dumps({'user_agent': 'fixture-agent', 'extra': 'dropped', 'cookies': [
        {'name': 'sessionid', 'value': sessionid, 'domain': '.instagram.com', 'path': '/'},
        {'name': 'ds_user_id', 'value': user, 'domain': '.instagram.com', 'path': '/'},
        {'name': 'unrelated', 'value': 'x', 'domain': '.instagram.com', 'path': '/'}]}).encode()


class SessionImportTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)

    def test_installs_private_file_and_reports_no_session_values(self):
        result = install(session(), 'b', self.dir)
        self.assertEqual(result, {'ok': True, 'account': 'b', 'cookies': 2})
        self.assertNotIn('fixture-session', json.dumps(result))
        path = self.dir/'session-b.json'
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        saved = json.loads(path.read_text())
        self.assertEqual(sorted(c['name'] for c in saved['cookies']), ['ds_user_id', 'sessionid'])
        self.assertNotIn('extra', saved)
        self.assertEqual([p.name for p in self.dir.iterdir()], ['session-b.json'])

    def test_refuses_the_same_instagram_account_under_two_letters(self):
        self.assertTrue(install(session(), 'a', self.dir)['ok'])
        result = install(session(sessionid='other'), 'b', self.dir)
        self.assertEqual(result, {'ok': False, 'error': 'same_account_as_session.json'})
        self.assertFalse((self.dir/'session-b.json').exists())

    def test_rejects_logged_out_or_invalid_input_without_touching_current_file(self):
        self.assertTrue(install(session(), 'b', self.dir)['ok'])
        before = (self.dir/'session-b.json').read_bytes()
        logged_out = json.dumps({'user_agent': 'fixture-agent', 'cookies': []}).encode()
        self.assertEqual(install(logged_out, 'b', self.dir)['error'], 'not_logged_in')
        no_session = json.dumps({'user_agent': 'fixture-agent', 'cookies': [
            {'name': 'ds_user_id', 'value': '7', 'domain': '.instagram.com'}]}).encode()
        self.assertEqual(install(no_session, 'b', self.dir)['error'], 'invalid_session_file')
        self.assertEqual(install(b'{', 'b', self.dir)['error'], 'invalid_json')
        self.assertEqual(install(session(), '../x', self.dir)['error'], 'invalid_account')
        self.assertEqual((self.dir/'session-b.json').read_bytes(), before)
        self.assertEqual(sorted(p.name for p in self.dir.iterdir()), ['session-b.json'])


if __name__ == '__main__':
    unittest.main()
