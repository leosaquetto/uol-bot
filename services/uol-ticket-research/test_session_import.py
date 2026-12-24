import json
import os
from pathlib import Path
import stat
import tempfile
import unittest

from session_import import install


HEADERS = {'accept': 'text/html', 'sec-ch-ua': '"Chromium";v="158"', 'x-other': 'dropped'}


def session(user='101', sessionid='fixture-session', headers=HEADERS):
    return json.dumps({'user_agent': 'fixture-agent', 'extra': 'dropped', 'headers': headers, 'cookies': [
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
        self.assertEqual(result, {'ok': True, 'account': 'b', 'cookies': 2, 'headers': 2, 'headersFrom': 'browser'})
        self.assertNotIn('fixture-session', json.dumps(result))
        path = self.dir/'session-b.json'
        self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        saved = json.loads(path.read_text())
        self.assertEqual(sorted(c['name'] for c in saved['cookies']), ['ds_user_id', 'sessionid'])
        self.assertNotIn('extra', saved)
        self.assertEqual(saved['headers'], {'accept': 'text/html', 'sec-ch-ua': '"Chromium";v="158"'})
        self.assertEqual([p.name for p in self.dir.iterdir()], ['session-b.json'])

    def test_refuses_the_same_instagram_account_under_two_letters(self):
        self.assertTrue(install(session(), 'a', self.dir)['ok'])
        result = install(session(sessionid='other'), 'b', self.dir)
        self.assertEqual(result, {'ok': False, 'error': 'same_account_as_session.json'})
        self.assertFalse((self.dir/'session-b.json').exists())

    def test_an_old_backup_of_the_same_account_does_not_block_a_new_login(self):
        # 24/12/2026: a renewal backup made the login of account A look like a second letter.
        (self.dir/'session-before-renewal.private.json').write_bytes(session())
        self.assertTrue(install(session(), 'a', self.dir)['ok'])

    def test_rejects_logged_out_or_invalid_input_without_touching_current_file(self):
        self.assertTrue(install(session(), 'b', self.dir)['ok'])
        before = (self.dir/'session-b.json').read_bytes()
        logged_out = json.dumps({'user_agent': 'fixture-agent', 'headers': HEADERS, 'cookies': []}).encode()
        self.assertEqual(install(logged_out, 'b', self.dir)['error'], 'not_logged_in')
        no_session = json.dumps({'user_agent': 'fixture-agent', 'headers': HEADERS, 'cookies': [
            {'name': 'ds_user_id', 'value': '7', 'domain': '.instagram.com'}]}).encode()
        self.assertEqual(install(no_session, 'b', self.dir)['error'], 'invalid_session_file')
        self.assertEqual(install(b'{', 'b', self.dir)['error'], 'invalid_json')
        self.assertEqual(install(session(), '../x', self.dir)['error'], 'invalid_account')
        self.assertEqual((self.dir/'session-b.json').read_bytes(), before)
        self.assertEqual(sorted(p.name for p in self.dir.iterdir()), ['session-b.json'])

    def test_session_without_navigation_headers_borrows_account_a_or_is_refused(self):
        # 11/12/2026: without these headers Instagram served the app shell and no Story.
        self.assertEqual(install(session(headers={}), 'b', self.dir)['error'], 'missing_browser_headers')
        self.assertTrue(install(session(user='1'), 'a', self.dir)['ok'])
        result = install(session(user='2', headers={}), 'b', self.dir)
        self.assertEqual((result['ok'], result['headersFrom']), (True, 'a'))
        saved = json.loads((self.dir/'session-b.json').read_text())
        self.assertEqual(saved['headers']['sec-ch-ua'], '"Chromium";v="158"')


if __name__ == '__main__':
    unittest.main()
