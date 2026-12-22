import assert from 'node:assert/strict';
import test from 'node:test';
import { buildSession, loggedIn, navigationHeaders } from './import_session.mjs';

const cookie = (name, value = 'v', domain = '.instagram.com', extra = {}) => ({ name, value, domain, path: '/', ...extra });

test('waits for both the session and the user cookie of Instagram', () => {
  assert.equal(loggedIn([cookie('csrftoken')]), false);
  assert.equal(loggedIn([cookie('sessionid'), cookie('ds_user_id', 'v', '.evil.com')]), false);
  assert.equal(loggedIn([cookie('sessionid'), cookie('ds_user_id')]), true);
});

test('keeps only the Instagram cookies the monitor reads, in its session.json shape', () => {
  const session = buildSession([
    cookie('sessionid', 's', '.instagram.com', { expires: 1800000000.5, httpOnly: true }),
    cookie('ds_user_id', '1', '.instagram.com', { expires: -1 }),
    cookie('sessionid', 'x', '.facebook.com'),
    cookie('tracking'),
  ], 'fixture-agent');
  assert.equal(session.user_agent, 'fixture-agent');
  assert.equal(session.cookie_header, '');
  assert.deepEqual(session.cookies.map(c => [c.name, c.expires, c.httpOnly]),
    [['sessionid', 1800000000, true], ['ds_user_id', null, false]]);
});

test('keeps the navigation headers Instagram needs to send Story data, and nothing else', () => {
  assert.deepEqual(navigationHeaders({ 'Accept': 'text/html', 'sec-ch-ua': '"Chromium";v="158"',
    cookie: 'sessionid=secret', 'sec-fetch-dest': 'document\r\nx: y' }),
  { accept: 'text/html', 'sec-ch-ua': '"Chromium";v="158"' });
  assert.deepEqual(buildSession([], 'ua', { accept: 'text/html' }).headers, { accept: 'text/html' });
});
