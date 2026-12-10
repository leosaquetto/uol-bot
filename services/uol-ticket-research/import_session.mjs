// Bridge for a new Instagram session of the Story monitor (owner, 10/12/2026).
//
//   node import_session.mjs --account b
//
// Opens Google Chrome with an empty temporary profile on the owner's Mac. The owner logs in
// to the dedicated account (and solves any challenge) by hand. The script only waits for the
// login cookie through the DevTools protocol on 127.0.0.1, then pipes the session over SSH
// stdin to session_import.py on the Oracle, which validates it and writes it as 0600 for the
// monitor user. Cookie values never reach argv, the terminal or a file on the Mac; the
// temporary profile is deleted at the end. The script never types a password.
import { spawn } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';

const CHROME = '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';
const LOGIN_URL = 'https://www.instagram.com/accounts/login/';
// Same list as COOKIE_NAMES in instagram.py; the server filters again.
const COOKIE_NAMES = new Set(['sessionid', 'csrftoken', 'ds_user_id', 'mid', 'ig_did', 'rur', 'datr', 'ig_nrcb', 'ps_l', 'ps_n', 'wd', 'dpr']);
const REMOTE = 'cd /opt/uol-instagram-monitor && sudo -u uol-instagram-monitor /usr/bin/python3 -B session_import.py --account ';
const WAIT_MS = 20 * 60 * 1000;

export function buildSession(cookies, userAgent) {
  const kept = cookies
    .filter(c => COOKIE_NAMES.has(c.name) && /(^|\.)instagram\.com$/.test(c.domain))
    .map(c => ({ name: c.name, value: c.value, domain: c.domain, path: c.path || '/', secure: c.secure !== false,
      expires: c.expires > 0 ? Math.floor(c.expires) : null, httpOnly: Boolean(c.httpOnly) }));
  return { user_agent: userAgent, cookie_header: '', cookies: kept };
}

export function loggedIn(cookies) {
  const has = name => cookies.some(c => c.name === name && c.value && /(^|\.)instagram\.com$/.test(c.domain));
  return has('sessionid') && has('ds_user_id');
}

function argument(name, fallback) {
  const index = process.argv.indexOf('--' + name);
  return index > 0 ? process.argv[index + 1] : fallback;
}

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

async function devtools(profile) {
  for (let i = 0; i < 100; i++) {
    try {
      const [port, path] = readFileSync(join(profile, 'DevToolsActivePort'), 'utf8').trim().split('\n');
      const socket = new WebSocket(`ws://127.0.0.1:${port}${path}`);
      await new Promise((resolve, reject) => { socket.onopen = resolve; socket.onerror = reject; });
      let id = 0;
      const waiting = new Map();
      socket.onmessage = event => {
        const message = JSON.parse(event.data);
        const done = waiting.get(message.id);
        if (done) { waiting.delete(message.id); done(message); }
      };
      return { socket, send: (method, params = {}) => new Promise(resolve => {
        waiting.set(++id, resolve);
        socket.send(JSON.stringify({ id, method, params }));
      }) };
    } catch { await sleep(300); }
  }
  throw new Error('devtools_unavailable');
}

function upload(server, account, body) {
  return new Promise((resolve, reject) => {
    const ssh = spawn('ssh', ['-i', server.identityFile, '-o', 'BatchMode=yes', server.sshTarget, REMOTE + account],
      { stdio: ['pipe', 'pipe', 'inherit'] });
    let out = '';
    ssh.stdout.on('data', chunk => { out += chunk; });
    ssh.on('error', reject);
    ssh.on('close', code => resolve({ code, out: out.trim() }));
    ssh.stdin.end(body);
  });
}

async function main() {
  const account = argument('account', 'b');
  if (!/^[a-z]$/.test(account)) throw new Error('invalid_account');
  const server = JSON.parse(readFileSync(argument('server', join(homedir(), '.config/uol-ticket-research/server.json')), 'utf8'));
  const profile = mkdtempSync(join(tmpdir(), 'uol-instagram-login-'));
  const chrome = spawn(CHROME, [`--user-data-dir=${profile}`, '--remote-debugging-address=127.0.0.1',
    '--remote-debugging-port=0', '--no-first-run', '--no-default-browser-check', LOGIN_URL], { stdio: 'ignore' });
  try {
    const browser = await devtools(profile);
    console.log(`Entre na conta dedicada (${account.toUpperCase()}) na janela do Chrome que abriu. Não saia da conta depois.`);
    const deadline = Date.now() + WAIT_MS;
    let cookies = [];
    while (Date.now() < deadline) {
      cookies = (await browser.send('Storage.getCookies')).result?.cookies || [];
      if (loggedIn(cookies)) break;
      await sleep(3000);
    }
    if (!loggedIn(cookies)) throw new Error('login_timeout');
    await sleep(3000);  // Let the page settle the last cookies after the login redirect.
    cookies = (await browser.send('Storage.getCookies')).result?.cookies || [];
    const { userAgent } = (await browser.send('Browser.getVersion')).result;
    const session = buildSession(cookies, userAgent);
    console.log(`Login visto (${session.cookies.length} cookies). Enviando para a Oracle...`);
    const result = await upload(server, account, JSON.stringify(session));
    console.log(result.out || `ssh terminou com código ${result.code}`);
    await browser.send('Browser.close').catch(() => {});
    browser.socket.close();
    process.exitCode = result.code;
  } finally {
    chrome.kill();
    await sleep(500);
    rmSync(profile, { recursive: true, force: true });
  }
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(error => { console.error(error.message); process.exitCode = 1; });
}
