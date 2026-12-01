// Revisão de 30/11/2026: uma queda ou um passo travado não pode parar o envio para sempre.
import { test, mock } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventEmitter } from 'node:events';
import { startWhatsApp } from '../src/whatsapp.js';
import { createWaVersion } from '../src/wa-version.js';
import { createSender } from '../src/sender.js';
import { createProcessor } from '../src/processor.js';
import { openStore } from '../src/store.js';

function setup(t) {
  const dir = mkdtempSync(join(tmpdir(), 'never-stops-'));
  const store = openStore(join(dir, 'db.sqlite'));
  t.after(() => { store.close(); rmSync(dir, { recursive: true, force: true }); });
  return store;
}
const socket = () => ({ ev: new EventEmitter(), ws: new EventEmitter(), end: async () => {} });
const drop = (s, statusCode = 428) => s.ev.emit('connection.update', { connection: 'close', lastDisconnect: { error: { output: { statusCode } } } });

test('depois das tentativas rápidas o WhatsApp continua tentando e volta sozinho', async t => {
  const store = setup(t);
  mock.timers.enable({ apis: ['setTimeout'] });
  t.after(() => mock.timers.reset());
  const sockets = [];
  const wa = startWhatsApp({ store, socketFactory: () => { sockets.push(socket()); return sockets.at(-1); }, logger: { log() {} } });
  for (let i = 0; i < 20; i++) { drop(sockets.at(-1)); mock.timers.tick(301000); }
  assert.equal(sockets.length, 21);
  await wa.stop();
});

test('falha ao criar a conexão e conexão muda são refeitas', async t => {
  const store = setup(t);
  mock.timers.enable({ apis: ['setTimeout'] });
  t.after(() => mock.timers.reset());
  const sockets = []; let calls = 0;
  const wa = startWhatsApp({ store, logger: { log() {} }, socketFactory: () => {
    if (++calls === 1) throw new Error('boom');
    sockets.push(socket()); return sockets.at(-1);
  } });
  mock.timers.tick(301000);
  assert.equal(sockets.length, 1);
  mock.timers.tick(601000); // nunca abriu nem fechou
  assert.equal(sockets.length, 2);
  await wa.stop();
});

test('sessão encerrada pelo WhatsApp não é insistida: exige o dono', async t => {
  const store = setup(t);
  mock.timers.enable({ apis: ['setTimeout'] });
  t.after(() => mock.timers.reset());
  const sockets = [];
  const wa = startWhatsApp({ store, socketFactory: () => { sockets.push(socket()); return sockets.at(-1); }, logger: { log() {} } });
  drop(sockets.at(-1), 401);
  mock.timers.tick(24 * 3600 * 1000);
  assert.equal(sockets.length, 1);
  assert.equal(wa.state(), 'reconnect_required');
  await wa.stop();
});

// Os timers do teste são falsos; deixa as promessas pendentes assentarem.
const settle = () => new Promise(resolve => setImmediate(resolve));

test('conecta com a versão atual do WhatsApp Web e relê depois de um 405', async t => {
  const store = setup(t);
  mock.timers.enable({ apis: ['setTimeout'] });
  t.after(() => mock.timers.reset());
  const sockets = [], versions = []; let revision = 100, reads = 0;
  const waVersion = createWaVersion({ logger: { log() {} },
    fetchVersion: async () => { reads++; return { version: [2, 3000, revision], isLatest: true }; } });
  const wa = startWhatsApp({ store, waVersion, logger: { log() {} },
    socketFactory: options => { versions.push(options.version); sockets.push(socket()); return sockets.at(-1); } });
  await settle();
  assert.deepEqual(versions, [[2, 3000, 100]]);
  drop(sockets.at(-1), 428); mock.timers.tick(61000); await settle();
  assert.equal(reads, 1); // queda comum reaproveita a versão lida
  revision = 200;
  drop(sockets.at(-1), 405); mock.timers.tick(61000); await settle();
  assert.deepEqual(versions.at(-1), [2, 3000, 200]);
  assert.equal(sockets.length, 3);
  await wa.stop();
});

test('leitura da versão que falha ou trava não impede a conexão', async t => {
  const store = setup(t);
  mock.timers.enable({ apis: ['setTimeout'] });
  t.after(() => mock.timers.reset());
  const sockets = [], versions = []; let mode = 'hang';
  const waVersion = createWaVersion({ logger: { log() {} }, fetchVersion: () => {
    if (mode === 'hang') return new Promise(() => {});
    if (mode === 'stale') return Promise.resolve({ version: [2, 3000, 1], isLatest: false });
    return Promise.resolve({ version: [2, 3000, 300], isLatest: true });
  } });
  const wa = startWhatsApp({ store, waVersion, logger: { log() {} },
    socketFactory: options => { versions.push(options.version); sockets.push(socket()); return sockets.at(-1); } });
  await settle();
  assert.equal(sockets.length, 0);
  mock.timers.tick(10001); await settle();
  assert.deepEqual(versions, [undefined]); // prazo estourado: versão do pacote
  mode = 'ok'; drop(sockets.at(-1), 405); mock.timers.tick(61000); await settle();
  assert.deepEqual(versions.at(-1), [2, 3000, 300]);
  mode = 'stale'; drop(sockets.at(-1), 405); mock.timers.tick(61000); await settle();
  assert.deepEqual(versions.at(-1), [2, 3000, 300]); // falha mantém a última lida
  await wa.stop();
});

test('encerrar durante a leitura da versão não abre conexão', async t => {
  const store = setup(t);
  let release, opened = 0;
  const wa = startWhatsApp({ store, logger: { log() {} },
    waVersion: { resolve: () => new Promise(resolve => { release = resolve; }), invalidate() {} },
    socketFactory: () => { opened++; return socket(); } });
  await wa.stop();
  release([2, 3000, 1]); await settle();
  assert.equal(opened, 0);
});

test('envio que não termina libera a fila e fica incerto, sem reenvio', async t => {
  const store = setup(t);
  const destination = { type: 'group', jid: '1@g.us', verified: true };
  for (const key of ['preso', 'seguinte']) store.enqueue({ key, destination: destination.jid, payload: { destinationAlias: 'a', text: key } });
  let relays = 0;
  const whatsapp = { isReady: () => true, verifyDestination: async () => {}, socket: () => ({ user: { id: 'me' },
    relayMessage: () => (++relays === 1 ? new Promise(() => {}) : Promise.resolve()) }) };
  const send = createSender({ store, whatsapp, canSend: () => true, deadlineMs: 20, prepare: async () => ({}),
    getConfig: () => ({ operation: { paused: false, dryRun: false, minDelayMs: 0 }, destinations: { a: destination } }),
    generateMessage: async (jid, _content, { messageId }) => ({ key: { id: messageId, remoteJid: jid }, message: { conversation: 'x' } }) });
  await send(); await send();
  assert.equal(relays, 2);
  const states = store.db.prepare('SELECT dedup_key, state, attempts FROM jobs ORDER BY dedup_key').all();
  assert.deepEqual(states.map(row => [row.state, row.attempts]), [['unknown', 1], ['unknown', 1]]);
});

test('leitura com falha passageira é repetida antes de estacionar', async t => {
  const store = setup(t);
  store.db.prepare("INSERT INTO push_events(id,payload,received_at,state) VALUES ('e','{}',1,'pending')").run();
  let reads = 0; const waits = [];
  const process = createProcessor({ store, sleep: async ms => { waits.push(ms); },
    decodeEvent: () => ({ eventMetadata: [{ value: 'https://x.com/a/status/1234567890123' }] }),
    readPost: async () => { reads++; throw new Error('post_article_missing'); },
    getConfig: () => ({ operation: { paused: false, dryRun: true }, sources: ['a'] }) });
  await process();
  const row = store.db.prepare('SELECT state, code FROM push_events').get();
  assert.equal(reads, 3);
  assert.deepEqual(waits, [3000, 12000]);
  assert.deepEqual({ ...row }, { state: 'pending_review', code: 'post_article_missing' });
});

test('notificação malformada é estacionada e não derruba o processamento', async t => {
  const store = setup(t);
  for (const id of ['ruim', 'boa']) store.db.prepare("INSERT INTO push_events(id,payload,received_at,state) VALUES (?,'{}',?,'pending')").run(id, id === 'ruim' ? 1 : 2);
  const processEvents = createProcessor({ store, decodeEvent: () => ({}), getConfig: () => ({ operation: { dryRun: true }, sources: [] }) });
  await processEvents();
  assert.deepEqual(store.db.prepare('SELECT state FROM push_events').all().map(row => row.state), ['pending_review', 'pending_review']);
});
