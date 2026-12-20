'use strict';
/** Native TRX mode: the fee is paid from the very balance being swept, so the amount must be balance - reserve. */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { spawn } = require('child_process');
const net = require('net');
const tx = require('../src/tron/tx');
const pb = require('../src/tron/protobuf');
const { TrxAdapter, createAdapter } = require('../src/tokenAdapter');
const { ResourceOracle } = require('../src/resourceOracle');
const { Sweeper } = require('../src/sweeper');
const { StateStore } = require('../src/stateStore');
const { Metrics } = require('../src/metrics');
const { NodePool } = require('../src/nodePool');
const { BlockWatcher } = require('../src/watcher');
const { TelegramNotifier } = require('../src/telegram');
const TelegramRateLimiter = require('../src/rateLimiter');
const { startMockNode } = require('./helpers/mockNode');
const { parseUnits } = require('../src/units');

const OWNER = 'TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t';
const DEST = 'TLa2f6VPqDgRE67v1736s7bJ8Ray5wYjU7';
const HEAD = { number: 70000123, id: 'cd'.repeat(32), parentId: '00000000042c1a8b' + 'ab'.repeat(24), timestamp: 1765000000000 };
const logger = { info() {}, warn() {}, error() {}, debug() {}, tail: () => [] };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const TRX = (n) => parseUnits(String(n), 6);

/* ---------- transaction ---------- */

test('TRX: TransferContract is built, round-trips and every tampering is detected', () => {
  const intent = { mode: 'trx', owner: OWNER, to: DEST, amount: 123_456_789n };
  const b = tx.buildSweep(intent, HEAD);
  const d = tx.decodeRawData(b.rawData);
  assert.equal(d.contracts[0].type, 1);
  assert.equal(d.feeLimit, 0n);
  const f = pb.decode(d.contracts[0].value);
  assert.equal(BigInt(pb.first(f, 3).value), 123_456_789n);
  for (const bad of [{ amount: 1n }, { to: OWNER }, { owner: DEST }]) assert.throws(() => tx.verifySweep(b.rawData, { ...intent, ...bad }), /self-check failed/);
  assert.throws(() => tx.buildSweep({ ...intent, amount: 0n }, HEAD));
});

/* ---------- adapter ---------- */

test('TRX adapter: balance is the account balance; the freshest nodes win; mode is selected from config', async () => {
  const pool = {
    nodes: [1, 2],
    headOf: (u) => ({ a: 100, b: 99 })[u],
    async readQuorum() { return { ok: [{ data: { balance: 5_000_000 }, node: 'a', url: 'a' }, { data: { balance: 1_000_000 }, node: 'b', url: 'b' }], errors: [] }; }
  };
  const a = new TrxAdapter({ pool, owner: OWNER, logger });
  const b = await a.readBalances(2, { minHead: 100 });
  assert.equal(b.token, 5_000_000n);
  assert.equal(b.trx, 5_000_000n);
  assert.equal(a.symbol, 'TRX');
  assert.equal(createAdapter({ tokenMode: 'trx', sourceAddress: OWNER }, pool, logger).mode, 'trx');
  assert.deepEqual(a.intent(7n, DEST), { mode: 'trx', owner: OWNER, to: DEST, amount: 7n });
});

test('TRX adapter keeps full precision for huge balances (> 2^53 sun) through the real pool parser', async () => {
  const text = '{"balance":9007199254740993}';
  const pool = new NodePool({ nodes: [{ url: 'https://x.t' }], fetchImpl: async () => ({ ok: true, status: 200, headers: { get: () => null }, text: async () => text }) });
  const b = await new TrxAdapter({ pool, owner: OWNER, logger }).readBalances(1);
  assert.equal(b.token, 9007199254740993n);
});

/* ---------- fee reserve ---------- */

function oracle(over = {}) {
  const o = new ResourceOracle({ pool: {}, adapter: { mode: 'trx' }, config: { destinationAddress: DEST, sourceAddress: OWNER }, logger });
  Object.assign(o.s, { bandwidthAvailable: 600, destActivated: true, bandwidthFeeSun: 1000, activationFeeSun: 1_000_000 }, over);
  return o;
}

test('reserve: zero when bandwidth covers the tx and the destination is active', () => {
  assert.equal(oracle().reserveForTrx().reserveSun, 0n);
});

test('reserve: bandwidth burn (+20% margin) when there is no free/staked bandwidth', () => {
  assert.equal(oracle({ bandwidthAvailable: 0 }).reserveForTrx(300).reserveSun, 360_000n);
  assert.equal(oracle({ bandwidthAvailable: 100 }).reserveForTrx(300).reserveSun, 240_000n);
});

test('reserve: +1 TRX activation when the destination is not activated, and when that is still UNKNOWN (safe side)', () => {
  assert.equal(oracle({ destActivated: false }).reserveForTrx().reserveSun, 1_000_000n);
  assert.equal(oracle({ destActivated: null }).reserveForTrx().reserveSun, 1_000_000n);
  assert.equal(oracle({ destActivated: false, bandwidthAvailable: 0 }).reserveForTrx().reserveSun, 1_360_000n);
});

test('oracle reads destination activation, the activation fee and chain prices', async () => {
  const p = {
    async race(path, body) {
      if (path === '/wallet/getaccount') return { data: body.address === DEST ? { balance: 1 } : {} };
      if (path === '/wallet/getchainparameters') return { data: { chainParameter: [{ key: 'getCreateNewAccountFeeInSystemContract', value: 1000000 }, { key: 'getTransactionFee', value: 1000 }, { key: 'getEnergyFee', value: 420 }] } };
      if (path === '/wallet/getaccountresource') return { data: { freeNetLimit: 600 } };
      throw new Error(path);
    }
  };
  const o = new ResourceOracle({ pool: p, adapter: { mode: 'trx' }, config: { destinationAddress: DEST, sourceAddress: OWNER }, logger });
  await o.refreshAll(0n);
  assert.equal(o.s.destActivated, true);
  assert.equal(o.s.activationFeeSun, 1_000_000);
});

/* ---------- sweeper ---------- */

function mk(balanceSun, oracleOver = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'trx-'));
  const events = [];
  const broadcasts = [];
  const pool = {
    nodes: [{}], headOf: () => 0,
    broadcastRace(p, body) { broadcasts.push(body.transaction); const item = { node: 'n', ok: true, data: { result: true } }; return { first: Promise.resolve({ early: true, item }), all: Promise.resolve([item]) }; },
    async all() { return []; }, async race() { return { data: {} }; }
  };
  const adapter = { mode: 'trx', symbol: 'TRX', decimals: 6, balance: balanceSun, async readBalances() { return { token: this.balance, trx: this.balance, urls: [], nodes: [], degraded: false, accountExists: true }; }, intent(a, to) { return { mode: 'trx', owner: OWNER, to, amount: a }; } };
  const oc = oracle(oracleOver);
  oc.adapter = adapter;
  const watcher = { head: { ...HEAD } };
  const config = { destinationAddress: DEST, privateKey: '1'.repeat(64), expirationSeconds: 60, dryRun: false, minSweepTokens: '1', quorumReads: 1, trxLowWarnSun: TRX(5), skipResourceCheck: false };
  const s = new Sweeper({ config, pool, adapter, state: new StateStore({ dir, logger }), watcher, notifier: { send: (k, d) => events.push({ kind: k, ...d }) }, logger, metrics: new Metrics(), oracle: oc, signer: () => Buffer.alloc(65, 7) });
  s.init();
  return { s, adapter, broadcasts, events, oc };
}
const sentAmount = (hex) => {
  const raw = pb.first(pb.decode(Buffer.from(hex, 'hex')), 1).value;
  return BigInt(pb.first(pb.decode(tx.decodeRawData(raw).contracts[0].value), 3).value);
};

test('sweeps the ENTIRE balance when no fee has to be burned', async () => {
  const { s, broadcasts } = mk(TRX(250));
  assert.equal((await s._cycle({ manual: false })).status, 'sent');
  assert.equal(sentAmount(broadcasts[0]), TRX(250));
});

test('keeps exactly the fee reserve behind when bandwidth is missing, so the fee can be paid', async () => {
  const { s, broadcasts } = mk(TRX(250), { bandwidthAvailable: 0 });
  await s._cycle({ manual: false });
  assert.equal(sentAmount(broadcasts[0]), TRX(250) - 360_000n);
});

test('first transfer to a not-yet-activated destination also reserves the 1 TRX activation fee', async () => {
  const { s, broadcasts } = mk(TRX(250), { destActivated: false, bandwidthAvailable: 0 });
  await s._cycle({ manual: false });
  assert.equal(sentAmount(broadcasts[0]), TRX(250) - 1_360_000n);
});

test('a balance that does not even cover the fee reserve is left alone (no failing transaction)', async () => {
  const { s, broadcasts } = mk(TRX(1.2), { destActivated: false }); // 1.2 TRX - 1 TRX reserve = 0.2 < 1 TRX minimum
  const r = await s._cycle({ manual: false });
  assert.equal(r.status, 'idle');
  assert.equal(broadcasts.length, 0);
});

test('probe fast path uses the NET amount too; no "low TRX" warning in native mode', async () => {
  const { s, broadcasts, events } = mk(TRX(1.2), { destActivated: false });
  await s.onProbe({ token: TRX(1.2), trx: TRX(1.2), urls: [], startedAt: Date.now() });
  assert.equal(broadcasts.length, 0);
  const x = mk(TRX(3));
  await x.s._cycle({ manual: false });
  assert.ok(!x.events.some((e) => e.kind === 'low_trx'), 'the balance is the asset, a low-TRX warning makes no sense');
  assert.ok(x.events.some((e) => e.kind === 'sweep_sent' && e.symbol === 'TRX'));
});

test('manual /emergency also nets out the fee reserve (the transaction must be payable)', async () => {
  const { s, broadcasts } = mk(TRX(0.8), { bandwidthAvailable: 0 }); // below the 1 TRX dust threshold, manual ignores that
  const r = await s.sweepNow();
  assert.equal(r.status, 'sent');
  assert.equal(sentAmount(broadcasts[0]), TRX(0.8) - 360_000n);
});

/* ---------- Telegram panel in TRX mode ---------- */

test('panel shows one TRX line (not "TRX" twice) in native mode', async () => {
  const sent = [];
  const bot = { on() {}, sendMessage: async (c, t) => { sent.push(t); }, editMessageText: async () => {}, answerCallbackQuery: async () => {}, deleteMessage: async () => {}, stopPolling: async () => {} };
  const ctx = () => ({
    sweeper: { lastBalances: { token: TRX(12), trx: TRX(12) }, sweepNow: async () => ({}) },
    pool: { snapshot: () => [], forceFailover: () => ({}) }, watcher: { head: { number: 5, timestamp: 1 }, ageMs: 100 },
    state: { paused: false, data: { pending: [], finalizing: [], history: [], totals: { count: 0, failed: 0, amount: '0' } }, setPaused: async () => {} },
    adapter: { mode: 'trx', symbol: 'TRX', decimals: 6, readBalances: async () => ({ token: TRX(12), trx: TRX(12) }) }, oracle: null, genesis: '', runtime: { lagMs: 0 }
  });
  const n = new TelegramNotifier({ config: { telegram: { token: '1:AAAAAAAAAAAAAAAAAAAAAAAA', chatId: '1', password: 'pppppppp' }, sourceAddress: OWNER, destinationAddress: DEST, nodes: [], minSweepTokens: '1', quorumReads: 1, expirationSeconds: 60 }, getContext: ctx, limiter: new TelegramRateLimiter(), logger, metrics: new Metrics(), botFactory: () => bot });
  await n.start();
  await n._onMessage({ chat: { id: 1 }, text: 'pppppppp', message_id: 1 });
  await n._onMessage({ chat: { id: 1 }, text: '/balance', message_id: 2 });
  assert.equal((sent.at(-1).match(/TRX/g) || []).length, 1);
  assert.match(sent[0], /12 TRX/);
});

/* ---------- end to end over HTTP ---------- */

async function e2e(t, { deposit, freeNet, inactive }) {
  const mock = await startMockNode();
  t.after(() => mock.close());
  mock.st.trx = 0n;
  if (freeNet !== undefined) mock.st.freeNetLimit = freeNet;
  if (inactive) mock.st.inactive = new Set([DEST]);
  const config = { sourceAddress: OWNER, destinationAddress: DEST, privateKey: '1'.repeat(64), tokenMode: 'trx', expirationSeconds: 60, dryRun: false, minSweepTokens: '1', quorumReads: 1, trxLowWarnSun: 0n, feeLimitSun: 1n, pollFastMs: 40, pollSlowMs: 100, pollLeadMs: 80, blockIntervalMs: 250, nodesPerTick: 1, probeEnabled: true, watchdogStallMs: 60000, energySafetyPercent: 150, defaultEnergyEstimate: 1, skipResourceCheck: false };
  const metrics = new Metrics();
  const pool = new NodePool({ nodes: [{ url: mock.url }], timeoutMs: 1000, rpsLimit: 100, logger, metrics });
  const adapter = createAdapter(config, pool, logger);
  await adapter.init();
  const oc = new ResourceOracle({ pool, adapter, config, logger });
  await oc.refreshAll(0n);
  const state = new StateStore({ dir: fs.mkdtempSync(path.join(os.tmpdir(), 'trx-e2e-')), logger });
  const watcher = new BlockWatcher({ pool, config, logger, metrics });
  const events = [];
  const sweeper = new Sweeper({ config, pool, adapter, state, watcher, notifier: { send: (k, d) => events.push({ kind: k, ...d }) }, logger, metrics, oracle: oc, signer: () => Buffer.alloc(65, 7) });
  sweeper.init();
  watcher.on('block', () => sweeper.onBlock());
  watcher.setProbe(sweeper.makeProbe());
  watcher.on('probe', (r) => sweeper.onProbe(r));
  watcher.start();
  t.after(() => watcher.stop());
  await sleep(500);
  mock.st.trx = deposit;
  const end = Date.now() + 8000;
  while (Date.now() < end && !events.some((e) => e.kind === 'sweep_confirmed')) await sleep(50);
  return { mock, events };
}

test('E2E TRX: deposit -> whole balance swept once -> confirmed', async (t) => {
  const { mock, events } = await e2e(t, { deposit: TRX(321) });
  assert.deepEqual(mock.st.broadcasts, [TRX(321)]);
  assert.ok(events.some((e) => e.kind === 'sweep_confirmed'));
});

test('E2E TRX: no bandwidth + inactive destination -> amount is balance minus (activation + bandwidth burn)', async (t) => {
  const { mock } = await e2e(t, { deposit: TRX(50), freeNet: 0, inactive: true });
  assert.deepEqual(mock.st.broadcasts, [TRX(50) - 1_360_000n]);
});

/* ---------- main.js in native mode ---------- */

test('SMOKE: the real main.js runs in TOKEN_MODE=trx and sweeps a TRX deposit', async (t) => {
  const mock = await startMockNode();
  t.after(() => mock.close());
  mock.st.trx = 0n;
  const port = await new Promise((res) => { const s = net.createServer(); s.listen(0, () => { const p = s.address().port; s.close(() => res(p)); }); });
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'trx-smoke-'));
  const env = { ...process.env, NODE_PATH: path.join(__dirname, 'stubs'), PRIVATE_KEY: '4'.repeat(64), DESTINATION_ADDRESS: DEST, TOKEN_MODE: 'trx', TRON_NODES: mock.url, PORT: String(port), DRY_RUN: 'false', POLL_FAST_MS: '40', POLL_LEAD_MS: '80', BLOCK_INTERVAL_MS: '250', REQUEST_TIMEOUT_MS: '1500', DATA_DIR: path.join(dir, 'd'), LOCK_DIR: path.join(dir, 'l'), ALLOW_ROOT: 'true' };
  delete env.TELEGRAM_BOT_TOKEN;
  const child = spawn(process.execPath, [path.join(__dirname, '..', 'src', 'main.js')], { env, cwd: path.join(__dirname, '..') });
  let out = '';
  child.stdout.on('data', (d) => (out += d));
  child.stderr.on('data', (d) => (out += d));
  t.after(() => child.kill('SIGKILL'));
  const exited = new Promise((res) => child.on('exit', (c) => res(c)));
  const until = async (c, ms, w) => { const end = Date.now() + ms; while (Date.now() < end) { if (c()) return; await sleep(50); } throw new Error(`timeout: ${w}\n${out}`); };
  await until(() => out.includes('bot is running'), 10000, 'start');
  assert.match(out, /native TRX mode/);
  mock.st.trx = TRX(77);
  await until(() => mock.st.broadcasts.length >= 1, 8000, 'sweep');
  await sleep(1200);
  assert.deepEqual(mock.st.broadcasts, [TRX(77)]);
  child.kill('SIGTERM');
  assert.equal(await Promise.race([exited, sleep(10000).then(() => 'hang')]), 0, out);
});

/* ---------- "only TRX" guarantee + panel ---------- */

test('E2E TRX: a wallet that ALSO holds a token only ever moves TRX (the token balance is never touched)', async (t) => {
  const mock = await startMockNode();
  t.after(() => mock.close());
  mock.st.trx = 0n;
  mock.st.token = 9_000_000n; // the wallet also holds 9 units of a TRC-10 token
  const config = { sourceAddress: OWNER, destinationAddress: DEST, privateKey: '1'.repeat(64), tokenMode: 'trx', expirationSeconds: 60, dryRun: false, minSweepTokens: '1', quorumReads: 1, trxLowWarnSun: 0n, feeLimitSun: 1n, pollFastMs: 40, pollSlowMs: 100, pollLeadMs: 80, blockIntervalMs: 250, nodesPerTick: 1, probeEnabled: true, watchdogStallMs: 60000, energySafetyPercent: 150, defaultEnergyEstimate: 1, skipResourceCheck: false };
  const metrics = new Metrics();
  const pool = new NodePool({ nodes: [{ url: mock.url }], timeoutMs: 1000, rpsLimit: 100, logger, metrics });
  const adapter = createAdapter(config, pool, logger);
  const oc = new ResourceOracle({ pool, adapter, config, logger });
  await oc.refreshAll(0n);
  const state = new StateStore({ dir: fs.mkdtempSync(path.join(os.tmpdir(), 'trx-only-')), logger });
  const watcher = new BlockWatcher({ pool, config, logger, metrics });
  const events = [];
  const sweeper = new Sweeper({ config, pool, adapter, state, watcher, notifier: { send: (k, d) => events.push({ kind: k, ...d }) }, logger, metrics, oracle: oc, signer: () => Buffer.alloc(65, 7) });
  sweeper.init();
  watcher.on('block', () => sweeper.onBlock());
  watcher.setProbe(sweeper.makeProbe());
  watcher.on('probe', (r) => sweeper.onProbe(r));
  watcher.start();
  t.after(() => watcher.stop());
  await sleep(1200); // token balance present, no TRX: nothing must be sent
  assert.equal(mock.st.broadcasts.length, 0);
  mock.st.trx = TRX(40);
  const end = Date.now() + 6000;
  while (Date.now() < end && mock.st.broadcasts.length === 0) await sleep(50);
  await sleep(1000);
  assert.deepEqual(mock.st.broadcasts, [TRX(40)]);
  assert.equal(mock.st.token, 9_000_000n, 'token balance untouched');
});

test('panel /resources in TRX mode shows the fee reserve and destination activation', async () => {
  const sent = [];
  const bot = { on() {}, sendMessage: async (c, t) => { sent.push(t); }, editMessageText: async () => {}, answerCallbackQuery: async () => {}, deleteMessage: async () => {}, stopPolling: async () => {} };
  const oc = oracle({ bandwidthAvailable: 0, destActivated: false });
  const ctx = () => ({
    sweeper: { lastBalances: { token: TRX(12), trx: TRX(12) } }, pool: { snapshot: () => [] }, watcher: { head: { number: 5, timestamp: 1 }, ageMs: 100 },
    state: { paused: false, data: { pending: [], finalizing: [], history: [], totals: { count: 0, failed: 0, amount: '0' } } },
    adapter: { mode: 'trx', symbol: 'TRX', decimals: 6 }, oracle: oc, genesis: '', runtime: { lagMs: 0 }
  });
  const n = new TelegramNotifier({ config: { telegram: { token: '1:AAAAAAAAAAAAAAAAAAAAAAAA', chatId: '1', password: 'pppppppp' }, sourceAddress: OWNER, destinationAddress: DEST, nodes: [] }, getContext: ctx, limiter: new TelegramRateLimiter(), logger, metrics: new Metrics(), botFactory: () => bot });
  await n.start();
  await n._onMessage({ chat: { id: 1 }, text: 'pppppppp', message_id: 1 });
  await n._onMessage({ chat: { id: 1 }, text: '/resources', message_id: 2 });
  assert.match(sent.at(-1), /1.36 TRX/);
  assert.match(sent.at(-1), /خیر/);
});
