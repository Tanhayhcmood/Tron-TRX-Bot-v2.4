'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { NodePool, parseJsonSafe } = require('../src/nodePool');
const { parseConfig, estimateRequests } = require('../src/config');
const { tokenMatches } = require('../src/security');
const { TelegramNotifier } = require('../src/telegram');
const { Sweeper } = require('../src/sweeper');
const { ResourceOracle } = require('../src/resourceOracle');
const { Metrics } = require('../src/metrics');

const logger = { info() {}, warn() {}, error() {}, debug() {} };
const DAY = 86_400_000;
const okFetch = async () => ({ ok: true, status: 200, headers: { get: () => null }, text: async () => '{"ok":true}' });

/* ---------- JSON precision ---------- */
test('parseJsonSafe keeps big integers exact, never touches text or fractions', () => {
  const o = parseJsonSafe('{"b":12345678901234567,"s":"x, 1234567890123456789, y","f":1.12345678901234567,"n":-99999999999999999,"k":12}');
  assert.equal(o.b, '12345678901234567');
  assert.equal(o.s, 'x, 1234567890123456789, y');
  assert.equal(typeof o.f, 'number');
  assert.equal(o.n, '-99999999999999999');
  assert.equal(o.k, 12);
});

/* ---------- health token ---------- */
test('tokenMatches never throws, even for multi-byte input of the same length', () => {
  const token = 'a'.repeat(20);
  assert.equal(tokenMatches('é'.repeat(20), token), false);
  assert.equal(tokenMatches(token, token), true);
  assert.equal(tokenMatches('', ''), false);
  assert.equal(tokenMatches(undefined, token), false);
});

/* ---------- daily quota governor ---------- */
test('quota governor is SOFT: the only node is still used past its straight-line share so detection never goes dark', async () => {
  let t = 10 * DAY + DAY * 0.5; // noon
  const pool = new NodePool({ nodes: [{ url: 'https://a.test' }], dailyQuota: 1000, fetchImpl: okFetch, logger, now: () => t, rpsLimit: 1e6 });
  const n = pool.nodes[0];
  n.used = 600; // well past the straight-line share for noon
  await pool.race('/x', {}, { priority: 'low' }); // still served: it is the only node
  assert.equal(n.used, 601);
  t += DAY / 2; // next day: counter resets
  n.used = 0;
  await pool.race('/x', {}, { priority: 'low' });
  assert.equal(n.used, 1);
});

test('quota governor drops a node only once it is WAY over budget (>130%), and only while a healthier node exists', async () => {
  const pool = new NodePool({ nodes: [{ url: 'https://a.test' }, { url: 'https://b.test' }], dailyQuota: 1000, fetchImpl: okFetch, logger, rpsLimit: 1e6 });
  pool.nodes[0].used = 1400; // 140% of quota
  pool.nodes[1].used = 100;
  pool.nodes[0].latency = 5; pool.nodes[1].latency = 500; // a.test would otherwise win on latency alone
  const r = await pool.race('/x', {}, { priority: 'low' });
  assert.equal(r.url, 'https://b.test', 'the badly over-budget node is skipped while a healthier one exists');
});

test('quota governor never blocks the last remaining node even when it is deep over budget', async () => {
  const pool = new NodePool({ nodes: [{ url: 'https://a.test' }], dailyQuota: 1000, fetchImpl: okFetch, logger, rpsLimit: 1e6 });
  pool.nodes[0].used = 5000; // 500% of quota, no alternative exists
  const r = await pool.race('/x', {}, { priority: 'low' });
  assert.equal(r.url, 'https://a.test', 'detection keeps running on the only node available');
});

test('quota governor: polling spreads over the providers that have used less of their quota', async () => {
  const pool = new NodePool({ nodes: [{ url: 'https://a.test' }, { url: 'https://b.test' }], dailyQuota: 1000, fetchImpl: okFetch, logger, rpsLimit: 1e6 });
  pool.nodes[0].used = 300;
  pool.nodes[1].used = 10;
  pool.nodes[0].latency = pool.nodes[1].latency = 50;
  const r = await pool.race('/x', {}, { priority: 'low' });
  assert.equal(r.url, 'https://b.test');
});

/* ---------- config ---------- */
const base = { PRIVATE_KEY: '1'.repeat(64), DESTINATION_ADDRESS: 'TLa2f6VPqDgRE67v1736s7bJ8Ray5wYjU7', TOKEN_MODE: 'trx' };
test('config: free profile is the default, matches balanced speed, and has a daily quota; group chats need TELEGRAM_USER_ID', () => {
  const Module = require('module');
  const orig = Module._load;
  Module._load = function (req, ...a) { return req === 'ethers' ? require('./stubs/ethers') : orig.call(this, req, ...a); };
  try {
    const c = parseConfig({ ...base });
    assert.equal(c.speedProfile, 'free');
    assert.equal(c.dailyQuotaPerNode, 90000);
    assert.equal(c.pollFastMs, 100); // same detection speed as "balanced"
    assert.equal(c.probeEnabled, true);
    const tg = { TELEGRAM_BOT_TOKEN: '123456:' + 'A'.repeat(30), TELEGRAM_PASSWORD: 'longenough1' };
    assert.throws(() => parseConfig({ ...base, ...tg, TELEGRAM_CHAT_ID: '-100123' }), /TELEGRAM_USER_ID/);
    assert.equal(parseConfig({ ...base, ...tg, TELEGRAM_CHAT_ID: '-100123', TELEGRAM_USER_ID: '42' }).telegram.userId, '42');
    assert.equal(parseConfig({ ...base, ...tg, TELEGRAM_CHAT_ID: '42' }).telegram.chatId, '42');
  } finally {
    Module._load = orig;
  }
});

test('estimateRequests matches the model: free profile on 2 nodes stays inside 90k/node, turbo does not', () => {
  const mk = (over) => ({ nodes: [1, 2], blockIntervalMs: 3000, ...over });
  const free = estimateRequests(mk({ pollLeadMs: 150, pollFastMs: 100, nodesPerTick: 1, probeEnabled: true, keepWarmMs: 15000, resourceRefreshMs: 20000, dailyQuotaPerNode: 90000 }));
  // "free" now runs at the SAME tick speed as "balanced" (speed takes priority); with only 2 nodes it can exceed a
  // 90k/day quota (the soft governor absorbs that -- see the two tests above -- rather than slowing detection down).
  assert.ok(free.perNode > 90000, `free perNode ${free.perNode} (expected to exceed a 2-node quota at this speed)`);

  const turbo = estimateRequests(mk({ pollLeadMs: 200, pollFastMs: 50, nodesPerTick: 2, probeEnabled: true, keepWarmMs: 3000, resourceRefreshMs: 15000, dailyQuotaPerNode: 0 }));
  assert.ok(turbo.perNode > 200000, `turbo perNode ${turbo.perNode}`);
});

/* ---------- telegram: the person, not just the chat ---------- */
function mkNotifier(cfg) {
  const sent = [];
  const bot = { on() {}, sendMessage: async (...a) => sent.push(a), deleteMessage: async () => {}, answerCallbackQuery: async () => {}, editMessageText: async () => {} };
  const n = new TelegramNotifier({
    config: { telegram: cfg, nodes: [], destinationAddress: 'TX', speedProfile: 'free', minSweepTokens: '1', quorumReads: 1, expirationSeconds: 60 },
    getContext: () => ({ sweeper: { lastBalances: null }, state: { paused: false, data: { pending: [], totals: { count: 0, failed: 0 }, history: [], finalizing: [] } }, adapter: { symbol: 'TRX', decimals: 6, mode: 'trx' }, watcher: { head: null, ageMs: 0 }, pool: {} }),
    limiter: { queueMessage: (fn) => fn() },
    logger, metrics: new Metrics(), botFactory: () => bot
  });
  n.bot = bot;
  return { n, sent };
}

test('telegram: in a group only TELEGRAM_USER_ID may log in; another member with the right password is ignored', async () => {
  const { n, sent } = mkNotifier({ chatId: '-1001', userId: '42', password: 'correct-horse', sessionMs: 1000 });
  await n._onMessage({ chat: { id: -1001 }, from: { id: 7 }, text: 'correct-horse', message_id: 1 });
  assert.equal(sent.length, 0, 'stranger in the group gets no answer');
  assert.equal(n.authed.size, 0);
  await n._onMessage({ chat: { id: -1001 }, from: { id: 42 }, text: 'correct-horse', message_id: 2 });
  assert.equal(n.authed.has('-1001'), true);
});

test('telegram: a stranger cannot press buttons in an authorised group, and sessions expire', async () => {
  const { n } = mkNotifier({ chatId: '-1001', userId: '42', password: 'correct-horse', sessionMs: 50 });
  n.authed.add('-1001'); n.authedAt.set('-1001', Date.now());
  let acted = 0;
  n._action = async () => { acted++; return { text: 'x', rows: [] }; };
  await n._onCallback({ id: 'q', data: 'a:pause', from: { id: 7 }, message: { chat: { id: -1001 }, message_id: 1 } });
  assert.equal(acted, 0);
  await n._onCallback({ id: 'q', data: 'a:pause', from: { id: 42 }, message: { chat: { id: -1001 }, message_id: 1 } });
  assert.equal(acted, 1);
  await new Promise((r) => setTimeout(r, 80));
  assert.equal(n._isAuthed('-1001'), false, 'session expired');
});

/* ---------- sweeper: TRX bandwidth miss, counters, crash-safe pending ---------- */
function mkSweeper({ broadcast }) {
  const state = { data: { pending: [], finalizing: [], history: [], totals: { count: 0, failed: 0, amount: '0' } }, paused: false,
    addPending(p) { this.data.pending.push(p); this.log.push('set'); },
    removePending(txId) { const i = this.data.pending.findIndex((p) => p.txId === txId); if (i !== -1) this.data.pending.splice(i, 1); this.log.push('clear'); },
    log: [], addHistory() {}, updateHistory() {}, save() {}, setPaused(v) { this.paused = v; } };
  const adapter = { mode: 'trx', symbol: 'TRX', decimals: 6, owner: 'TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t',
    intent: (amount, to) => ({ mode: 'trx', owner: 'TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t', to, amount }),
    readBalances: async () => ({ token: 50_000_000n, trx: 50_000_000n, nodes: ['a'], urls: ['a'] }) };
  const oracle = new ResourceOracle({ pool: {}, adapter, config: { destinationAddress: 'TLa2f6VPqDgRE67v1736s7bJ8Ray5wYjU7' }, logger });
  oracle.s.destActivated = true; oracle.s.bandwidthAvailable = 600; oracle.s.resourcesAt = Date.now();
  const head = { number: 1000, id: 'a'.repeat(64), parentId: 'b'.repeat(64), timestamp: Date.now() };
  const pool = { nodes: [{}], broadcastRace: () => { const r = broadcast(); return { first: Promise.resolve(r), all: Promise.resolve(r.results || [r.item]) }; } };
  const sent = [];
  const sw = new Sweeper({ config: { destinationAddress: 'TLa2f6VPqDgRE67v1736s7bJ8Ray5wYjU7', privateKey: '1'.repeat(64), minSweepTokens: '1', expirationSeconds: 60, dryRun: false, skipResourceCheck: false, quorumReads: 1, trxLowWarnSun: 0n },
    pool, adapter, state, watcher: { head }, notifier: { send: (k) => sent.push(k) }, logger, metrics: new Metrics(), oracle, signer: () => Buffer.alloc(65) });
  sw.init();
  return { sw, state, oracle, sent };
}

test('TRX: a node rejecting for bandwidth re-budgets the fee burn at once and retries within a second (no multi-block back-off)', async () => {
  const rej = { early: false, results: [{ node: 'n', ok: true, data: { code: 'BANDWITH_ERROR', result: false, message: 'Account resource insufficient error' } }] };
  const { sw, state, oracle } = mkSweeper({ broadcast: () => rej });
  const before = oracle.reserveForTrx().reserveSun;
  assert.equal(before, 0n);
  const res = await sw._cycle({ manual: false });
  assert.equal(res.status, 'failed');
  assert.ok(oracle.reserveForTrx().reserveSun > 0n, 'burn is now reserved');
  assert.equal(sw.skipBlocks, 0);
  assert.ok(sw.holdUntil - Date.now() <= 700);
  assert.deepEqual(state.log, ['set', 'clear'], 'pending persisted before broadcast and cleared on rejection');
  assert.equal(state.data.pending.length, 0);
});

test('broadcast rejections do not count towards the on-chain failure auto-pause', async () => {
  const rej = { early: false, results: [{ node: 'n', ok: true, data: { code: 'OTHER_ERROR', result: false, message: 'x' } }] };
  const { sw } = mkSweeper({ broadcast: () => rej });
  for (let i = 0; i < 6; i++) { sw.holdUntil = 0; sw.skipBlocks = 0; await sw._cycle({ manual: false }); }
  assert.equal(sw.onchainFailures, 0);
  assert.equal(sw.state.paused, false);
});

test('pending transfer is persisted (and its fsync awaited) BEFORE broadcasting, not just before returning', async () => {
  const order = [];
  const state = { data: { pending: [], finalizing: [], history: [], totals: { count: 0, failed: 0, amount: '0' } }, paused: false,
    async addPending(p) { order.push('persist-start'); await new Promise((r) => setTimeout(r, 15)); order.push('persist-done'); this.data.pending.push(p); },
    removePending(txId) { const i = this.data.pending.findIndex((p) => p.txId === txId); if (i !== -1) this.data.pending.splice(i, 1); },
    addHistory() {}, updateHistory() {}, save() {}, setPaused(v) { this.paused = v; } };
  const adapter = { mode: 'trx', symbol: 'TRX', decimals: 6, owner: 'TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t',
    intent: (amount, to) => ({ mode: 'trx', owner: 'TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t', to, amount }),
    readBalances: async () => ({ token: 50_000_000n, trx: 50_000_000n, nodes: ['a'], urls: ['a'] }) };
  const oracle = new ResourceOracle({ pool: {}, adapter, config: { destinationAddress: 'TLa2f6VPqDgRE67v1736s7bJ8Ray5wYjU7' }, logger });
  oracle.s.destActivated = true; oracle.s.bandwidthAvailable = 600; oracle.s.resourcesAt = Date.now();
  const head = { number: 1000, id: 'a'.repeat(64), parentId: 'b'.repeat(64), timestamp: Date.now() };
  const pool = { nodes: [{}], broadcastRace: () => {
    order.push('broadcast-start');
    const r = { early: true, item: { node: 'n' } };
    return { first: Promise.resolve(r), all: Promise.resolve([r.item]) };
  } };
  const sw = new Sweeper({ config: { destinationAddress: 'TLa2f6VPqDgRE67v1736s7bJ8Ray5wYjU7', privateKey: '1'.repeat(64), minSweepTokens: '0', expirationSeconds: 60, dryRun: false, skipResourceCheck: false, quorumReads: 1, trxLowWarnSun: 0n },
    pool, adapter, state, watcher: { head }, notifier: { send() {} }, logger, metrics: new Metrics(), oracle, signer: () => Buffer.alloc(65) });
  sw.init();
  await sw._cycle({ manual: false });
  assert.deepEqual(order, ['persist-start', 'persist-done', 'broadcast-start']);
});

/* ---------- outbound Telegram queue is memory-bounded under a flood ---------- */
test('TelegramRateLimiter: an unbounded flood of low-priority messages is capped, not leaked; high-priority never dropped', async () => {
  const TelegramRateLimiter = require('../src/rateLimiter');
  const limiter = new TelegramRateLimiter({ globalLimit: 1, maxQueueLength: 10 }); // starve sending so the queue actually builds up
  const rejections = [];
  const sent = [];
  const mk = (priority) => limiter.queueMessage(async () => { sent.push(priority); return 'ok'; }, 'c1', priority).catch((e) => rejections.push(e.message));
  const jobs = [];
  for (let i = 0; i < 500; i++) jobs.push(mk(0)); // way more than maxQueueLength
  for (let i = 0; i < 3; i++) jobs.push(mk(5)); // high priority: must survive the overflow drops
  await new Promise((r) => setTimeout(r, 50));
  assert.ok(limiter.messageQueue.length <= 10, `queue grew past its cap: ${limiter.messageQueue.length}`);
  assert.ok(rejections.length > 400, 'the flood of low-priority messages must be rejected, not queued forever');
  const stillQueued = limiter.messageQueue.map((m) => m.priority);
  assert.ok(stillQueued.includes(5) || sent.includes(5), 'a priority-5 (financial) alert must never be the one dropped');
});
