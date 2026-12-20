'use strict';
/**
 * Resilient multi-node HTTP client for the TRON full-node API.
 *
 *  - per-request timeout (AbortController)
 *  - per-node circuit breaker with exponential back-off (never trips ALL nodes at once)
 *  - latency-ranked, HEDGED reads: ask the best node, and if it is slow/fails ask the next one
 *  - QUORUM reads with a grace window: use the lowest of N answers but never wait for a slow node
 *  - BROADCAST RACE: send to every node, continue the moment the FIRST one accepts
 *  - per-node request budget (token bucket) with priorities: polling can never starve the hot path
 *  - 429 handling: honours Retry-After and automatically lowers that node's request rate
 *  - capability flags per node (e.g. does it support /wallet/broadcasthex?) and manual fail-over
 */

class NodeError extends Error {
  constructor(message, { kind = 'unknown', status = 0, node = '' } = {}) {
    super(message);
    this.name = 'NodeError';
    this.kind = kind; // network | timeout | http | rate_limit | api | invalid | throttled
    this.status = status;
    this.node = node;
  }
}

const COUNTS_AS_NODE_FAILURE = new Set(['network', 'timeout', 'http']); // 429 only parks the node, it never trips the breaker
const PENALTY_MS = 60_000;

// TRON returns raw integers; JSON.parse silently rounds anything above 2^53 (~9e15). TRX and TRC-10 tokens have 6 decimals, so a
// balance above ~9 billion units would lose precision. Integer literals with 16+ digits are therefore turned into strings.
// The pattern first swallows whole JSON strings (so text such as "a, 1234567890123456789, b" is never touched) and only
// rewrites bare integer tokens: not preceded by a digit/dot, not followed by a fraction/exponent.
const LONG_INT = /"(?:[^"\\]|\\.)*"|(?<![\d.eE+-])(-?\d{16,})(?![\d.eE])/g;
function parseJsonSafe(text) {
  return JSON.parse(text.replace(LONG_INT, (m, num) => (num !== undefined ? `"${num}"` : m)));
}
const DAY_MS = 86_400_000;

function hostLabel(url) {
  try {
    return new URL(url).host; // URLs of some providers embed secrets in the path: never log them
  } catch (_) {
    return 'node';
  }
}

class NodePool {
  constructor({
    nodes,
    timeoutMs = 2500,
    hedgeDelayMs = 250,
    quorumGraceMs = 120,
    rpsLimit = 8,
    dailyQuota = 0, // requests per node per UTC day that background polling may use (0 = unlimited); the hot path is never blocked
    keepWarmMs = 3000,
    fetchImpl = globalThis.fetch,
    logger = null,
    metrics = null,
    now = () => Date.now(),
    breaker = { threshold: 3, baseMs: 2000, maxMs: 60000 }
  }) {
    if (!Array.isArray(nodes) || nodes.length === 0) throw new Error('NodePool needs at least one node');
    if (typeof fetchImpl !== 'function') throw new Error('fetch is not available (Node >= 18 required)');
    this.timeoutMs = timeoutMs;
    this.hedgeDelayMs = hedgeDelayMs;
    this.quorumGraceMs = quorumGraceMs;
    this.fetch = fetchImpl;
    this.logger = logger;
    this.metrics = metrics;
    this.now = now;
    this.breaker = breaker;
    this.dailyQuota = dailyQuota;
    this.keepWarmMs = keepWarmMs;
    const t = now();
    this.nodes = nodes.map((n) => ({
      url: n.url,
      label: hostLabel(n.url),
      apiKey: n.apiKey || '',
      failures: 0,
      tripCount: 0,
      openUntil: 0,
      penaltyUntil: 0,
      latency: null,
      ok: 0,
      err: 0,
      lastError: null,
      lastOkAt: 0,
      headNumber: 0,
      caps: {}, // { broadcast, solidity, constant, head } -> true | false | undefined(unknown)
      rpsMax: rpsLimit,
      rps: rpsLimit,
      tokens: rpsLimit,
      refillAt: t,
      last429At: 0,
      throttled: 0,
      used: 0, // requests sent today (UTC)
      usedDay: Math.floor(t / DAY_MS)
    }));
  }

  /* ---------- daily quota governor (free RPC plans) ---------- */

  _rollDay(node) {
    const day = Math.floor(this.now() / DAY_MS);
    if (node.usedDay !== day) {
      node.usedDay = day;
      node.used = 0;
    }
  }

  /**
   * Polling may spend at most a straight-line share of the node's daily quota (+4% burst), so the budget lasts the whole
   * day instead of being gone by the afternoon. Only LOW priority calls are subject to this: the hot path never is.
   */
  _withinQuota(node) {
    if (!this.dailyQuota) return true;
    this._rollDay(node);
    if (node.used >= this.dailyQuota * 0.97) return false;
    const elapsed = (this.now() % DAY_MS) / DAY_MS;
    return node.used <= this.dailyQuota * (elapsed + 0.04);
  }

  /* ---------- request budget (token bucket) ---------- */

  _refill(node) {
    const t = this.now();
    const dt = Math.max(0, (t - node.refillAt) / 1000);
    node.refillAt = t;
    // after a 429 the node's rate is cut; it recovers slowly (0.05 rps per second) once calm
    if (node.rps < node.rpsMax && t - node.last429At > 15_000) node.rps = Math.min(node.rpsMax, node.rps + dt * 0.05);
    node.tokens = Math.min(node.rps, node.tokens + dt * node.rps);
  }

  /* ---------- ranking ---------- */

  /**
   * priority 'high' (hot path: balance, broadcast, status) is NEVER throttled.
   * priority 'low' (polling, background refresh) needs >30% of the node's budget to be left.
   */
  _ranked({ priority = 'high', capability = null, minHead = 0 } = {}) {
    const t = this.now();
    const capable = this.nodes.filter((n) => !capability || n.caps[capability] !== false);
    let pool = capable.filter((n) => n.openUntil <= t);
    if (pool.length === 0) pool = capable.length ? capable : [...this.nodes]; // all breakers open: still try (never go dark)
    if (priority === 'low') {
      const withTokens = pool.filter((n) => { this._refill(n); return n.tokens >= n.rps * 0.3; });
      // Quota is a SOFT governor: it only de-prioritizes a node (via score, below) so polling spreads out and a free
      // key isn't burned by noon. It must NEVER remove the last usable node -- detection must never go dark because
      // of a quota estimate. Only once a node is truly spending WAY past its day's share (not just near it) is it
      // dropped, and only while at least one other node is still healthy.
      const overBudget = (n) => this.dailyQuota && n.used > this.dailyQuota * 1.3;
      const safe = withTokens.filter((n) => !overBudget(n));
      pool = safe.length ? safe : withTokens;
      if (pool.length === 0) {
        for (const n of this.nodes) n.throttled++;
        this.metrics?.inc('rpc_throttled');
        throw new NodeError('request budget exhausted, skipping low-priority call', { kind: 'throttled' });
      }
    }
    // nodes that have not reached the block we care about are ranked last (their state would be stale)
    // with a daily quota, nodes that have used more of it rank lower: polling spreads over all providers instead of burning one
    const load = (n) => (this.dailyQuota ? Math.min(1, n.used / this.dailyQuota) * 300 : 0);
    const score = (n) => (n.latency ?? 400) + load(n) + (n.penaltyUntil > t ? 1e6 : 0) + (minHead && n.headNumber < minHead ? 5000 : 0);
    return [...pool].sort((a, b) => score(a) - score(b));
  }

  /* ---------- single call ---------- */

  callNode(node, path, body, timeoutMs = this.timeoutMs) {
    return this._call(node, path, body, timeoutMs);
  }

  async _call(node, path, body, timeoutMs = this.timeoutMs) {
    const started = this.now();
    this._refill(node);
    this._rollDay(node);
    node.used++;
    node.tokens -= 1; // may go negative for hot-path calls: that is intended (they are never blocked)
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), timeoutMs);
    try {
      const headers = { 'Content-Type': 'application/json', Accept: 'application/json' };
      if (node.apiKey) headers['TRON-PRO-API-KEY'] = node.apiKey;
      let res;
      try {
        res = await this.fetch(node.url + path, { method: 'POST', headers, body: JSON.stringify(body ?? {}), signal: ctrl.signal });
      } catch (e) {
        const kind = ctrl.signal.aborted ? 'timeout' : 'network';
        throw new NodeError(kind === 'timeout' ? `timeout after ${timeoutMs}ms` : `network error: ${String(e.message).slice(0, 120)}`, {
          kind,
          node: node.label
        });
      }
      if (res.status === 429) {
        const ra = Number(res.headers?.get?.('retry-after'));
        const wait = Number.isFinite(ra) && ra > 0 ? Math.min(ra * 1000, 10000) : 1500;
        node.openUntil = Math.max(node.openUntil, this.now() + wait);
        node.last429At = this.now();
        node.rps = Math.max(1, node.rps * 0.7); // adapt: ask this node for less
        node.tokens = Math.min(node.tokens, 0);
        this.metrics?.inc('rpc_429');
        throw new NodeError('rate limited (429)', { kind: 'rate_limit', status: 429, node: node.label });
      }
      if (!res.ok) throw new NodeError(`HTTP ${res.status}`, { kind: 'http', status: res.status, node: node.label });
      let data;
      try {
        data = typeof res.text === 'function' ? parseJsonSafe(await res.text()) : await res.json();
      } catch (_) {
        throw new NodeError('invalid JSON response', { kind: 'http', status: res.status, node: node.label });
      }
      if (data === null || typeof data !== 'object') throw new NodeError('unexpected response type', { kind: 'http', node: node.label });
      this._markOk(node, this.now() - started);
      if (typeof data.Error === 'string') throw new NodeError(data.Error, { kind: 'api', node: node.label });
      return data;
    } catch (e) {
      if (e instanceof NodeError) {
        if (COUNTS_AS_NODE_FAILURE.has(e.kind)) this._markFail(node, e);
        else node.lastError = e.message;
      } else {
        this._markFail(node, e);
      }
      throw e;
    } finally {
      clearTimeout(timer);
    }
  }

  _markOk(node, ms) {
    node.ok++;
    node.failures = 0;
    node.tripCount = 0;
    node.openUntil = 0;
    node.lastOkAt = this.now();
    node.latency = node.latency === null ? ms : node.latency * 0.7 + ms * 0.3;
    this.metrics?.observe('rpc_latency_ms', ms);
  }

  _markFail(node, err) {
    node.err++;
    node.failures++;
    node.lastError = err.message;
    this.metrics?.inc('rpc_errors');
    if (node.failures >= this.breaker.threshold) {
      node.tripCount++;
      const backoff = Math.min(this.breaker.baseMs * 2 ** (node.tripCount - 1), this.breaker.maxMs);
      node.openUntil = this.now() + backoff;
      node.failures = 0;
      this.logger?.warn(`node circuit OPEN for ${backoff}ms`, { node: node.label, reason: err.message });
    }
  }

  /* ---------- hedged read: first valid answer wins ---------- */

  race(path, body, { validate = null, timeoutMs = this.timeoutMs, hedgeMs = this.hedgeDelayMs, priority = 'high', capability = null, minHead = 0 } = {}) {
    return new Promise((resolve, reject) => {
      let candidates;
      try {
        candidates = this._ranked({ priority, capability, minHead });
      } catch (e) {
        reject(e);
        return;
      }
      let launched = 0;
      let finished = 0;
      let settled = false;
      let timer = null;
      const errors = [];

      const launchNext = () => {
        if (settled || launched >= candidates.length) return;
        if (timer) clearTimeout(timer);
        const node = candidates[launched++];
        if (launched < candidates.length) timer = setTimeout(launchNext, hedgeMs);
        this._call(node, path, body, timeoutMs)
          .then((data) => {
            if (validate && !validate(data)) throw new NodeError('response failed validation', { kind: 'invalid', node: node.label });
            if (settled) return;
            settled = true;
            if (timer) clearTimeout(timer);
            if (launched > 1) this.metrics?.inc('rpc_hedged_wins');
            resolve({ data, node: node.label, url: node.url });
          })
          .catch((err) => {
            errors.push(err);
            finished++;
            if (settled) return;
            if (finished >= candidates.length) {
              settled = true;
              if (timer) clearTimeout(timer);
              reject(this._aggregate(path, errors));
            } else {
              launchNext();
            }
          });
      };
      launchNext();
    });
  }

  /* ---------- parallel read: every answer (used by watcher & health) ---------- */

  async readMany(path, body, n, { validate = null, timeoutMs = this.timeoutMs, priority = 'high', minHead = 0 } = {}) {
    const targets = this._ranked({ priority, minHead }).slice(0, Math.max(1, n));
    const settled = await Promise.allSettled(
      targets.map(async (node) => {
        const data = await this._call(node, path, body, timeoutMs);
        if (validate && !validate(data)) throw new NodeError('response failed validation', { kind: 'invalid', node: node.label });
        return { data, node: node.label, url: node.url };
      })
    );
    return {
      ok: settled.filter((s) => s.status === 'fulfilled').map((s) => s.value),
      errors: settled.filter((s) => s.status === 'rejected').map((s) => s.reason)
    };
  }

  /* ---------- quorum read with grace: never wait for the slow node ---------- */

  /**
   * Asks the n best nodes in parallel. Resolves when all answered, OR `graceMs` after the FIRST answer
   * (whichever is first), OR when every node has failed. The caller takes the lowest value of what arrived.
   */
  readQuorum(path, body, n, { validate = null, timeoutMs = this.timeoutMs, graceMs = this.quorumGraceMs, priority = 'high', minHead = 0 } = {}) {
    return new Promise((resolve, reject) => {
      let targets;
      try {
        targets = this._ranked({ priority, minHead }).slice(0, Math.max(1, n));
      } catch (e) {
        reject(e);
        return;
      }
      const ok = [];
      const errors = [];
      let done = 0;
      let resolved = false;
      let graceTimer = null;
      const finish = () => {
        if (resolved) return;
        resolved = true;
        if (graceTimer) clearTimeout(graceTimer);
        resolve({ ok, errors, partial: ok.length < targets.length });
      };
      for (const node of targets) {
        this._call(node, path, body, timeoutMs)
          .then((data) => {
            if (validate && !validate(data)) throw new NodeError('response failed validation', { kind: 'invalid', node: node.label });
            ok.push({ data, node: node.label, url: node.url });
            if (ok.length === 1 && targets.length > 1 && !resolved) graceTimer = setTimeout(finish, graceMs);
          })
          .catch((e) => errors.push(e))
          .finally(() => {
            done++;
            if (done >= targets.length) finish();
          });
      }
    });
  }

  /* ---------- fan-out to every node ---------- */

  _fanoutTargets(capability) {
    const t = capability ? this.nodes.filter((n) => n.caps[capability] !== false) : this.nodes;
    return t.length > 0 ? t : this.nodes;
  }

  async all(path, body, { timeoutMs = this.timeoutMs, capability = null } = {}) {
    const targets = this._fanoutTargets(capability);
    const settled = await Promise.allSettled(targets.map((node) => this._call(node, path, body, timeoutMs)));
    return settled.map((s, i) =>
      s.status === 'fulfilled'
        ? { node: targets[i].label, ok: true, data: s.value }
        : { node: targets[i].label, ok: false, error: s.reason }
    );
  }

  /**
   * Broadcast to every capable node at once. `first` resolves the INSTANT one node accepts
   * ({early:true,item}), or after all answered if none did ({early:false,results}). `all` always resolves
   * with every node's answer so the caller can log/measure in the background.
   */
  broadcastRace(path, body, isAccepted, { timeoutMs = this.timeoutMs, capability = 'broadcast' } = {}) {
    const targets = this._fanoutTargets(capability);
    const results = [];
    let early;
    const first = new Promise((res) => {
      early = res;
    });
    const all = Promise.all(
      targets.map(async (node) => {
        let item;
        try {
          item = { node: node.label, ok: true, data: await this._call(node, path, body, timeoutMs) };
        } catch (e) {
          item = { node: node.label, ok: false, error: e };
        }
        results.push(item);
        if (isAccepted(item)) early({ early: true, item });
        return item;
      })
    ).then(() => {
      early({ early: false, results });
      return results;
    });
    return { first, all };
  }

  /* ---------- operations ---------- */

  headOf(url) {
    return this.nodes.find((x) => x.url === url)?.headNumber || 0;
  }

  /** Forget failures recorded while probing (e.g. a 404 for an optional endpoint must not trip the breaker). */
  clearFailures(url) {
    const n = this.nodes.find((x) => x.url === url);
    if (n) {
      n.failures = 0;
      n.tripCount = 0;
      n.openUntil = 0;
    }
  }

  /**
   * Keeps every connection warm (TLS handshake already done) and every node's latency/head fresh, so a fail-over or a
   * broadcast to a rarely used node never pays a cold-connection penalty. Respects the request budget.
   */
  startKeepWarm({ intervalMs = this.keepWarmMs, onHead = null } = {}) {
    this.stopKeepWarm();
    this._warm = setInterval(() => {
      const t = this.now();
      for (const n of this.nodes) {
        if (n.openUntil > t && n.openUntil - t > intervalMs) continue; // let breakers cool down, but probe when about to reopen
        if (n.caps.head === false) continue;
        if (t - n.lastOkAt < intervalMs - 200) continue; // used recently, already warm
        this._refill(n);
        if (n.tokens < n.rps * 0.5 || !this._withinQuota(n)) continue;
        this._call(n, '/wallet/getblock', { detail: false })
          .then((d) => onHead && onHead(n, d))
          .catch(() => {});
      }
    }, intervalMs);
    this._warm.unref?.();
  }

  stopKeepWarm() {
    if (this._warm) clearInterval(this._warm);
    this._warm = null;
  }

  setCaps(url, caps) {
    const n = this.nodes.find((x) => x.url === url);
    if (n) Object.assign(n.caps, caps);
  }

  /** Manual fail-over: demote the current best node for a minute. */
  forceFailover() {
    const before = this._ranked({ priority: 'high' })[0];
    before.penaltyUntil = this.now() + PENALTY_MS;
    const after = this._ranked({ priority: 'high' })[0];
    return { from: before.label, to: after.label, switched: before !== after };
  }

  _aggregate(path, errors) {
    const summary = errors.map((e) => `${e.node || '?'}: ${e.message}`).join('; ');
    const allThrottled = errors.length > 0 && errors.every((e) => e.kind === 'throttled');
    const err = new NodeError(`all nodes failed for ${path} (${summary})`, { kind: allThrottled ? 'throttled' : 'network' });
    err.errors = errors;
    return err;
  }

  resetBreakers() {
    for (const n of this.nodes) {
      n.openUntil = 0;
      n.failures = 0;
      n.tripCount = 0;
      n.penaltyUntil = 0;
    }
  }

  snapshot() {
    const t = this.now();
    return this.nodes.map((n) => ({
      label: n.label,
      state: n.openUntil > t ? 'open' : 'closed',
      penalized: n.penaltyUntil > t,
      latencyMs: n.latency === null ? null : Math.round(n.latency),
      ok: n.ok,
      errors: n.err,
      headNumber: n.headNumber,
      rps: Math.round(n.rps * 10) / 10,
      usedToday: n.used,
      quota: this.dailyQuota || null,
      caps: { ...n.caps },
      lastError: n.lastError,
      lastOkAgoMs: n.lastOkAt ? t - n.lastOkAt : null
    }));
  }
}

module.exports = { NodePool, NodeError, parseJsonSafe };
