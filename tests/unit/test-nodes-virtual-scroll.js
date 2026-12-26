/* Nodes page: virtual scrolling + parallel page fetching.
 *
 * Before: the Nodes table built one <tr> per node (8,952 on a real mesh) in a
 * single innerHTML assignment (~2.7 s frozen page) and fetchAllNodes() walked
 * /api/nodes one page at a time (18 dependent round trips).
 *
 * After: only the rows near the viewport exist (top/bottom spacer rows stand in
 * for the rest), and pages 2..N are requested concurrently using the first
 * page's `total` as a HINT only (has_more / an empty page still end the load).
 */
'use strict';
const vm = require('vm');
const fs = require('fs');
const path = require('path');
const assert = require('assert');
const ROOT = path.resolve(__dirname, '..', '..');

let passed = 0, failed = 0;
const pending = [];
function test(name, fn) {
  pending.push(Promise.resolve().then(fn)
    .then(() => { passed++; console.log('  ✅ ' + name); })
    .catch(e => { failed++; console.log('  ❌ ' + name + ': ' + e.message); }));
}

function baseCtx() {
  const ctx = {
    window: { addEventListener() {}, dispatchEvent() {}, innerHeight: 800 },
    document: {
      readyState: 'complete', hidden: false,
      createElement: () => ({ style: {}, classList: { add() {}, remove() {}, toggle() {}, contains() { return false; } }, appendChild() {}, addEventListener() {} }),
      head: { appendChild() {} }, getElementById: () => null, addEventListener() {}, removeEventListener() {},
      querySelectorAll: () => [], querySelector: () => null, activeElement: null,
    },
    console, Date, Infinity, Math, Array, Object, String, Number, JSON, RegExp, Error, TypeError,
    parseInt, parseFloat, isNaN, isFinite, encodeURIComponent, decodeURIComponent,
    setTimeout, clearTimeout, setInterval: () => 0, clearInterval: () => {},
    Promise, Map, Set, URLSearchParams,
    fetch: () => Promise.resolve({ json: () => Promise.resolve({}) }),
    performance: { now: () => Date.now() },
    localStorage: (() => { const s = {}; return { getItem: k => (k in s ? s[k] : null), setItem: (k, v) => { s[k] = String(v); }, removeItem: k => { delete s[k]; } }; })(),
    location: { hash: '' }, CustomEvent: class CustomEvent {},
  };
  vm.createContext(ctx);
  return ctx;
}

function loadFetchAllNodes(ctx) {
  const src = fs.readFileSync(path.join(ROOT, 'public/app.js'), 'utf8');
  const start = src.indexOf('async function fetchAllNodes(');
  const end = src.indexOf('\n}\n', start);
  vm.runInContext(src.slice(start, end + 3), ctx);
}

// ---- parallel paging --------------------------------------------------------
function pagingEnv(n, { hintTotal, hasMore = true, failOffset = -1, delay = 5 } = {}) {
  const ctx = baseCtx();
  const fixture = Array.from({ length: n }, (_, i) => ({ public_key: 'k' + String(i).padStart(6, '0'), name: 'n' + i }));
  const calls = [];
  let inflight = 0, maxInflight = 0;
  ctx.api = async function (url) {
    const q = new URLSearchParams(url.split('?')[1]);
    const offset = +q.get('offset');
    calls.push(offset);
    inflight++; maxInflight = Math.max(maxInflight, inflight);
    // later pages answer FIRST, to prove results are assembled in offset order
    await new Promise(r => setTimeout(r, Math.max(1, delay - offset / 500)));
    inflight--;
    if (offset === failOffset) throw new Error('boom');
    const page = fixture.slice(offset, offset + 500);
    const body = { nodes: page, total: hintTotal === undefined ? n : hintTotal, counts: { repeaters: n } };
    if (hasMore !== null) body.has_more = offset + page.length < n;
    return body;
  };
  loadFetchAllNodes(ctx);
  return { ctx, calls, fixture, stats: () => ({ maxInflight }) };
}

test('pages 2..N are requested concurrently, bounded by concurrency', async () => {
  const e = pagingEnv(4200);
  const r = await e.ctx.fetchAllNodes('', { concurrency: 3 });
  assert.strictEqual(r.nodes.length, 4200);
  assert.strictEqual(e.calls.length, 9, 'exactly one request per page, no probe: ' + e.calls.length);
  assert.strictEqual(e.calls[0], 0, 'page 1 goes first, alone');
  assert.strictEqual(e.stats().maxInflight, 3);
});

test('result keeps offset order even when later pages arrive first', async () => {
  const e = pagingEnv(2600);
  const r = await e.ctx.fetchAllNodes('');
  assert.deepStrictEqual(r.nodes.map(n => n.public_key), e.fixture.map(n => n.public_key));
});

test('an overstated total: has_more:false ends the load and later pages are discarded', async () => {
  const e = pagingEnv(1200, { hintTotal: 5000 });
  const r = await e.ctx.fetchAllNodes('');
  assert.strictEqual(r.nodes.length, 1200);
  assert.strictEqual(r.total, 1200);
});

test('an understated total still loads everything (sequential fallback)', async () => {
  const e = pagingEnv(1700, { hintTotal: 600 });
  const r = await e.ctx.fetchAllNodes('');
  assert.strictEqual(r.nodes.length, 1700);
});

test('a server without has_more never takes the parallel path', async () => {
  const e = pagingEnv(1200, { hasMore: null });
  const r = await e.ctx.fetchAllNodes('');
  assert.strictEqual(r.nodes.length, 1200);
  assert.strictEqual(e.stats().maxInflight, 1);
  assert.strictEqual(e.calls.length, 4, '3 pages + 1 empty probe');
});

test('a failed page rejects the whole load', async () => {
  const e = pagingEnv(3000, { failOffset: 1500 });
  await assert.rejects(() => e.ctx.fetchAllNodes(''), /boom/);
});

test('safetyCap bounds pages and nodes', async () => {
  const e = pagingEnv(4000);
  const r = await e.ctx.fetchAllNodes('', { safetyCap: 1000 });
  assert.strictEqual(r.nodes.length, 1000);
  assert.ok(e.calls.length <= 2, 'requested ' + e.calls.length + ' pages for a 1000-node cap');
});

test('onProgress reports growing counts and the total hint', async () => {
  const e = pagingEnv(2000);
  const seen = [];
  await e.ctx.fetchAllNodes('', { onProgress: (l, t) => seen.push([l, t]) });
  assert.ok(seen.length >= 2);
  assert.ok(seen.every(([, t]) => t === 2000));
  assert.ok(seen[seen.length - 1][0] === 2000);
});

// ---- window maths -----------------------------------------------------------
function loadNodesModule() {
  const ctx = baseCtx();
  const page = {};
  const tb = { innerHTML: '', addEventListener() {}, contains: () => false, querySelector: () => null, querySelectorAll: () => [] };
  const els = { nodesBody: tb, nodesLeft: { clientHeight: 600, scrollTop: 0, innerHTML: '', setAttribute() {}, addEventListener() {}, removeEventListener() {}, querySelectorAll: () => [], querySelector: () => null } };
  const generic = {};
  const stub = id => generic[id] || (generic[id] = {
    id, innerHTML: '', textContent: '', value: '', style: {}, dataset: {}, disabled: false,
    classList: { add() {}, remove() {}, toggle() {}, contains() { return false; } },
    addEventListener() {}, removeEventListener() {}, querySelectorAll: () => [], querySelector: () => null,
    getAttribute: () => null, setAttribute() {}, appendChild() {}, closest: () => null,
  });
  ctx.document.getElementById = id => els[id] || stub(id);
  Object.assign(ctx, {
    ROLE_COLORS: { repeater: '#0' }, ROLE_STYLE: {}, TYPE_COLORS: {},
    getNodeStatus: () => 'active', getHealthThresholds: () => ({}), timeAgo: () => '',
    truncate: s => s, escapeHtml: s => String(s || ''), payloadTypeName: () => '', payloadTypeColor: () => '',
    debounce: f => f, initTabBar() {}, getFavorites: () => [], favStar: () => '', bindFavStars() {},
    makeColumnsResizable() {}, renderNodeTimestampHtml: () => '', invalidateApiCache() {},
    CLIENT_TTL: { nodeList: 0, nodeDetail: 0, nodeHealth: 0 },
    RegionFilter: { init() {}, onChange() { return () => {}; }, offChange() {}, getRegionParam: () => '' },
    AreaFilter: { init() {}, onChange() { return () => {}; }, offChange() {}, getAreaParam: () => '' },
    getFleetSkew: () => Promise.resolve({}), onWS() {}, offWS() {}, debouncedOnWS: () => () => {},
    getHashParams: () => new URLSearchParams(''),
    registerPage(n, h) { page.handlers = h; },
  });
  loadFetchAllNodes(ctx);
  vm.runInContext(fs.readFileSync(path.join(ROOT, 'public/nodes.js'), 'utf8'), ctx);
  return { ctx, tb, page };
}

test('small lists render fully, big lists render a window', () => {
  const { ctx } = loadNodesModule();
  const f = ctx.window._nodesCalcVisibleRange;
  assert.deepStrictEqual({ ...f(100, 37, 0, 800) }, { start: 0, end: 100 });
  const top = f(9000, 37, 0, 800);
  assert.strictEqual(top.start, 0);
  assert.ok(top.end >= 22 + 30 && top.end <= 70, 'top window end ' + top.end);
});

test('window follows the scroll position and snaps to the quantum', () => {
  const { ctx } = loadNodesModule();
  const f = ctx.window._nodesCalcVisibleRange;
  const mid = f(9000, 37, 37 * 4000, 800);
  assert.ok(mid.start <= 4000 - 30 && mid.start > 4000 - 50);
  assert.ok(mid.end >= 4000 + 21 + 30 && mid.end < 4000 + 80);
  assert.strictEqual(mid.start % 10, 0);
  assert.strictEqual(mid.end % 10, 0);
  const bottom = f(9000, 37, 37 * 99999, 800);
  assert.strictEqual(bottom.end, 9000);
  assert.ok(bottom.start < 9000);
});

test('negative rel (table below the fold) behaves like the top', () => {
  const { ctx } = loadNodesModule();
  assert.deepStrictEqual({ ...ctx.window._nodesCalcVisibleRange(9000, 37, -500, 800) }, { ...ctx.window._nodesCalcVisibleRange(9000, 37, 0, 800) });
});

test('renderRows with 9000 nodes builds a few dozen rows plus spacers', () => {
  const { ctx, tb, page } = loadNodesModule();
  const all = Array.from({ length: 9000 }, (_, i) => ({
    public_key: i.toString(16).padStart(62, '0') + 'a0', name: 'N' + i, role: 'repeater',
    advert_count: 1, last_seen: new Date(Date.now() - i * 1000).toISOString(),
  }));
  ctx.api = async (url) => {
    const off = +new URLSearchParams(url.split('?')[1]).get('offset');
    return { nodes: all.slice(off, off + 500), total: 9000, has_more: off + 500 < 9000, counts: {} };
  };
  return (async () => {
    page.handlers.init({ innerHTML: '' });
    for (let i = 0; i < 80; i++) await new Promise(r => setImmediate(r));
    const rows = (tb.innerHTML.match(/<tr data-key=/g) || []).length;
    assert.ok(rows > 0 && rows < 200, 'rendered ' + rows + ' rows for 9000 nodes');
    assert.ok(tb.innerHTML.includes('id="nodes-vs-bottom"'), 'bottom spacer present');
    assert.ok(!tb.innerHTML.includes('id="nodes-vs-top"'), 'no top spacer at scroll top');
  })();
});

Promise.allSettled(pending).then(() => {
  console.log('\n  nodes virtual scroll: ' + passed + ' passed, ' + failed + ' failed\n');
  if (failed) process.exit(1);
});
