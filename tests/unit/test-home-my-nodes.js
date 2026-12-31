/* The My Mesh cards on the home page are built from localStorage and from the
 * node health API. Neither may add markup: names, keys, roles and observer names
 * must come out as text and attribute values only.
 *
 * Runs via: node tests/unit/test-home-my-nodes.js  (needs jsdom, see package.json)
 */
'use strict';
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const { litDom } = require('./lit-dom');

const SOURCE = fs.readFileSync(path.join(__dirname, '..', '..', 'public', 'home.js'), 'utf8');

let passed = 0;
let failed = 0;
async function test(name, fn) {
  try { await fn(); passed++; console.log('  ok   ' + name); }
  catch (e) { failed++; console.log('  FAIL ' + name + ': ' + e.message); }
}

// Loads home.js into a jsdom window and returns its loadMyNodes, with the
// stored nodes and the health API answers the test supplies.
function homePage({ stored, health }) {
  const { window, document, lit } = litDom();
  document.body.innerHTML = '<div class="home-hero"><h1></h1><p></p></div><div id="myNodesGrid"></div>';
  window.localStorage.setItem('meshcore-my-nodes', JSON.stringify(stored));
  window.registerPage = () => {};
  window.api = (url) => health(decodeURIComponent(url));
  window.CLIENT_TTL = { nodeHealth: 1 };
  window.HEALTH_THRESHOLDS = { nodeDegradedMs: 3600000, nodeSilentMs: 86400000 };
  window.truncate = (s, n) => String(s).slice(0, n);
  window.timeAgo = () => 'just now';
  window.lit = lit;
  const seam = '\n  window.__loadMyNodes = loadMyNodes;\n})();\n';
  window.eval(SOURCE.slice(0, SOURCE.lastIndexOf('})();')) + seam);
  return { document, load: window.__loadMyNodes, grid: document.getElementById('myNodesGrid') };
}

const HOSTILE_KEY = 'ab12" onmouseover="alert(1)" data-x="';
const HOSTILE_NAME = '<img src=x onerror=alert(1)>';

(async () => {
  console.log('=== home.js My Mesh cards ===');

  await test('a node the API cannot find still renders its stored name and key as text and attributes', async () => {
    const { load, grid } = homePage({
      stored: [{ pubkey: HOSTILE_KEY, name: HOSTILE_NAME }],
      health: () => Promise.reject(new Error('404 not found')),
    });
    await load();
    assert.strictEqual(grid.querySelectorAll('img, script').length, 0);
    const card = grid.querySelector('.my-node-card');
    assert.strictEqual(card.getAttribute('data-key'), HOSTILE_KEY);
    assert.strictEqual(card.hasAttribute('onmouseover'), false);
    assert.strictEqual(card.hasAttribute('data-x'), false);
    assert.strictEqual(card.querySelector('.mnc-name').textContent, HOSTILE_NAME);
    assert.strictEqual(card.querySelector('.mnc-remove').getAttribute('data-key'), HOSTILE_KEY);
    assert.ok(/Waiting for first advert/.test(card.querySelector('.mnc-status-text').textContent));
  });

  await test('a node with health data renders every field as text', async () => {
    const { load, grid } = homePage({
      stored: [{ pubkey: 'aa11', name: 'stored name' }],
      health: () => Promise.resolve({
        node: { name: HOSTILE_NAME, role: '<b>repeater</b>' },
        stats: { lastHeard: new Date().toISOString(), packetsToday: 7, avgSnr: 6.25, avgHops: 2.5 },
        observers: [{ observer_name: '<script>alert(1)</script>', observer_id: 'o1' }, { observer_id: 'o2' }],
        recentPackets: [{ timestamp: new Date().toISOString() }, { timestamp: new Date(Date.now() - 7200000).toISOString() }],
      }),
    });
    await load();
    assert.strictEqual(grid.querySelectorAll('img, script, b').length, 0);
    const card = grid.querySelector('.my-node-card');
    assert.ok(card.classList.contains('healthy'));
    assert.strictEqual(card.querySelector('.mnc-name').textContent, HOSTILE_NAME);
    assert.strictEqual(card.querySelector('.mnc-role').textContent, '<b>repeater</b>');
    assert.strictEqual(card.querySelector('.mnc-observers').textContent, 'Heard by: <script>alert(1)</script>, o2');
    assert.strictEqual(card.querySelector('.mnc-remove').getAttribute('aria-label'), 'Remove ' + HOSTILE_NAME + ' from My Mesh');
    assert.strictEqual(card.querySelectorAll('.home-spark-bar').length, 24);
    assert.ok(/6\.3 dB|6\.2 dB/.test(card.querySelector('.mnc-metrics').textContent), card.querySelector('.mnc-metrics').textContent);
    assert.strictEqual(card.querySelectorAll('.mnc-actions button').length, 3);
  });

  await test('a node without recent packets has no sparkline and loading again replaces the cards', async () => {
    const { load, grid } = homePage({
      stored: [{ pubkey: 'aa11', name: 'one' }, { pubkey: 'bb22', name: 'two' }],
      health: () => Promise.resolve({ node: {}, stats: {}, observers: [], recentPackets: [] }),
    });
    await load();
    assert.strictEqual(grid.querySelectorAll('.my-node-card').length, 2);
    assert.strictEqual(grid.querySelectorAll('.mnc-spark').length, 0);
    await load();
    assert.strictEqual(grid.querySelectorAll('.my-node-card').length, 2);
    assert.ok(grid.querySelector('.my-node-card').classList.contains('silent'));
  });

  console.log('\n' + passed + ' passed, ' + failed + ' failed');
  process.exit(failed > 0 ? 1 : 0);
})();
