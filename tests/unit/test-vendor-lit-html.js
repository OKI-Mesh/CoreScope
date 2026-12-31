/* The vendored lit-html bundle: it matches the recorded hash, it works, and it
 * keeps the guarantees the code relies on.
 *
 * Runs via: node tests/unit/test-vendor-lit-html.js  (needs jsdom, see package.json)
 */
'use strict';
const assert = require('assert');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { litDom } = require('./lit-dom');

const ROOT = path.join(__dirname, '..', '..');

// lit marks the places it will update with empty comments; they are not content.
const markup = (el) => el.innerHTML.replace(/<!--[^>]*-->/g, '');

let passed = 0;
let failed = 0;
function test(name, fn) {
  try { fn(); passed++; console.log('  ok   ' + name); }
  catch (e) { failed++; console.log('  FAIL ' + name + ': ' + e.message); }
}

console.log('=== vendored lit-html ===');

test('public/vendor/lit-html.js matches scripts/vendor-lit-html/lit-html.sha256', () => {
  const actual = crypto.createHash('sha256').update(fs.readFileSync(path.join(ROOT, 'public', 'vendor', 'lit-html.js'))).digest('hex');
  const recorded = fs.readFileSync(path.join(ROOT, 'scripts', 'vendor-lit-html', 'lit-html.sha256'), 'utf8').trim();
  assert.strictEqual(actual, recorded, 'edited by hand? rebuild with sh scripts/vendor-lit-html/build.sh');
});

test('the bundle exposes only what the pages are meant to use', () => {
  const { lit } = litDom();
  assert.deepStrictEqual(Object.keys(lit).sort(), ['classMap', 'html', 'ifDefined', 'mount', 'noChange', 'nothing', 'render', 'repeat', 'styleMap', 'svg']);
  assert.strictEqual(lit.unsafeHTML, undefined);
  assert.strictEqual(lit.unsafeSVG, undefined);
});

test('a value in text is escaped, not parsed as markup', () => {
  const { lit, element } = litDom();
  const el = element();
  lit.mount(el, lit.html`<p>${'<img src=x onerror=alert(1)>'}</p>`);
  assert.strictEqual(el.querySelector('img'), null);
  assert.strictEqual(el.querySelector('p').textContent, '<img src=x onerror=alert(1)>');
});

test('a value in a quoted or unquoted attribute cannot break out of it', () => {
  const { lit, element } = litDom();
  const el = element();
  const hostile = 'x" onmouseover="alert(1)';
  lit.mount(el, lit.html`<div data-a="${hostile}" data-b=${hostile}></div>`);
  const div = el.querySelector('div');
  assert.strictEqual(div.getAttribute('data-a'), hostile);
  assert.strictEqual(div.getAttribute('data-b'), hostile);
  assert.strictEqual(div.hasAttribute('onmouseover'), false);
});

test('mount replaces what was there, including content lit did not render, and can be repeated', () => {
  const { lit, element } = litDom();
  const el = element();
  el.innerHTML = '<span id="old">old</span>';
  lit.mount(el, lit.html`<b>one</b>`);
  assert.strictEqual(markup(el), '<b>one</b>');
  lit.mount(el, lit.html`<b>${'two'}</b>`);
  assert.strictEqual(markup(el), '<b>two</b>');
  el.innerHTML = '<i>raw</i>';
  lit.mount(el, lit.html`<b>three</b>`);
  assert.strictEqual(markup(el), '<b>three</b>');
});

test('an @click binding attaches a listener that survives mount', () => {
  const { lit, element, window } = litDom();
  const el = element();
  let clicks = 0;
  lit.mount(el, lit.html`<button @click=${() => { clicks++; }}>go</button>`);
  el.querySelector('button').dispatchEvent(new window.MouseEvent('click', { bubbles: true }));
  assert.strictEqual(clicks, 1);
});

test('nothing, false-free arrays and nested templates render as expected', () => {
  const { lit, element } = litDom();
  const el = element();
  lit.mount(el, lit.html`<ul>${[1, 2].map((n) => lit.html`<li>${n}</li>`)}</ul>${lit.nothing}<i>${null}${undefined}</i>`);
  assert.strictEqual(markup(el), '<ul><li>1</li><li>2</li></ul><i></i>');
});

console.log('\n' + passed + ' passed, ' + failed + ' failed');
process.exit(failed > 0 ? 1 : 0);