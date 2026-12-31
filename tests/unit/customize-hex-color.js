/* customize.js builds its panels from strings, so every colour that reaches them has
 * to be a plain hex colour. Values come from localStorage and the server config.
 *
 * Runs via: node tests/unit/test-customize-hex-color.js
 */
'use strict';
const assert = require('assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');

const src = fs.readFileSync(path.join(__dirname, '..', '..', 'public', 'customize.js'), 'utf8');

let passed = 0;
let failed = 0;
function test(name, fn) {
  try { fn(); passed++; console.log('  ok   ' + name); }
  catch (e) { failed++; console.log('  FAIL ' + name + ': ' + e.message); }
}

const match = src.match(/function hexColor\(value, fallback\) \{[\s\S]*?\n  \}/);
const hexColor = vm.runInNewContext('(' + match[0] + ')');

console.log('=== customize.js hexColor ===');

test('keeps hex colours', () => {
  ['#fff', '#4a9eff', '#4A9EFF', '#4a9eff80'].forEach((c) => assert.strictEqual(hexColor(c, '#000000'), c));
});

test('replaces anything that could break out of an attribute or a style', () => {
  [
    '#fff"><img src=x onerror=alert(1)>',
    'red;position:fixed',
    'url(javascript:alert(1))',
    '#fff" onfocus="x',
    '',
    null,
    undefined,
    42,
    {},
  ].forEach((c) => assert.strictEqual(hexColor(c, '#123456'), '#123456'));
});

test('every colour sink in the panels goes through hexColor', () => {
  assert.ok(/var val = hexColor\(state\.nodeColors\[key\], def\)/.test(src), 'node colours');
  assert.ok(/var tval = hexColor\(state\.typeColors\[tkey\], tdef\)/.test(src), 'type colours');
  assert.ok(/if \(!isFont\) val = hexColor\(val,/.test(src), 'theme colours');
});

console.log(`\n${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);