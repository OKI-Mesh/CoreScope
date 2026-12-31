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
const allowed = src.match(/function allowedChars\(value, allowed\) \{[\s\S]*?\n  \}/);
const consts = src.match(/var HEX_DIGITS = .*;\n  var ICON_NAME_CHARS = .*;\n  var FONT_CHARS = .*;/);
const escapers = src.match(/function escAttr\(s\) \{[\s\S]*?\n  \}/)[0] + src.match(/function esc\(s\) .*\n/)[0];
const glyph = src.match(/function renderConfigGlyph\(value\) \{[\s\S]*?\n  \}/)[0];
const fontMatch = src.match(/function fontStack\(value, fallback\) \{[\s\S]*?\n  \}/);
const lib = vm.runInNewContext('(function () {' + consts[0] + allowed[0] + match[0] + fontMatch[0] + escapers + glyph + ' return { hexColor: hexColor, fontStack: fontStack, renderConfigGlyph: renderConfigGlyph }; })()');
const hexColor = lib.hexColor;
const fontStack = lib.fontStack;
const renderConfigGlyph = lib.renderConfigGlyph;

console.log('=== customize.js hexColor ===');

test('rebuilds a hex colour as #rrggbb', () => {
  assert.strictEqual(hexColor('#4a9eff', '#000000'), '#4a9eff');
  assert.strictEqual(hexColor('#4A9EFF', '#000000'), '#4a9eff');
  assert.strictEqual(hexColor('#fa0', '#000000'), '#ffaa00');
  assert.strictEqual(hexColor('#4a9eff80', '#000000'), '#4a9eff');
  assert.strictEqual(hexColor('#000000', '#ffffff'), '#000000');
  assert.strictEqual(hexColor('#0a0b0c', '#ffffff'), '#0a0b0c');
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

test('a font stack keeps its letters and quotes and loses markup characters', () => {
  const stack = '-apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif';
  assert.strictEqual(fontStack(stack, ''), stack);
  assert.strictEqual(fontStack('"SF Mono", monospace', ''), '"SF Mono", monospace');
  assert.strictEqual(fontStack('a"><img src=x onerror=alert(1)>', ''), 'a"img srcx onerroralert1');
  assert.strictEqual(fontStack(null, 'x'), 'x');
});

test('a glyph is a sprite for ph:name and escaped text for anything else', () => {
  assert.strictEqual(renderConfigGlyph('ph:broadcast'),
    '<svg class="ph-icon" aria-hidden="true"><use href="/icons/phosphor-sprite.svg#ph-broadcast"/></svg>');
  assert.strictEqual(renderConfigGlyph('<b>x</b>'), '&lt;b&gt;x&lt;/b&gt;');
  assert.strictEqual(renderConfigGlyph('ph:a"><img>'), 'ph:a&quot;&gt;&lt;img&gt;');
  assert.strictEqual(renderConfigGlyph(null), '');
});

test('every colour sink in the panels goes through hexColor', () => {
  assert.ok(/var val = hexColor\(state\.nodeColors\[key\], def\)/.test(src), 'node colours');
  assert.ok(/var tval = hexColor\(state\.typeColors\[tkey\], tdef\)/.test(src), 'type colours');
  assert.ok(/val = isFont \? fontStack\(val, ''\) : hexColor\(val,/.test(src), 'theme colours and fonts');
});

console.log(`\n${passed} passed, ${failed} failed`);
process.exit(failed ? 1 : 0);