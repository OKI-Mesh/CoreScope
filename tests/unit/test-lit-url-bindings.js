/* Fails when a lit template binds a value to href, src, action, formaction or
 * poster without calling safeUrl, or binds one to an on* attribute.
 *
 * lit-html escapes attribute values but does not look at where a link goes, so
 * javascript: and data: URLs need public/safe-url.js. This reads every lit.html and
 * lit.svg template in public/*.js and checks each binding that sits right after
 * one of those attribute names.
 *
 * Runs via: node tests/unit/test-lit-url-bindings.js
 */
'use strict';
const assert = require('assert');
const fs = require('fs');
const path = require('path');

const URL_ATTRIBUTE = /(?:^|[\s"'])(href|src|action|formaction|poster|xlink:href)\s*=\s*["']?$/i;
const HANDLER_ATTRIBUTE = /(?:^|[\s"'])(on[a-z]+)\s*=\s*["']?$/i;

// Reads the template literal that starts at source[open] (a backtick). Returns the
// static parts, the source text of each ${...} expression, and the index after the
// closing backtick. Nested template literals and strings inside an expression are
// skipped over whole.
function readTemplate(source, open) {
  const statics = [''];
  const expressions = [];
  let i = open + 1;
  while (i < source.length) {
    const c = source[i];
    if (c === '\\') { statics[statics.length - 1] += source.slice(i, i + 2); i += 2; continue; }
    if (c === '`') return { statics, expressions, end: i + 1 };
    if (c === '$' && source[i + 1] === '{') {
      const start = i + 2;
      let depth = 1;
      i = start;
      while (i < source.length && depth > 0) {
        const d = source[i];
        if (d === '`') { i = readTemplate(source, i).end; continue; }
        if (d === '"' || d === "'") {
          i++;
          while (i < source.length && source[i] !== d) i += source[i] === '\\' ? 2 : 1;
          i++;
          continue;
        }
        if (d === '{') depth++;
        if (d === '}') depth--;
        i++;
      }
      expressions.push(source.slice(start, i - 1));
      statics.push('');
      continue;
    }
    statics[statics.length - 1] += c;
    i++;
  }
  throw new Error('unterminated template literal at ' + open);
}

function problems(source) {
  const found = [];
  const tag = /\blit\.(?:html|svg)`/g;
  let match;
  while ((match = tag.exec(source)) !== null) {
    const { statics, expressions } = readTemplate(source, match.index + match[0].length - 1);
    const line = source.slice(0, match.index).split('\n').length;
    expressions.forEach((expression, index) => {
      const before = statics[index];
      const url = URL_ATTRIBUTE.exec(before);
      if (url && !/^\s*safeUrl\(/.test(expression)) {
        found.push('line ' + line + ': ' + url[1] + ' is bound to ${' + expression.trim().slice(0, 40) + '} without safeUrl');
      }
      const handler = HANDLER_ATTRIBUTE.exec(before);
      if (handler) {
        found.push('line ' + line + ': ' + handler[1] + ' is bound as an attribute; use @' + handler[1].slice(2) + '=${...}');
      }
    });
  }
  return found;
}

let passed = 0;
let failed = 0;
function test(name, fn) {
  try { fn(); passed++; console.log('  ok   ' + name); }
  catch (e) { failed++; console.log('  FAIL ' + name + ': ' + e.message); }
}

console.log('=== lit url bindings ===');

test('a URL attribute bound without safeUrl is reported, quoted or not', () => {
  assert.strictEqual(problems('x = lit.html`<a href=${u}>y</a>`').length, 1);
  assert.strictEqual(problems('x = lit.html`<a href="${u}">y</a>`').length, 1);
  assert.strictEqual(problems("x = lit.html`<img src='${u}'>`").length, 1);
  assert.strictEqual(problems('x = lit.html`<form action=${u}></form>`').length, 1);
  assert.strictEqual(problems('x = lit.svg`<use xlink:href=${u}/>`').length, 1);
});

test('a URL attribute bound through safeUrl is accepted', () => {
  assert.deepStrictEqual(problems('x = lit.html`<a href=${safeUrl(u)}>y</a>`'), []);
  assert.deepStrictEqual(problems('x = lit.html`<a href="${ safeUrl(l.url) }">y</a>`'), []);
});

test('a binding after a constant prefix is accepted', () => {
  assert.deepStrictEqual(problems('x = lit.html`<a href="#/nodes/${id}">y</a>`'), []);
  assert.deepStrictEqual(problems('x = lit.html`<a href="/api?x=${v}">y</a>`'), []);
});

test('other attributes and text are not checked', () => {
  assert.deepStrictEqual(problems('x = lit.html`<div data-key=${k} title="${t}" class="a ${b}">${c}</div>`'), []);
  assert.deepStrictEqual(problems('x = lit.html`<a data-href=${k}>y</a>`'), []);
});

test('an on* attribute binding is reported, an @event binding is not', () => {
  assert.strictEqual(problems('x = lit.html`<button onclick=${f}>y</button>`').length, 1);
  assert.strictEqual(problems('x = lit.html`<button onclick="${f}">y</button>`').length, 1);
  assert.deepStrictEqual(problems('x = lit.html`<button @click=${f}>y</button>`'), []);
});

test('nested templates, strings and braces inside an expression are read correctly', () => {
  const source = 'x = lit.html`<ul>${items.map(i => lit.html`<li><a href=${i.url}>${ {a: "}"}.a }</a></li>`)}</ul>`';
  const found = problems(source);
  assert.strictEqual(found.length, 1);
  assert.ok(/href is bound to \$\{i\.url\}/.test(found[0]), found[0]);
});

test('every lit template in public/*.js binds URLs through safeUrl', () => {
  const dir = path.join(__dirname, '..', '..', 'public');
  const all = [];
  for (const file of fs.readdirSync(dir).filter((f) => f.endsWith('.js')).sort()) {
    for (const problem of problems(fs.readFileSync(path.join(dir, file), 'utf8'))) all.push('public/' + file + ' ' + problem);
  }
  assert.deepStrictEqual(all, []);
});

console.log('\n' + passed + ' passed, ' + failed + ' failed');
process.exit(failed > 0 ? 1 : 0);