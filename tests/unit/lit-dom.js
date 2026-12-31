/* Test helper: a jsdom window with the vendored lit-html bundle loaded, for suites
 * that render templates. Not a test itself (the inventory only looks at test-*.js).
 *
 *   const { lit, document, element } = require('./lit-dom').litDom();
 */
'use strict';
const fs = require('fs');
const path = require('path');
const { JSDOM } = require('jsdom');

const BUNDLE = fs.readFileSync(path.join(__dirname, '..', '..', 'public', 'vendor', 'lit-html.js'), 'utf8');

function litDom() {
  const dom = new JSDOM('<!doctype html><html><body></body></html>', { runScripts: 'outside-only', url: 'http://localhost/' });
  dom.window.eval(BUNDLE);
  return {
    window: dom.window,
    document: dom.window.document,
    lit: dom.window.lit,
    element(id) {
      const el = dom.window.document.createElement('div');
      if (id) el.id = id;
      dom.window.document.body.appendChild(el);
      return el;
    },
  };
}

// innerHTML without the empty comment markers lit leaves where it will update. The
// comments are removed as nodes, not with a regular expression.
function markup(el) {
  const copy = el.cloneNode(true);
  const doc = el.ownerDocument;
  const walker = doc.createTreeWalker(copy, 128);
  const comments = [];
  while (walker.nextNode()) comments.push(walker.currentNode);
  comments.forEach((c) => c.remove());
  return copy.innerHTML;
}

module.exports = { litDom, markup };