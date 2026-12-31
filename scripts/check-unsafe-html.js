#!/usr/bin/env node
// Ratchet for raw HTML assignment in the front end.
//
// Assigning a string to innerHTML (or outerHTML, insertAdjacentHTML,
// document.write) is how markup injection gets in: whoever builds the string has
// to remember to escape every value. The sanctioned way to build markup is
// lit-html (public/vendor/lit-html.js): lit.mount(el, lit.html`...${value}...`)
// escapes every value, and the bundle leaves out unsafeHTML on purpose.
//
// This check runs eslint-plugin-no-unsanitized over public/*.js and compares the
// number of findings in each file with scripts/unsafe-html-baseline.json:
//
//   - a file with MORE findings than its baseline fails the check, and so does a
//     file that is not in the baseline at all
//   - a file with FEWER findings also fails until the baseline is lowered, so a
//     gain cannot be spent on a new one elsewhere in the same file
//
// Convert a call site to lit.html and lit.mount, then run
//
//   node scripts/check-unsafe-html.js --update
//
// to lower the baseline. The baseline is meant to reach an empty file.
//
// Needs eslint@8 and eslint-plugin-no-unsanitized@4.1 in node_modules:
//   npm install --no-save --no-audit --no-fund eslint@8 eslint-plugin-no-unsanitized@4.1.4
'use strict';
const fs = require('fs');
const path = require('path');
const { ESLint } = require('eslint');

const ROOT = path.resolve(__dirname, '..');
const BASELINE = path.join(__dirname, 'unsafe-html-baseline.json');

const OPTIONS = {};

async function findings() {
  const eslint = new ESLint({
    cwd: ROOT,
    useEslintrc: false,
    resolvePluginsRelativeTo: ROOT,
    overrideConfig: {
      parserOptions: { ecmaVersion: 2022, sourceType: 'script' },
      env: { browser: true, es2022: true },
      plugins: ['no-unsanitized'],
      rules: {
        'no-unsanitized/property': ['error', OPTIONS],
        'no-unsanitized/method': ['error', OPTIONS],
      },
    },
  });
  const results = await eslint.lintFiles(['public/*.js']);
  const byFile = {};
  for (const result of results) {
    const file = path.relative(ROOT, result.filePath).split(path.sep).join('/');
    const hits = result.messages.filter((m) => m.ruleId && m.ruleId.startsWith('no-unsanitized/'));
    const fatal = result.messages.filter((m) => m.fatal);
    if (fatal.length) throw new Error(file + ': ' + fatal[0].message);
    if (hits.length) byFile[file] = hits.map((m) => m.line);
  }
  return byFile;
}

function total(counts) {
  return Object.values(counts).reduce((a, b) => a + b, 0);
}

(async () => {
  const lines = await findings();
  const counts = Object.fromEntries(Object.entries(lines).map(([f, l]) => [f, l.length]));

  if (process.argv.includes('--update')) {
    const sorted = Object.fromEntries(Object.entries(counts).sort(([a], [b]) => a.localeCompare(b)));
    fs.writeFileSync(BASELINE, JSON.stringify(sorted, null, 2) + '\n');
    console.log('baseline written: ' + total(counts) + ' raw HTML assignments in ' + Object.keys(counts).length + ' files');
    return;
  }

  const baseline = JSON.parse(fs.readFileSync(BASELINE, 'utf8'));
  const worse = [];
  const better = [];
  for (const file of new Set([...Object.keys(baseline), ...Object.keys(counts)])) {
    const now = counts[file] || 0;
    const was = baseline[file] || 0;
    if (now > was) worse.push({ file, was, now });
    if (now < was) better.push({ file, was, now });
  }

  if (worse.length) {
    console.error('Raw HTML assignment added. Build the markup with lit.html and render it with lit.mount (public/vendor/lit-html.js).');
    for (const { file, was, now } of worse) {
      console.error('  ' + file + ': ' + was + ' allowed, ' + now + ' found, at line(s) ' + lines[file].join(', '));
    }
    process.exit(1);
  }

  if (better.length) {
    console.error('Fewer raw HTML assignments than the baseline. Run node scripts/check-unsafe-html.js --update and commit scripts/unsafe-html-baseline.json:');
    for (const { file, was, now } of better) console.error('  ' + file + ': ' + was + ' -> ' + now);
    process.exit(1);
  }

  console.log('raw HTML assignments: ' + total(counts) + ' (baseline ' + total(baseline) + ')');
})().catch((e) => {
  console.error(e.message);
  process.exit(2);
});