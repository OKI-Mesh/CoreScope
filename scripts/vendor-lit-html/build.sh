#!/bin/sh
# Rebuilds public/vendor/lit-html.js from the pinned versions in package.json and
# package-lock.json, and records the result in lit-html.sha256.
#
#   sh scripts/vendor-lit-html/build.sh
#
# The output is committed. Nothing builds it in CI, but tests/unit/test-vendor-lit-html.js
# fails if the committed file no longer matches lit-html.sha256.
set -eu
cd "$(dirname "$0")"
npm ci --no-audit --no-fund
LIT_VERSION=$(node -e "console.log(JSON.parse(require('fs').readFileSync('node_modules/lit-html/package.json','utf8')).version)")
ESBUILD_VERSION=$(node -e "console.log(JSON.parse(require('fs').readFileSync('node_modules/esbuild/package.json','utf8')).version)")
OUT=../../public/vendor/lit-html.js
cp node_modules/lit-html/LICENSE LICENSE
node_modules/.bin/esbuild entry.js --bundle --format=iife --global-name=lit --minify --target=es2020 \
  --legal-comments=none \
  --banner:js="/* lit-html ${LIT_VERSION} (BSD-3-Clause, Google LLC, licence in scripts/vendor-lit-html/LICENSE) bundled with esbuild ${ESBUILD_VERSION}. Source: scripts/vendor-lit-html/entry.js. Do not edit; run scripts/vendor-lit-html/build.sh. */" \
  --outfile="$OUT"
node -e "const c=require('crypto'),f=require('fs');f.writeFileSync('lit-html.sha256',c.createHash('sha256').update(f.readFileSync('$OUT')).digest('hex')+'\n')"
echo "built $OUT (lit-html $LIT_VERSION)"
cat lit-html.sha256