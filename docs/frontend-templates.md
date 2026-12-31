# Writing front-end markup

Build markup with lit-html, not with string concatenation or an untagged template
literal. lit escapes every value, so a node name, an error message or something read
from `localStorage` cannot add markup.

```js
lit.mount(el, lit.html`
  <div class="card" data-key=${node.pubkey}>
    <h3>${node.name}</h3>
    <a href=${safeUrl(node.url)}>${node.url}</a>
    <button @click=${() => remove(node.pubkey)}>Remove</button>
    ${node.observers.map((o) => lit.html`<span>${o.name}</span>`)}
  </div>`);
```

## What is available

`public/vendor/lit-html.js` defines one global, `lit`:

| | |
|---|---|
| `lit.html`, `lit.svg` | template tags |
| `lit.mount(el, template)` | replaces the children of `el` with the rendered template |
| `lit.render` | lit's own render; only for a container nothing else writes to |
| `lit.nothing`, `lit.noChange` | render nothing, leave unchanged |
| `lit.repeat`, `lit.classMap`, `lit.styleMap`, `lit.ifDefined` | directives |

`unsafeHTML` and `unsafeSVG` are left out of the bundle on purpose. Markup is written
in the template; a value is always text or an attribute value.

Use `lit.mount` rather than `lit.render` for the page panels here. `lit.render` keeps
state on the container and only updates what it created, so it breaks when other code
also writes to the same element. `lit.mount` renders into a fresh fragment and swaps it
in, which matches how the pages replaced `innerHTML` before.

## Rules

- **URLs.** lit does not look at where a link goes. Bind `href`, `src`, `action`,
  `formaction` and `poster` through `safeUrl(...)` (`public/safe-url.js`), which
  returns an empty string for anything but http, https, mailto, fragment and relative
  URLs. `tests/unit/test-lit-url-bindings.js` fails the build when a lit template does
  not.
- **Events.** Use `@click=${fn}`. An `onclick=${...}` attribute is reported by the same
  test.
- **No raw assignment.** `innerHTML = ...` is counted by `scripts/check-unsafe-html.js`
  against `scripts/unsafe-html-baseline.json`. The count can only go down. After
  converting a site, run `node scripts/check-unsafe-html.js --update` and commit the
  new baseline.
- **Static markup only in the template.** Do not build a template string and pass it
  to `lit.html`; the tag only protects values that are interpolated.

## Testing a template

`tests/unit/lit-dom.js` gives a jsdom window with the bundle loaded. Render with the
real `lit.mount` and assert on the resulting elements (`textContent`, `getAttribute`,
`querySelectorAll`) rather than on a string. `tests/unit/test-home-my-nodes.js` loads
`home.js` this way.

## Updating lit-html

Change the version in `scripts/vendor-lit-html/package.json`, then

```
sh scripts/vendor-lit-html/build.sh
```

The bundle in `public/vendor/lit-html.js` and its hash in `lit-html.sha256` are
committed. `tests/unit/test-vendor-lit-html.js` fails if the file no longer matches the
hash, so an edit by hand is caught.
