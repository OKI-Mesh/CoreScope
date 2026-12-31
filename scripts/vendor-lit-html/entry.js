import { html, svg, nothing, noChange, render } from 'lit-html';
import { repeat } from 'lit-html/directives/repeat.js';
import { classMap } from 'lit-html/directives/class-map.js';
import { styleMap } from 'lit-html/directives/style-map.js';
import { ifDefined } from 'lit-html/directives/if-defined.js';

// Replaces the children of container with the rendered template.
//
// lit's render() keeps its state on the container and only ever updates the
// nodes it created, so rendering into an element that other code also writes to
// breaks on the second call. The pages here replace whole panels, so each call
// renders into a fresh fragment and swaps it in. No state is left on the
// container, and the next mount call starts clean.
function mount(container, template) {
  const fragment = document.createDocumentFragment();
  render(template, fragment);
  container.replaceChildren(fragment);
}

// unsafeHTML, unsafeSVG and the other raw-markup directives are left out on
// purpose: markup in a template is written in the template, and a value is
// always text or an attribute. Add one here only with a reviewed reason.
export { html, svg, nothing, noChange, render, repeat, classMap, styleMap, ifDefined, mount };