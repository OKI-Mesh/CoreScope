/* safe-url.js - the one place that decides whether a URL may be put in href, src,
 * action or formaction.
 *
 * lit-html escapes a value placed in an attribute but does not look at where the
 * link goes, so a javascript: or data: URL would still run. Wrap every URL that is
 * not a constant:
 *
 *   lit.html`<a href=${safeUrl(link.url)}>${link.label}</a>`
 *
 * It returns the trimmed URL when it is relative, a fragment, or http, https or
 * mailto, and an empty string otherwise. tests/unit/test-lit-url-bindings.js fails
 * when a lit template binds one of those attributes without calling it.
 */
/* exported safeUrl */
function safeUrl(value) {
  if (value === null || value === undefined) return '';
  var url = String(value).trim();
  var compact = url.replace(/[\u0000-\u0020\u007f-\u009f]/g, '');
  var scheme = /^([a-z][a-z0-9+.-]*):/i.exec(compact);
  if (!scheme) return url;
  var name = scheme[1].toLowerCase();
  return name === 'http' || name === 'https' || name === 'mailto' ? url : '';
}