/* Meshtastic trademark guidelines: put the ® on the first visible mention of
   "Meshtastic" in the widget. Widgets build their text after loading, so this
   checks again whenever the content changes (it only edits when the mark is missing). */
(function () {
  const RX = /Meshtastic(?!®)/;
  function mark() {
    if (!document.body) return;
    const w = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT, {
      acceptNode(n) {
        const p = n.parentElement;
        if (!p || /^(SCRIPT|STYLE|NOSCRIPT|TEXTAREA|PRE|CODE)$/.test(p.tagName)) return NodeFilter.FILTER_REJECT;
        return /Meshtastic/.test(n.nodeValue) ? NodeFilter.FILTER_ACCEPT : NodeFilter.FILTER_SKIP;
      }
    });
    const first = w.nextNode();
    if (first && RX.test(first.nodeValue.slice(first.nodeValue.indexOf('Meshtastic'), first.nodeValue.indexOf('Meshtastic') + 11))) {
      first.nodeValue = first.nodeValue.replace('Meshtastic', 'Meshtastic®');
    }
  }
  let t = null;
  const schedule = () => { clearTimeout(t); t = setTimeout(mark, 50); };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', schedule); else schedule();
  new MutationObserver(schedule).observe(document.documentElement, { childList: true, subtree: true, characterData: true });
})();
