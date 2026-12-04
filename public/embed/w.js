/* Shared helpers for the Mesh Monitoring embeddable widgets.
   Options every widget understands: ?theme=light  ?bg=none  ?title=0 */
(function () {
  const HUB = 'https://hub.meshmonitoring.com';
  const Q = new URLSearchParams(location.search);
  if (Q.get('theme') === 'light') document.documentElement.classList.add('light');
  if (Q.get('bg') === 'none') document.documentElement.classList.add('clear');
  const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const fmt = n => n == null ? '—' : n >= 10000 ? (n / 1000).toFixed(1) + 'k' : n.toLocaleString();
  const ago = s => s == null ? '—' : s < 60 ? Math.max(0, Math.round(s)) + ' s' : s < 3600 ? Math.round(s / 60) + ' min' : s < 172800 ? Math.round(s / 3600) + ' h' : Math.round(s / 86400) + ' d';
  const since = t => t == null ? null : Date.now() / 1000 - t;
  const clock = t => new Date(t * 1000).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' });
  let name = 'widget';
  function tell() { try { parent.postMessage({ meshWidget: name, height: document.documentElement.scrollHeight }, '*'); } catch (e) {} }
  function foot(el, updated, anchor, label) {
    el.innerHTML = `Updated ${ago(since(updated))} ago · <a href="${HUB}/${anchor || ''}" target="_blank" rel="noopener">${label || 'hub.meshmonitoring.com'}</a>`;
  }
  /* start('chat', 'chat.json', data => render(data), 60000) */
  function start(widget, feed, render, every) {
    name = widget;
    new ResizeObserver(tell).observe(document.body);
    if (Q.get('title') === '0') document.querySelectorAll('[data-title]').forEach(e => e.remove());
    let last = null;
    async function load() {
      try {
        const r = await fetch(`${HUB}/stats/${feed}?${Date.now()}`, { cache: 'no-store' });
        if (!r.ok) throw new Error(r.status);
        last = await r.json(); render(last);
      } catch (e) {
        const f = document.getElementById('foot');
        if (f && !last) f.textContent = 'This feed is not available right now.';
      }
      tell();
    }
    load(); setInterval(load, every || 60000);
    return { rerender: () => { if (last) { render(last); tell(); } } };
  }
  window.MW = { HUB, Q, esc, fmt, ago, since, clock, start, foot, tell };
})();
