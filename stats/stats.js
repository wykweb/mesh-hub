// meshhub-stats: records broker health every minute from MeshDash /health
// and a TCP connect test, keeps 48 h, serves /stats/brokers.json
const http = require('http'), net = require('net'), fs = require('fs');
const FILE = '/data/brokers.json', KEEP = 2880;
const NETS = [
  { k: 'yyc', key: 'YYC', host: process.env.YYC_HOST, port: +process.env.YYC_PORT },
  { k: 'cv', key: 'Canadaverse', host: process.env.CV_HOST, port: +process.env.CV_PORT },
  { k: 'us', key: 'USA Mesh', host: process.env.US_HOST, port: +process.env.US_PORT },
];
let st = { points: [], prev: null, now: {} };
try { st = JSON.parse(fs.readFileSync(FILE + '.state', 'utf8')); } catch (e) {}
let out = '{}';
const log = (...a) => console.log(new Date().toISOString(), ...a);

function health() {
  return new Promise((res, rej) => {
    const rq = http.get(process.env.MD + '/health', r => {
      let b = ''; r.on('data', d => b += d);
      r.on('end', () => { try { res(JSON.parse(b)); } catch (e) { rej(e); } });
    });
    rq.on('error', rej);
    rq.setTimeout(10000, () => rq.destroy(new Error('timeout')));
  });
}
function connectMs(host, port) {
  return new Promise(r => {
    if (!host) return r(null);
    const t = Date.now(), s = net.connect({ host, port });
    const done = v => { s.destroy(); r(v); };
    s.setTimeout(5000, () => done(null));
    s.on('connect', () => done(Date.now() - t));
    s.on('error', () => done(null));
  });
}
async function tick() {
  const now = Date.now();
  let h = null;
  try { h = await health(); } catch (e) { log('health failed', e.message); }
  const lat = await Promise.all(NETS.map(n => connectMs(n.host, n.port)));
  const row = [Math.round(now / 1000)], prev = st.prev, cur = { t: now };
  const nowOut = {};
  NETS.forEach((n, i) => {
    const rec = h && h.received ? h.received[n.key] : undefined;
    cur[n.k] = rec;
    let mpm = null;
    if (rec != null && prev && prev[n.k] != null && rec >= prev[n.k] && now > prev.t)
      mpm = Math.round((rec - prev[n.k]) / ((now - prev.t) / 60000));
    const status = h && h.status ? h.status[n.key] || 'unknown' : 'unknown';
    const up = status === 'live' ? 1 : 0;
    row.push(mpm, up, lat[i]);
    nowOut[n.k] = {
      status, up, mpm, connectMs: lat[i],
      lastMessageSecondsAgo: h && h.lastMessageSecondsAgo ? h.lastMessageSecondsAgo[n.key] ?? null : null,
      disconnects24h: h && h.disconnects24h ? h.disconnects24h[n.key] ?? null : null,
    };
  });
  st.prev = cur;
  st.points.push(row);
  if (st.points.length > KEEP) st.points.splice(0, st.points.length - KEEP);
  st.now = nowOut;
  out = JSON.stringify({ updated: Math.round(now / 1000), source: h ? 'ok' : 'meshdash unreachable',
    cols: ['t', 'yyc_mpm', 'yyc_up', 'yyc_ms', 'cv_mpm', 'cv_up', 'cv_ms', 'us_mpm', 'us_up', 'us_ms'],
    now: nowOut, points: st.points });
  try { fs.writeFileSync(FILE + '.tmp', JSON.stringify(st)); fs.renameSync(FILE + '.tmp', FILE + '.state'); }
  catch (e) { log('save failed', e.message); }
}
http.createServer((req, res) => {
  if (req.url.split('?')[0] === '/stats/brokers.json') {
    res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex' });
    return res.end(out);
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('not found');
}).listen(8080, () => log('listening'));
tick();
setInterval(tick, 60000);
