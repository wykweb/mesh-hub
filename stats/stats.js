// meshhub-stats: small public feeds for the Mesh Monitoring Hub and its embeddable widgets.
// Everything here is read-only and public. Broker addresses, logins and internal hosts come
// from the container's environment on the server, never from this repo.
//
//   /stats/brokers.json   broker health every minute (MeshDash /health + TCP connect time, own readers for the RF Gateway
//                         and the YYC public front door), 48 h
//   /stats/chat.json      latest mesh chat: Meshtastic YYC, Canadaverse, USA from MeshDash (muted senders already
//                         removed) and MeshCore YYC public channels from live.meshcore.ca
//   /stats/glance.json    per network: nodes online/heard, gateways, packets per hour (24 h), top talkers
//   /stats/status.json    up/down and 24 h uptime for every site on the hub
//   /stats/meshcore.json  YYC MeshCore repeaters, companions and rooms (from the YYC Krabs Lagoon snapshot)
//   /stats/meshrf.json    latest packets the Mesh RF Gateway put on air (its public history page)
//   /stats/meshcorelive.json  MeshCore YYC observers, busiest paths and repeaters (live.meshcore.ca)
//   /stats/meshmapper.json    MeshMapper YYC leaderboards, observers and best repeaters (needs MESHMAPPER_KEY on the server)
//   /stats/malla.json         the four Malla sites (YYC, Canadaverse, World, USA): channel chat and stats
//   /stats/potato.json        Potato Mesh YYC: totals, packets per hour, channel chat and recently heard nodes (no positions)
//   /stats/unified.json       YYC MeshMonitor unified messages: every source's channel chat merged, with the sources that heard it
//   /stats/pt35.json          the PT35 Mallas (YYC, Canada, USA, World) and PT35 MeshMonitor: channel chat and stats
//   /stats/meshobservers.json every YYC MeshCore observer: online or not, packets in 1 h / 24 h, 24 h hourly history
const http = require('http'), net = require('net'), fs = require('fs');
const DATA = '/data';
const log = (...a) => console.log(new Date().toISOString(), ...a);
const env = process.env;

function get(url, { timeout = 10000, json = true, maxBytes = 64e6 } = {}) {
  return new Promise((res, rej) => {
    const ctl = new AbortController(), t = setTimeout(() => ctl.abort(), timeout);
    fetch(url, { signal: ctl.signal, headers: { 'user-agent': 'Mozilla/5.0 (meshhub-stats; +https://hub.meshmonitoring.com)' } })
      .then(async r => {
        const len = +r.headers.get('content-length') || 0;
        if (len > maxBytes) throw new Error('too large');
        const body = json ? await r.json() : await r.text();
        clearTimeout(t); res({ status: r.status, body });
      })
      .catch(e => { clearTimeout(t); rej(e); });
  });
}
const loadState = (f, d) => { try { return JSON.parse(fs.readFileSync(`${DATA}/${f}`, 'utf8')); } catch (e) { return d; } };
const saveState = (f, v) => { try { fs.writeFileSync(`${DATA}/${f}.tmp`, JSON.stringify(v)); fs.renameSync(`${DATA}/${f}.tmp`, `${DATA}/${f}`); } catch (e) { log('save failed', f, e.message); } };
const feeds = {};                       // name -> JSON string served at /stats/<name>.json
const publish = (name, obj) => { feeds[name] = JSON.stringify(obj); };
const sec = ms => Math.round(ms / 1000);

/* ---------------- Mesh RF Gateway broker: own read-only MQTT connection ---------------- */
// A tiny MQTT 3.1.1 reader (no packages needed): logs in with the read-only RF_USER, subscribes to #,
// counts messages. RF_HOST, RF_PORT, RF_USER and RF_PASS come only from the server environment.
const rf = { count: 0, last: 0, up: false, drops: [], sock: null };
// YYC public front door (yycmqtt): the same reader, logging in through the public relay with PUB_USER / PUB_PASS
// from the server environment, so the hub sees what an outside node sees.
const pub = { count: 0, last: 0, up: false, drops: [], sock: null };
function mqttStr(str) { const b = Buffer.from(str, 'utf8'); return Buffer.concat([Buffer.from([b.length >> 8, b.length & 255]), b]); }
function mqttPacket(type, body) {
  const len = []; let n = body.length;
  do { let d = n % 128; n = Math.floor(n / 128); if (n > 0) d |= 128; len.push(d); } while (n > 0);
  return Buffer.concat([Buffer.from([type]), Buffer.from(len), body]);
}
function mqttReader(o, name, host, port, user, pass, topic) {
  if (!host || !user) return;
  let buf = Buffer.alloc(0), ping = null, wasUp = false;
  const s = net.connect({ host, port });
  o.sock = s;
  s.setTimeout(90000, () => s.destroy());
  s.on('connect', () => {
    const vh = Buffer.concat([mqttStr('MQTT'), Buffer.from([4, 0xC2, 0, 60])]);   // level 4, user+pass+clean session, keepalive 60 s
    s.write(mqttPacket(0x10, Buffer.concat([vh, mqttStr('hubstats-' + Math.random().toString(36).slice(2, 8)), mqttStr(user), mqttStr(pass || '')])));
  });
  s.on('data', d => {
    buf = Buffer.concat([buf, d]);
    for (;;) {
      if (buf.length < 2) break;
      let mult = 1, len = 0, i = 1, b;
      do { if (i >= buf.length) return; b = buf[i++]; len += (b & 127) * mult; mult *= 128; } while (b & 128 && i < 6);
      if (buf.length < i + len) break;
      const type = buf[0] >> 4, body = buf.subarray(i, i + len); buf = buf.subarray(i + len);
      if (type === 2) {                       // CONNACK
        if (body[1] !== 0) { log(name + ' broker refused login, code', body[1]); o.refused = true; s.destroy(); return; }
        o.refused = false;
        o.up = true; wasUp = true;
        s.write(mqttPacket(0x82, Buffer.concat([Buffer.from([0, 1]), mqttStr(topic), Buffer.from([0])])));
        ping = setInterval(() => s.write(Buffer.from([0xC0, 0])), 30000);
      } else if (type === 3) { o.count++; o.last = Date.now(); }
    }
  });
  const end = () => {
    if (ping) clearInterval(ping); ping = null;
    if (wasUp) { o.drops.push(Date.now()); wasUp = false; }
    o.up = false; o.sock = null;
    setTimeout(() => mqttReader(o, name, host, port, user, pass, topic), o.refused ? 300000 : 15000);   // a refused login waits 5 minutes
  };
  s.on('close', end); s.on('error', e => log(name + ' broker', e.code || e.message));
}
mqttReader(rf, 'rf', env.RF_HOST, +env.RF_PORT || 1883, env.RF_USER, env.RF_PASS, '#');
mqttReader(pub, 'pub', env.PUB_HOST, +env.PUB_PORT || 1883, env.PUB_USER, env.PUB_PASS, '#');

/* ---------------- brokers (unchanged behaviour) ---------------- */
const KEEP = 2880;
const NETS = [
  { k: 'yyc', key: 'YYC', host: env.YYC_HOST, port: +env.YYC_PORT },
  { k: 'cv', key: 'Canadaverse', host: env.CV_HOST, port: +env.CV_PORT },
  { k: 'us', key: 'USA Mesh', host: env.US_HOST, port: +env.US_PORT },
  { k: 'rf', key: 'Mesh RF Gateway', host: env.RF_HOST, port: +env.RF_PORT || 1883, own: true },
  { k: 'pub', key: 'YYC front door', host: env.PUB_HOST, port: +env.PUB_PORT || 1883, own: true },
];
let bst = loadState('brokers.json.state', { points: [], prev: null, now: {} });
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
async function brokers() {
  const now = Date.now();
  let h = null;
  try { h = (await get(env.MD + '/health')).body; } catch (e) { log('health failed', e.message); }
  const lat = await Promise.all(NETS.map(n => connectMs(n.host, n.port)));
  const row = [sec(now)], prev = bst.prev, cur = { t: now }, nowOut = {};
  NETS.forEach((n, i) => {
    const R = n.k === 'pub' ? pub : rf, has = n.k === 'pub' ? !!env.PUB_HOST : !!env.RF_HOST;
    const rec = n.own ? (has ? R.count : undefined) : h && h.received ? h.received[n.key] : undefined;
    cur[n.k] = rec;
    let mpm = null;
    if (rec != null && prev && prev[n.k] != null && rec >= prev[n.k] && now > prev.t)
      mpm = Math.round((rec - prev[n.k]) / ((now - prev.t) / 60000));
    R.drops = R.drops.filter(t => now - t < 86400000);
    const status = n.own ? (!has ? 'unknown' : R.up && R.last && now - R.last < 300000 ? 'live' : R.up ? 'connected' : 'offline')
      : h && h.status ? h.status[n.key] || 'unknown' : 'unknown';
    const up = status === 'live' ? 1 : 0;
    row.push(mpm, up, lat[i]);
    nowOut[n.k] = {
      status, up, mpm, connectMs: lat[i],
      lastMessageSecondsAgo: n.own ? (R.last ? Math.max(0, Math.round((now - R.last) / 1000)) : null) : h && h.lastMessageSecondsAgo ? h.lastMessageSecondsAgo[n.key] ?? null : null,
      disconnects24h: n.own ? (has ? R.drops.length : null) : h && h.disconnects24h ? h.disconnects24h[n.key] ?? null : null,
    };
  });
  bst.prev = cur;
  bst.points.push(row);
  if (bst.points.length > KEEP) bst.points.splice(0, bst.points.length - KEEP);
  bst.now = nowOut;
  publish('brokers', { updated: sec(now), source: h ? 'ok' : 'meshdash unreachable',
    cols: ['t', 'yyc_mpm', 'yyc_up', 'yyc_ms', 'cv_mpm', 'cv_up', 'cv_ms', 'us_mpm', 'us_up', 'us_ms', 'rf_mpm', 'rf_up', 'rf_ms', 'pub_mpm', 'pub_up', 'pub_ms'],
    now: nowOut, points: bst.points });
  saveState('brokers.json.state', bst);
}

/* ---------------- MeshDash: chat, glance, top talkers ---------------- */
// Hourly buckets built from MeshDash's rolling event list (it only holds the last few minutes).
// Map reports (port 73) are left out of talker counts: one US node floods them.
const MD_NETS = ['YYC', 'Canadaverse', 'USA Mesh'];
const HOUR = 3600000;
let mst = loadState('meshdash.state', { lastEvent: 0, hours: {} });   // hours[hourStart] = { pk: {net: n}, by: {net: {num: n}} }
const nodeName = n => (n && (n.long || n.short || n.id)) || null;
async function meshdash() {
  let s;
  try { s = (await get(env.MD + '/api/state', { timeout: 45000 })).body; }
  catch (e) { log('meshdash state failed', e.message); return; }
  const now = Date.now();
  const byNum = new Map();
  for (const n of s.nodes || []) byNum.set(n.num, n);

  // fold new events into hourly buckets
  let newest = mst.lastEvent;
  for (const ev of s.events || []) {
    const [t, from, port, netName] = ev;
    if (t <= mst.lastEvent || !MD_NETS.includes(netName)) continue;
    if (t > newest) newest = t;
    const hk = Math.floor(t / HOUR) * HOUR;
    const b = mst.hours[hk] || (mst.hours[hk] = { pk: {}, by: {} });
    b.pk[netName] = (b.pk[netName] || 0) + 1;
    if (port !== 73 && from) {
      const m = b.by[netName] || (b.by[netName] = {});
      m[from] = (m[from] || 0) + 1;
    }
  }
  mst.lastEvent = newest;
  const cutoff = Math.floor((now - 24 * HOUR) / HOUR) * HOUR;
  for (const k of Object.keys(mst.hours)) if (+k < cutoff) delete mst.hours[k];

  // chat: newest 150, names resolved, nothing else about the sender
  const chat = (s.chat || []).filter(c => MD_NETS.includes(c.net)).slice(-150).map(c => {
    const n = byNum.get(c.from);
    return { t: sec(c.t), net: c.net, chan: c.chan, from: nodeName(n) || ('!' + (c.from >>> 0).toString(16).padStart(8, '0')), short: n && n.short || null, text: c.text };
  });
  mdChat = chat; publishChat();

  // glance per network
  const hourKeys = [];
  for (let k = cutoff + HOUR; k <= Math.floor(now / HOUR) * HOUR; k += HOUR) hourKeys.push(k);
  const glance = {};
  for (const netName of MD_NETS) {
    let online = 0, heard = 0, gws = 0;
    for (const n of s.nodes || []) {
      if (!n.nets || !n.nets.includes(netName) || !n.last) continue;
      const age = now - n.last;
      if (age < 24 * HOUR) heard++;
      if (age < 6 * HOUR) { online++; if (n.gw) gws++; }
    }
    const perHour = hourKeys.map(k => (mst.hours[k] && mst.hours[k].pk[netName]) || 0);
    const tally = {};
    for (const k of hourKeys) {
      const m = mst.hours[k] && mst.hours[k].by[netName];
      if (m) for (const [num, c] of Object.entries(m)) tally[num] = (tally[num] || 0) + c;
    }
    const top = Object.entries(tally).sort((a, b) => b[1] - a[1]).slice(0, 15).map(([num, count]) => {
      const n = byNum.get(+num);
      return { name: nodeName(n) || ('!' + (+num >>> 0).toString(16).padStart(8, '0')), short: n && n.short || null, count, last: n && n.last ? sec(n.last) : null };
    });
    const chat24 = (s.chat || []).filter(c => c.net === netName && now - c.t < 24 * HOUR).length;
    glance[netName] = { online6h: online, heard24h: heard, gateways6h: gws, chat24h: chat24,
      packetsLastHour: perHour[perHour.length - 1] || 0, hours: hourKeys.map(sec), packetsPerHour: perHour, topTalkers24h: top };
  }
  const historyHours = Math.min(24, Math.max(0, Math.round((now - (Math.min(...Object.keys(mst.hours).map(Number)) || now)) / HOUR)));
  mdGlance = { historyHours, nets: glance }; publishGlance();
  saveState('meshdash.state', mst);
}

/* ---------------- MeshCore YYC chat from live.meshcore.ca ---------------- */
// Public YYC channels only (the API's keyKnown channels). Polite: the channel list every 2 min,
// messages only for channels with new activity, at most 8 channels per round.
const MCAPI = env.MESHCORE_API || 'https://live.meshcore.ca/api/v1';
let mdChat = [], mcMsgs = new Map(), mcSeen = {};          // packetHash -> message; channel id -> lastSeen fetched
function publishChat() {
  const mc = [...mcMsgs.values()].sort((a, b) => a.t - b.t).slice(-150);
  const all = mdChat.concat(mc).sort((a, b) => a.t - b.t);
  publish('chat', { updated: sec(Date.now()), nets: [...MD_NETS, 'MeshCore'], messages: all });
}
async function meshcoreChat() {
  let ch;
  try { ch = (await get(`${MCAPI}/channels?iata=YYC&limit=200&keyKnown=true`)).body.items || []; }
  catch (e) { log('meshcore channels failed', e.message); return; }
  const now = Date.now();
  const due = ch.filter(c => c.lastSeen && now - c.lastSeen < 7 * 24 * HOUR && c.lastSeen !== mcSeen[c.id])
    .sort((a, b) => b.lastSeen - a.lastSeen).slice(0, 8);
  for (const c of due) {
    try {
      const items = (await get(`${MCAPI}/channels/${c.id}/messages?iatas=YYC&limit=30`)).body.items || [];
      for (const m of items) {
        if (!m.packetHash || m.content == null) continue;
        mcMsgs.set(String(m.packetHash), { t: sec(m.sentAt || now), net: 'MeshCore', chan: c.name, from: m.senderName || 'unknown', short: null, text: String(m.content), heard: m.observationCount || null });
      }
      mcSeen[c.id] = c.lastSeen;
    } catch (e) { log('meshcore messages failed', c.name, e.message); }
  }
  const cut = sec(now) - 7 * 86400;
  for (const [k, m] of mcMsgs) if (m.t < cut) mcMsgs.delete(k);
  if (mcMsgs.size > 600) [...mcMsgs.entries()].sort((a, b) => a[1].t - b[1].t).slice(0, mcMsgs.size - 600).forEach(([k]) => mcMsgs.delete(k));
  publishChat();
}

/* ---------------- site status for every hub site ---------------- */
// The site list is read from the hub page itself, so adding a site there adds it here.
let sst = loadState('status.state', { sites: {} });       // id -> { bits: [1/0 per minute, 24 h], ms, code, t }
let siteList = [];
async function readSites() {
  try {
    const html = (await get(env.HUB_PAGE || 'http://meshhub/', { json: false })).body;
    const block = html.slice(html.indexOf('const S=['), html.indexOf('];', html.indexOf('const S=[')));
    const list = [];
    for (const m of block.matchAll(/\{id:'([^']+)'[^\n]*?name:'([^']*)'[^\n]*?url:'([^']+)'[^\n]*\}/g))
      if (!/ext:1/.test(m[0])) list.push({ id: m[1], name: m[2], url: m[3], paused: /paused:1/.test(m[0]), lock: /lock:1/.test(m[0]) });   // other projects' sites are not checked
    if (list.length) siteList = list;
  } catch (e) { log('site list failed', e.message); }
}
async function checkOne(s) {
  // Only the response headers are needed: the body is cancelled so big pages aren't downloaded.
  // A sign-in answer (401/403) still means the site is up; 404 means nothing is behind the
  // hostname (Traefik's answer for a paused container); 5xx and timeouts mean down.
  const t = Date.now(), ctl = new AbortController(), timer = setTimeout(() => ctl.abort(), 15000);
  try {
    const r = await fetch(s.url, { signal: ctl.signal, redirect: 'follow', headers: { 'user-agent': 'Mozilla/5.0 (meshhub-stats; +https://hub.meshmonitoring.com)' } });
    const ms = Date.now() - t;
    try { await r.body?.cancel(); } catch (e) {}
    clearTimeout(timer);
    return { up: r.status < 400 || r.status === 401 || r.status === 403 ? 1 : 0, code: r.status, ms };
  } catch (e) { clearTimeout(timer); return { up: 0, code: null, ms: null }; }
}
async function status() {
  if (!siteList.length) await readSites();
  const now = Date.now();
  const results = await Promise.all(siteList.map(checkOne));
  const out = [];
  siteList.forEach((s, i) => {
    const r = results[i], rec = sst.sites[s.id] || (sst.sites[s.id] = { bits: [] });
    rec.bits.push(r.up); if (rec.bits.length > 1440) rec.bits.splice(0, rec.bits.length - 1440);
    Object.assign(rec, { code: r.code, ms: r.ms, t: sec(now) });
    if (r.up) rec.lastUp = sec(now);
    const up24 = rec.bits.reduce((a, b) => a + b, 0) / rec.bits.length;
    out.push({ id: s.id, name: s.name, url: s.url, paused: s.paused, signIn: s.lock,
      state: r.up ? 'up' : (s.paused ? 'paused' : 'down'), code: r.code, ms: r.ms,
      uptime24h: Math.round(up24 * 1000) / 10, minutes: rec.bits.length, lastUp: rec.lastUp || null });
  });
  for (const id of Object.keys(sst.sites)) if (!siteList.find(s => s.id === id)) delete sst.sites[id];
  publish('status', { updated: sec(now), up: out.filter(o => o.state === 'up').length, total: out.length, sites: out });
  saveState('status.state', sst);
}

/* glance.json combines the Meshtastic networks (MeshDash) and MeshCore YYC (Krabs Lagoon snapshot) */
let mdGlance = null, mcGlance = null;
function publishGlance() {
  const nets = Object.assign({}, mdGlance ? mdGlance.nets : {}, mcGlance ? { MeshCore: mcGlance } : {});
  publish('glance', { updated: sec(Date.now()), historyHours: mdGlance ? mdGlance.historyHours : 0,
    note: 'Packets and talkers are counted by the hub from MeshDash, starting when the hub began collecting. MeshCore YYC numbers come from live.meshcore.ca.', nets });
}

/* ---------------- MeshCore YYC from the Krabs Lagoon snapshot ---------------- */
async function meshcore() {
  let s;
  try { s = (await get(env.KRABS_SNAPSHOT || 'http://krabsyyc/data/snapshot.json')).body; }
  catch (e) { log('meshcore snapshot failed', e.message); return; }
  const now = Date.now(), roles = ['repeater', 'companion', 'room'];
  const count = (ms) => Object.fromEntries(roles.map(r => [r, (s.nodes || []).filter(n => n.role === r && now - n.lastSeen < ms).length]));
  const recent = (s.nodes || []).filter(n => n.lastSeen).sort((a, b) => b.lastSeen - a.lastSeen).slice(0, 12)
    .map(n => ({ name: n.name, role: n.role, observer: !!n.observer, lastSeen: sec(n.lastSeen) }));
  publish('meshcore', { updated: sec(now), region: 'YYC', snapshotAt: sec(s.generatedAt || now),
    lastHour: count(HOUR), last24h: count(24 * HOUR), last7d: count(7 * 24 * HOUR), total: (s.nodes || []).length,
    observers24h: (s.nodes || []).filter(n => n.observer && now - n.lastSeen < 24 * HOUR).length,
    links: (s.links || []).length, stats: s.stats || null, recent });
}

/* ---------------- MeshCore YYC analytics from live.meshcore.ca ---------------- */
// The same public numbers MeshDash shows on its MeshCore Analytics and Nodes tabs. Every 5 minutes.
async function meshcoreStats() {
  const now = Date.now(), since = now - 24 * HOUR, q = 'iata=YYC&';
  const api = async p => (await get(MCAPI + p, { timeout: 20000 })).body;
  let series, types, top, nodes, obsDir, obsTop, routes;
  try {
    [series, types, top, nodes, obsDir, obsTop, routes] = await Promise.all([
      api(`/stats/series?${q}since=${since}&until=${now}`), api(`/stats/node-types?iata=YYC`),
      api(`/stats/top-nodes?${q}since=${since}&limit=15`), api(`/nodes?iatas=YYC&limit=500`),
      api(`/observers/directory?iatas=YYC`), api(`/stats/top-observers?${q}since=${since}&limit=50`),
      api(`/routes?iata=YYC&limit=200`)]);
  } catch (e) { log('meshcore stats failed', e.message); return; }
  const hours = (series.hours || []).map(h => ({ t: sec(h.hour), u: h.values ? h.values.uniquePackets || 0 : 0, o: h.values ? h.values.observations || 0 : 0, obs: h.values ? h.values.activeObservers || 0 : 0, done: h.status === 'complete' }));
  const nl = nodes.items || nodes || [];
  const heard = ms => nl.filter(n => n.lastSeen && now - n.lastSeen < ms).length;
  const lastDone = [...hours].reverse().find(h => h.done);
  const tn = {}; for (const t of types || []) tn[t.nodeTypeName] = t.count;
  mcGlance = { kind: 'meshcore', region: 'YYC',
    uniquePackets24h: hours.reduce((a, h) => a + h.u, 0), observations24h: hours.reduce((a, h) => a + h.o, 0),
    activeObservers: lastDone ? lastDone.obs : null, knownNodes: nl.length, heard1h: heard(HOUR), heard24h: heard(24 * HOUR),
    nodeTypes: { companion: tn.companion || 0, repeater: tn.repeater || 0, room: tn.room_server || 0 },
    chat24h: [...mcMsgs.values()].filter(m => now / 1000 - m.t < 86400).length,
    packetsLastHour: hours.length ? hours[hours.length - 1].u : 0,
    hours: hours.map(h => h.t), packetsPerHour: hours.map(h => h.u),
    topTalkers24h: (top || []).map(n => ({ name: n.nodeName, short: null, role: n.nodeTypeName, count: n.observationCount, last: n.lastHeard ? sec(n.lastHeard) : null })) };
  publishGlance();

  // observers (as on live.meshcore.ca's Observers tab) and routes (as on MeshDash's Routes tab)
  const top24 = {}; for (const o of obsTop || []) top24[o.observerId] = o.observationCount;
  const observers = (obsDir.items || obsDir || []).map(o => ({ name: o.displayName, type: String(o.observerType || '').split('/')[0],
    online: o.status === 'online', obs24h: top24[o.id] || 0, total: o.observationCount || 0 }))
    .sort((a, b) => (b.online - a.online) || (b.obs24h - a.obs24h));
  const rl = (routes.items || routes || []).filter(r => r.hops && r.hops.length);
  const paths = rl.slice().sort((a, b) => b.observationCount - a.observationCount).slice(0, 10).map(r => ({
    hops: r.hops.map(h => (h.node && h.node.name) || h.hashBytes), count: r.observationCount, last: r.lastSeen ? sec(r.lastSeen) : null }));
  const carry = {};
  for (const r of rl) for (const h of r.hops) { const nm = (h.node && h.node.name) || h.hashBytes; carry[nm] = (carry[nm] || 0) + (r.observationCount || 0); }
  const repeaters = Object.entries(carry).sort((a, b) => b[1] - a[1]).slice(0, 12).map(([name, count]) => ({ name, count }));
  publish('meshcorelive', { updated: sec(now), region: 'YYC', source: 'live.meshcore.ca',
    observersOnline: observers.filter(o => o.online).length, observers, paths, repeaters,
    nodeTypes: mcGlance.nodeTypes, knownNodes: mcGlance.knownNodes, heard1h: mcGlance.heard1h, heard24h: mcGlance.heard24h,
    uniquePackets24h: mcGlance.uniquePackets24h });
}

/* ---------------- MeshCore YYC observers, every minute ---------------- */
// Online/offline comes from live.meshcore.ca's observer directory, checked every minute; the collector
// also notes how much of each hour every observer was online. Packets per observer per hour come from
// live.meshcore.ca's hourly stats, which run an hour or two behind, so "latest hour" is its newest full hour.
const obsUp = loadState('observerup.json', {});       // id -> { hourStart: [minutesOnline, samples] }
const obsHours = loadState('observerhours.json', {}); // hourStart -> { id: packets }
async function observers() {
  const now = Date.now(), api = async p => (await get(MCAPI + p, { timeout: 20000 })).body;
  const hour = Math.floor(now / HOUR) * HOUR / 1000, oldest = hour - 23 * 3600;
  const [dir, top24] = await Promise.all([api('/observers/directory?iatas=YYC'),
    api(`/stats/top-observers?iata=YYC&since=${now - 24 * HOUR}&limit=100`)]);
  // fill in hourly packet counts: up to 4 hours a minute, re-asking the last 3 hours until they have data
  let asked = 0;
  for (let t = hour - 3600; t >= oldest && asked < 4; t -= 3600) {
    const have = obsHours[t];
    if (have && (Object.keys(have).length || t < hour - 3 * 3600)) continue;
    asked++;
    try {
      const rows = await api(`/stats/top-observers?iata=YYC&since=${t * 1000}&until=${(t + 3600) * 1000}&limit=100`);
      obsHours[t] = {}; for (const o of rows || []) obsHours[t][o.observerId] = o.observationCount;
    } catch (e) { break; }
  }
  for (const k of Object.keys(obsHours)) if (+k < oldest) delete obsHours[k];
  let latest = null; for (let t = hour - 3600; t >= oldest; t -= 3600) if (obsHours[t] && Object.keys(obsHours[t]).length) { latest = t; break; }
  const c24 = {}; for (const o of top24 || []) c24[o.observerId] = o.observationCount;
  const list = (dir.items || dir || []).map(o => {
    const online = o.status === 'online';
    const up = obsUp[o.id] || (obsUp[o.id] = {});
    const s = up[hour] || (up[hour] = [0, 0]); s[1]++; if (online) s[0]++;
    for (const k of Object.keys(up)) if (+k < oldest) delete up[k];
    const hours = [];
    for (let t = oldest; t <= hour; t += 3600) {
      const u = up[t], h = obsHours[t];
      hours.push([u ? Math.round(100 * u[0] / u[1]) : null, h && Object.keys(h).length ? h[o.id] || 0 : null]);   // [% of the hour online, packets that hour]
    }
    return { name: o.displayName, type: String(o.observerType || ''), online,
      latestHour: latest != null ? (obsHours[latest][o.id] || 0) : null, obs24h: c24[o.id] || 0, hours };
  }).sort((a, b) => (b.online - a.online) || ((b.latestHour || 0) - (a.latestHour || 0)) || (b.obs24h - a.obs24h) || a.name.localeCompare(b.name));
  saveState('observerup.json', obsUp); saveState('observerhours.json', obsHours);
  publish('meshobservers', { updated: sec(now), region: 'YYC', source: 'live.meshcore.ca', firstHour: oldest, latestHour: latest,
    online: list.filter(o => o.online).length, total: list.length, observers: list });
}

/* ---------------- MeshMapper YYC (wardriving for MeshCore) ---------------- */
// Uses MeshMapper's documented APIs with a key from the server environment (MESHMAPPER_KEY; never in
// this repo or in a page). Leaderboards rebuild about once a day, so they are read hourly; observers every
// 30 minutes; repeaters (best ping count and range) every 6 hours and only with an integration key.
// Without a key the feed says so and the widget shows a notice.
const MMKEY = env.MESHMAPPER_KEY || '', MMREGION = env.MESHMAPPER_REGION || 'YYC';
const mm = loadState('meshmapper.json', { boards: null, observers: null, repeaters: null, t: {} });
function mmGet(url) {
  return new Promise((res, rej) => {
    const ctl = new AbortController(), t = setTimeout(() => ctl.abort(), 30000);
    fetch(url, { headers: { 'X-API-Key': MMKEY, 'Accept': 'application/json', 'User-Agent': 'meshmonitoring-hub (hub.meshmonitoring.com)' }, signal: ctl.signal })
      .then(async r => { clearTimeout(t); if (!r.ok) { const e = new Error(r.status + ' ' + (await r.text()).slice(0, 120)); e.status = r.status; e.retry = +r.headers.get('retry-after') || 0; throw e; } return r.json(); })
      .then(res, e => { clearTimeout(t); rej(e); });
  });
}
const mmRow = r => ({ rank: r.rank, user: r.user, points: r.points, account: !!r.account });
async function meshmapper() {
  const now = sec(Date.now()), due = (k, s) => !mm.t[k] || now - mm.t[k] >= s;
  const kid = MMKEY.slice(-4); if (mm.kid !== kid) { mm.kid = kid; mm.t = {}; mm.err = null; }   // a new key is tried straight away
  if (MMKEY) {
    if (due('boards', 3600)) try {
      const j = await mmGet(`https://meshmapper.net/get_leaderboard.php?region=${MMREGION}`);
      const b = j.boards || {};
      mm.boards = { name: j.name, generated: j.generated_at, weekly: (b.weekly || []).map(mmRow), all_time: (b.all_time || []).map(mmRow),
        explorers: (b.explorers || []).map(mmRow), pioneers: (b.pioneers || []).map(mmRow), airtime_savers: (b.airtime_savers || []).map(mmRow),
        repeater_admins: (b.repeater_admins || []).map(mmRow) };
      mm.t.boards = now; mm.err = null;
    } catch (e) { mm.err = e.status === 403 && /region_not_allowed/.test(e.message) ? 'region_not_allowed' : 'leaderboard ' + (e.status || e.message);
      mm.t.boards = now - 3600 + (e.status === 401 || e.status === 403 ? 6 * 3600 : Math.max(600, e.retry || 0)); log('meshmapper leaderboard', e.message); }
    if (due('observers', 1800)) try {
      const j = await mmGet(`https://meshmapper.net/get_observers.php?region=${MMREGION}`);
      mm.observers = { generated: j.generated_at, list: (j.observers || []).map(o => ({ name: o.name || (o.pubkey || '').slice(0, 6), status: o.status, mqtt: o.mqtt_status, last: o.last_status, firmware: o.firmware })) };
      mm.t.observers = now;
    } catch (e) { mm.t.observers = now - 1800 + (e.status === 401 || e.status === 403 ? 6 * 3600 : Math.max(600, e.retry || 0)); log('meshmapper observers', e.message); }
    if (due('repeaters', 6 * 3600)) try {
      const j = await mmGet(`https://${MMREGION.toLowerCase()}.meshmapper.net/get_repeaters.php`);
      const list = (Array.isArray(j) ? j : j.repeaters || []).map(r => {
        const d = (r.range && r.range.disc) || {}, f = (r.range && r.range.first_hop) || {};
        return { name: r.name, enabled: r.enabled, last: r.last_heard, located: !!(r.lat || r.lon),
          pings: (d.n || 0) + (f.n || 0), range: Math.max(d.p95_km || 0, f.p95_km || 0) || null };
      });
      mm.repeaters = { generated: now, total: list.length, active7d: list.filter(r => r.last && now - r.last < 7 * 86400).length,
        located: list.filter(r => r.located).length,
        byPings: list.filter(r => r.pings).sort((a, b) => b.pings - a.pings).slice(0, 10).map(r => ({ name: r.name, value: r.pings })),
        byRange: list.filter(r => r.range).sort((a, b) => b.range - a.range).slice(0, 10).map(r => ({ name: r.name, value: Math.round(r.range * 10) / 10 })) };
      mm.t.repeaters = now;
    } catch (e) { mm.t.repeaters = now - 6 * 3600 + (e.status === 403 || e.status === 401 ? 6 * 3600 : Math.max(900, e.retry || 0)); log('meshmapper repeaters', e.message); }
    saveState('meshmapper.json', mm);
  }
  const obs = mm.observers ? mm.observers.list : null;
  publish('meshmapper', { updated: now, region: MMREGION, source: 'meshmapper.net', keyed: !!MMKEY, error: mm.err || null,
    boards: mm.boards, repeaters: mm.repeaters,
    observers: obs ? { generated: mm.observers.generated, online: obs.filter(o => o.status === 'online').length, stale: obs.filter(o => o.status === 'stale').length, total: obs.length, list: obs } : null });
}

/* ---------------- Malla (Meshtastic) sites: chat and stats ---------------- */
// Malla's own /api/chat/messages and /api/stats, read here because Malla doesn't let other sites read them
// from the browser. Channel messages only: direct messages are left out. One entry per message, with how
// many gateways heard it.
const MALLA = [
  ['yyc', 'Malla YYC', 'https://malla-yyc.meshmonitoring.com'],
  ['cv', 'Malla Canadaverse', 'https://canadaverse.meshmonitoring.com'],
  ['world', 'Malla World', 'https://mshca.meshmonitoring.com'],
  ['us', 'Malla USA', 'https://mshus.meshmonitoring.com']];
const PT35 = [
  ['p-yyc', 'PT35 Malla YYC', 'https://pt35-malla-yyc.meshmonitoring.com'],
  ['p-ca', 'PT35 Malla Canada', 'https://pt35-malla-canada.meshmonitoring.com'],
  ['p-us', 'PT35 Malla USA', 'https://pt35-malla-usa.meshmonitoring.com'],
  ['p-world', 'PT35 Malla World', 'https://pt35-malla-world.meshmonitoring.com']];
const PT35_MM = ['p-mm', 'PT35 MeshMonitor', 'https://pt35-meshmonitor.meshmonitoring.com'];
const mallaState = {};   // id -> { last, msgs: Map(meshId -> msg), stats, ok, err }
async function mallaChat() {
  const now = sec(Date.now());
  await Promise.all([...MALLA, ...PT35].map(async ([id, , base]) => {
    const st = mallaState[id] || (mallaState[id] = { last: 0, msgs: new Map(), stats: null });
    try {
      const j = (await get(`${base}/api/chat/messages?limit=500${st.last ? '&after_id=' + st.last : ''}`, { timeout: 25000 })).body;
      const nodes = j.nodes || {};
      for (const p of j.packets || []) {
        st.last = Math.max(st.last, p.i);
        if (p.em || (p.d != null && p.d !== 4294967295)) continue;           // reactions and direct messages
        const key = p.m || ('i' + p.i);
        const nm = nodes[String(p.f)] || {};
        const m = st.msgs.get(key) || { t: Math.round(p.t), from: nm.name || (p.f ? '!' + (p.f >>> 0).toString(16).padStart(8, '0') : '?'), short: nm.short || '', ch: p.ch || '', text: String(p.tx || '').slice(0, 500), gws: new Set(), reply: !!p.ri };
        if (p.gw) m.gws.add(p.gw);
        st.msgs.set(key, m);
      }
      if (j.last_id && !st.last) st.last = j.last_id;
      for (const [k, m] of st.msgs) if (now - m.t > 7 * 86400) st.msgs.delete(k);
      while (st.msgs.size > 400) st.msgs.delete(st.msgs.keys().next().value);
      st.ok = now; st.err = null;
    } catch (e) { st.err = e.message.slice(0, 80); log('malla chat', id, e.message); }
  }));
  publishMalla();
}
async function mallaStats() {
  await Promise.all([...MALLA, ...PT35].map(async ([id, , base]) => {
    const st = mallaState[id] || (mallaState[id] = { last: 0, msgs: new Map(), stats: null });
    try {
      const j = (await get(`${base}/api/stats`, { timeout: 30000 })).body;
      st.stats = { active24h: j.active_nodes_24h, nodes: j.total_nodes, packets: j.total_packets, recent: j.recent_packets,
        rssi: j.avg_rssi != null ? Math.round(j.avg_rssi * 10) / 10 : null, snr: j.avg_snr != null ? Math.round(j.avg_snr * 10) / 10 : null, at: sec(Date.now()) };
    } catch (e) { log('malla stats', id, e.message); }
  }));
  publishMalla();
}
function publishMalla() {
  publishMallaGroup('malla', MALLA);
  publishMallaGroup('pt35', [...PT35, PT35_MM]);
}
function publishMallaGroup(feed, list) {
  const now = sec(Date.now());
  const sites = {};
  for (const [id, name, url] of list) {
    const st = mallaState[id] || {};
    const all = st.msgs ? [...st.msgs.values()].sort((a, b) => a.t - b.t) : [], msgs = all.slice(-150);
    sites[id] = { name, url, up: !!st.ok && now - st.ok < 300, stats: st.stats || null,
      chat24h: all.filter(m => now - m.t < 86400).length,
      messages: msgs.map(m => ({ t: m.t, from: m.from, short: m.short, chan: m.ch, text: m.text, heard: m.gws.size, reply: m.reply || undefined })) };
  }
  publish(feed, { updated: now, sites });
}

// PT35 MeshMonitor: its public (no sign-in) unified message feed, channel messages only.
async function pt35Monitor() {
  const [id, , base] = PT35_MM, now = sec(Date.now());
  const st = mallaState[id] || (mallaState[id] = { last: 0, msgs: new Map(), stats: null });
  try {
    const rows = (await get(`${base}/api/unified/messages?limit=300`, { timeout: 25000 })).body;
    for (const m of Array.isArray(rows) ? rows : []) {
      if (!isChannelMsg(m) || !m.text || (m.emoji && m.replyId)) continue;             // DMs and reactions
      const key = m.dedupKey || String(m.packetId);
      st.msgs.set(key, { t: Math.round((m.timestamp || m.createdAt) / 1000), from: m.fromNodeLongName || m.fromNodeId || '?', short: m.fromNodeShortName || '',
        ch: m.channelName || String(m.channel ?? ''), text: String(m.text).slice(0, 500), gws: new Set((m.receptions || []).map(r => r.sourceName || r.sourceId)), reply: !!m.replyId });
    }
    for (const [k, m] of st.msgs) if (now - m.t > 7 * 86400) st.msgs.delete(k);
    while (st.msgs.size > 400) { const oldest = [...st.msgs.entries()].sort((a, b) => a[1].t - b[1].t)[0]; st.msgs.delete(oldest[0]); }
    const day = [...st.msgs.values()].filter(m => now - m.t < 86400);
    st.stats = { mm: true, senders24h: new Set(day.map(m => m.from)).size, channels24h: new Set(day.map(m => m.ch)).size, at: now };
    st.ok = now; st.err = null;
  } catch (e) { st.err = e.message.slice(0, 80); log('pt35 monitor', e.message); }
  publishMalla();
}

/* ---------------- YYC MeshMonitor: unified messages from all its sources ---------------- */
// a channel message: Meshtastic broadcast (to !ffffffff) or a MeshCore channel post (to 0, from "channel-N")
const isChannelMsg = m => m.toNodeNum === 4294967295 || (m.toNodeNum === 0 && /^channel-/.test(String(m.fromNodeId || '')));
// Its public (no sign-in) API: /api/unified/messages merges every source's channel messages, with which
// sources heard each one; /api/unified/channels lists every channel and how many sources carry it.
// Each minute: the latest 100 messages overall, plus 2 channels in rotation (their 20 newest), so every
// channel in the menu has messages (a full sweep takes about half an hour). Channel list every 10 minutes.
const UNI_BASE = 'https://yycmeshview.meshmonitoring.com';
const uni = loadState('unified.json', { msgs: {}, chans: [], rot: 0, chansAt: 0 });   // msgs: dedupKey -> message
uni.chans = uni.chans || []; uni.rot = uni.rot || 0;
if (uni.v !== 2) { uni.v = 2; uni.done = {}; }   // MeshCore channels were skipped before: sweep again
let uniOk = 0, uniSources = null;
function uniAdd(rows) {
  for (const m of Array.isArray(rows) ? rows : []) {
    if (!isChannelMsg(m) || !m.text || (m.emoji && m.replyId)) continue;                // DMs and reactions
    const key = m.dedupKey || String(m.packetId);
    const srcs = [...new Set((m.receptions || []).map(r => r.sourceName).filter(Boolean))];
    const old = uni.msgs[key];
    uni.msgs[key] = { t: Math.round((m.timestamp || m.createdAt) / 1000), from: m.fromNodeLongName || m.fromNodeId || '?', short: m.fromNodeShortName || '',
      chan: m.channelName || String(m.channel ?? ''), text: String(m.text).slice(0, 500), src: old ? [...new Set([...old.src, ...srcs])] : srcs, reply: m.replyId ? 1 : undefined };
  }
}
async function unified() {
  const now = sec(Date.now());
  const q = (path, t) => get(`${UNI_BASE}${path}`, { timeout: t || 40000 }).then(r => r.body);
  try { uniAdd(await q('/api/unified/messages?limit=100')); uniOk = now; } catch (e) { log('unified', e.message); }
  try {
    if (!uni.chans.length || now - uni.chansAt > 600) {
      const c = await q('/api/unified/channels', 20000);
      uni.chans = (c || []).map(x => [x.name, (x.sources || []).length]); uni.chansAt = now;
    }
  } catch (e) { log('unified channels', e.message); }
  // channel rotation: channels never fetched go first, 6 a minute; after that 2 a minute
  uni.done = uni.done || {};
  const fresh = uni.chans.map(c => c[0]).filter(c => !uni.done[c]);
  const batch = fresh.length ? fresh.slice(0, 6) : [0, 1].map(() => { const c = uni.chans[uni.rot % uni.chans.length][0]; uni.rot = (uni.rot + 1) % uni.chans.length; return c; });
  for (const name of uni.chans.length ? batch : []) {
    try { const rows = await q(`/api/unified/messages?channel=${encodeURIComponent(name)}&limit=20`, 25000); uniAdd(rows); uni.done[name] = now; uni.lastCh = [name, Array.isArray(rows) ? rows.length : typeof rows]; } catch (e) { log('unified channel', name, e.message); }
  }
  try {
    if (!uniSources || now - uniSources.at > 600) {
      const s = (await q('/api/sources', 20000)) || [];
      uniSources = { at: now, enabled: s.filter(x => x.enabled).length };
    }
  } catch (e) { /* keep the last count */ }
  // keep: the last 7 days, and the 20 newest of every channel however old
  const byChan = {};
  for (const [k, m] of Object.entries(uni.msgs)) (byChan[m.chan] = byChan[m.chan] || []).push([k, m]);
  for (const list of Object.values(byChan)) {
    list.sort((x, y) => y[1].t - x[1].t);
    list.forEach(([k, m], i) => { if (i >= 20 && now - m.t > 7 * 86400) delete uni.msgs[k]; });
  }
  saveState('unified.json', uni);
  const all = Object.values(uni.msgs).sort((x, y) => x.t - y.t), day = all.filter(m => now - m.t < 86400);
  const channels = uni.chans.map(([name, n]) => [name, n]);
  publish('unified', { updated: now, up: !!uniOk && now - uniOk < 300, url: UNI_BASE + '/unified/messages', channels, sweep: { done: Object.keys(uni.done || {}).length, of: uni.chans.length, last: uni.lastCh || null },
    stats: { chat24h: day.length, senders24h: new Set(day.map(m => m.from)).size, channels24h: new Set(day.map(m => m.chan)).size,
      sources: uniSources ? uniSources.enabled : null, heardBy24h: new Set(day.flatMap(m => m.src)).size },
    messages: all.slice(-200) });
  const per = {};
  for (const m of all) (per[m.chan] = per[m.chan] || []).push(m);
  for (const c of Object.keys(per)) per[c] = per[c].slice(-30);
  publish('unifiedch', { updated: now, channels: per });                                  // loaded only when a channel is picked
}

/* ---------------- Potato Mesh YYC (Meshtastic + MeshCore) ---------------- */
// Its public API. Each minute: /api/stats and the latest 200 messages; every 5 minutes: /api/stats/activity
// (packets per hour) and /api/nodes (names, roles, last heard). Channel messages only. Node positions are
// never copied into the hub's feed.
const POTATO = 'https://potato.meshradionetworks.com';
const pot = loadState('potato.json', { msgs: {}, names: {}, nodes: [], activity: [], t: {} });
let potStats = null, potOk = 0;
async function potato() {
  const now = sec(Date.now()), q = (path, t) => get(POTATO + path, { timeout: t || 30000 }).then(r => r.body);
  try { potStats = await q('/api/stats', 15000); potOk = now; } catch (e) { log('potato stats', e.message); }
  if (!pot.t.nodes || now - pot.t.nodes >= 300) try {
    const nodes = await q('/api/nodes?limit=1000', 45000);
    pot.names = {};
    for (const n of nodes || []) pot.names[n.node_id] = [n.long_name || '', n.short_name || ''];
    pot.nodes = (nodes || []).filter(n => n.last_heard).sort((x, y) => y.last_heard - x.last_heard).slice(0, 40).map(n => ({
      name: n.long_name || n.node_id, short: n.short_name || '', role: n.role || '', hw: n.hw_model || '', proto: n.protocol || '',
      hops: n.hops_away ?? null, batt: n.battery_level ?? null, snr: n.snr ?? null, last: n.last_heard }));
    pot.byProto = {}; for (const n of nodes || []) if (n.last_heard && now - n.last_heard < 86400) pot.byProto[n.protocol || '?'] = (pot.byProto[n.protocol || '?'] || 0) + 1;
    pot.roles = {}; for (const n of nodes || []) if (n.last_heard && now - n.last_heard < 86400 && n.role) pot.roles[n.role] = (pot.roles[n.role] || 0) + 1;
    pot.t.nodes = now;
  } catch (e) { pot.t.nodes = now - 240; log('potato nodes', e.message); }
  if (!pot.t.act || now - pot.t.act >= 300) try {
    pot.activity = ((await q('/api/stats/activity', 20000)) || []).map(b => [b.bucket_start, b.meshtastic || 0, b.meshcore || 0]); pot.t.act = now;
  } catch (e) { log('potato activity', e.message); }
  try {
    for (const m of (await q('/api/messages?limit=200', 30000)) || []) {
      if (m.to_id !== '^all' || !m.text || m.portnum !== 'TEXT_MESSAGE_APP') continue;          // channel messages only
      const nm = pot.names[m.from_id] || [];
      pot.msgs[m.id] = { t: m.rx_time, from: nm[0] || m.from_id, short: nm[1] || '', chan: m.channel_name || ('Channel ' + m.channel),
        proto: m.protocol || '', text: String(m.text).slice(0, 500), hops: m.hops ?? null };
    }
  } catch (e) { log('potato messages', e.message); }
  // keep 7 days, at most 1500
  let keys = Object.keys(pot.msgs).sort((x, y) => pot.msgs[x].t - pot.msgs[y].t);
  for (const k of keys) if (now - pot.msgs[k].t > 7 * 86400) delete pot.msgs[k];
  keys = Object.keys(pot.msgs).sort((x, y) => pot.msgs[x].t - pot.msgs[y].t);
  for (const k of keys.slice(0, Math.max(0, keys.length - 1500))) delete pot.msgs[k];
  saveState('potato.json', pot);
  const all = Object.values(pot.msgs).sort((x, y) => x.t - y.t), day = all.filter(m => now - m.t < 86400);
  const chans = {}; for (const m of day) { const k = m.proto + '|' + m.chan; chans[k] = (chans[k] || 0) + 1; }
  const pick = o => o ? { nodes: o.nodes, messages: o.messages, telemetry: o.telemetry, packets: o.packets } : null;
  publish('potato', { updated: now, up: !!potOk && now - potOk < 300, url: POTATO,
    stats: potStats ? { total: pick(potStats.total), meshtastic: pick(potStats.meshtastic), meshcore: pick(potStats.meshcore) } : null,
    activity: pot.activity, roles: pot.roles || {}, nodes: pot.nodes,
    channels: Object.entries(chans).sort((x, y) => y[1] - x[1]).map(([k, n]) => { const [proto, chan] = k.split('|'); return [proto, chan, n]; }),
    messages: all.slice(-250) });
}

/* ---------------- Mesh RF Gateway public history ---------------- */
// The history page lists times in Alberta time (UTC-6 all year).
const unesc = t => t.replace(/<[^>]+>/g, '').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/\s+/g, ' ').trim();
async function meshrf() {
  let html;
  try { html = (await get(env.MESHRF_HISTORY || 'https://meshrf.meshmonitoring.com/history', { json: false, timeout: 20000 })).body; }
  catch (e) { log('meshrf failed', e.message); return; }
  const tbody = html.slice(html.indexOf('<tbody>'), html.indexOf('</tbody>'));
  const rows = [];
  for (const m of tbody.matchAll(/<tr>([\s\S]*?)<\/tr>/g)) {
    const td = [...m[1].matchAll(/<td>([\s\S]*?)<\/td>/g)].map(x => unesc(x[1]));
    if (td.length < 6) continue;
    const [time, outcome, chan, sender, , text] = td;
    const t = Date.parse(time.replace(' ', 'T') + '-06:00');
    rows.push({ t: isNaN(t) ? null : sec(t), outcome, chan: chan.replace(/\s/g, ''), from: sender, text, data: /^FRW\d /.test(text) });
  }
  const injected = rows.filter(r => r.outcome === 'injected');
  const now = Date.now();
  publish('meshrf', { updated: sec(now), shownOnPage: rows.length,
    injectedLastHour: injected.filter(r => r.t && now / 1000 - r.t < 3600).length,
    latest: injected.slice(0, 40) });
}

/* ---------------- server and schedule ---------------- */
http.createServer((req, res) => {
  const m = req.url.split('?')[0].match(/^\/stats\/([a-z0-9]+)\.json$/);
  if (m && feeds[m[1]]) {
    res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex' });
    return res.end(feeds[m[1]]);
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('not found');
}).listen(8080, () => log('listening'));

const every = (fn, ms, name) => { let busy = false; const run = async () => { if (busy) return; busy = true; try { await fn(); } catch (e) { log(name, 'error', e.message); } busy = false; }; run(); setInterval(run, ms); };
// first broker reading 20 s after start, so the Mesh RF Gateway login has finished (no false 'offline' on restarts)
setTimeout(() => every(brokers, 60000, 'brokers'), 20000);
every(status, 60000, 'status');
every(meshrf, 60000, 'meshrf');
every(meshdash, 120000, 'meshdash');
every(meshcore, 120000, 'meshcore');
every(meshcoreChat, 120000, 'meshcoreChat');
every(meshcoreStats, 300000, 'meshcoreStats');
every(observers, 60000, 'observers');
every(meshmapper, 300000, 'meshmapper');
every(mallaChat, 60000, 'mallaChat');
every(mallaStats, 300000, 'mallaStats');
every(pt35Monitor, 60000, 'pt35Monitor');
every(unified, 60000, 'unified');
every(potato, 60000, 'potato');
setInterval(readSites, 30 * 60000);
