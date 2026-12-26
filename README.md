# Mesh Monitoring Hub

One page for every Mesh Monitoring site: a signal map of all the dashboards, maps, Lagoons and analyzers, live MQTT broker health graphs, a searchable site list and a live wall of embedded views.

- Live: https://hub.meshmonitoring.com (also https://meshhub.meshmonitoring.com)
- Embed widgets: https://hub.meshmonitoring.com/embed/

## What's in here

| Path | What it is |
|---|---|
| `public/index.html` | The hub page (signal map, broker health, site list, live wall) |
| `public/meshtail-banner.css`, `meshtail-logo.webp`, `blackout-comms-logo.webp` | The Meshtail app banner and the "Recommended Mesh Protocols & Mesh Firmware" strip above the menu on the hub page and the Embed widgets page (same HTML in both, change them together) |
| `public/embed/index.html` | The Embed widgets page with copy-paste code |
| `public/embed/brokers.html` | Embeddable MQTT broker health widget |
| `public/embed/map.html` | Embeddable signal map widget |
| `public/embed/status.html` | Site status board (up/down and 24 h uptime for every hub site) |
| `public/embed/chat.html` | Live mesh chat from MeshDash (YYC, Canadaverse, USA) |
| `public/embed/glance.html` | One network at a glance: nodes, gateways, packets per hour |
| `public/embed/talkers.html` | Top talkers on one network over 24 h |
| `public/embed/meshcore.html`, `observers.html` | MeshCore YYC repeaters, companions and rooms |
| `public/embed/meshrf.html` | Latest messages the Mesh RF Gateway put on air |
| `public/embed/badge.html` | One-line broker status badge |
| `public/embed/w.css`, `w.js` | Shared look and helpers for the widgets |
| `public/embed/tm.js` | Adds the ® to the first visible "Meshtastic" in each widget (Meshtastic trademark guidelines) |
| `stats/stats.js` | Collector behind `/stats/*.json`: brokers, chat, glance, status, meshcore, meshrf (runs as its own container) |
| `deploy/stats-compose.yml` | How the VPS runs the collector (it downloads `stats/stats.js` from this repo when it starts) |
| `deploy/docker-compose.yml` | How the VPS serves `public/` |

## How it's deployed

The `meshhub` project on the VPS runs two containers:

- **sync** clones this repo and pulls `main` every 2 minutes.
- **web** (nginx) serves `public/` behind Traefik.

So a push to `main` is live within about 2 minutes, with no redeploy.

Two paths on the same hosts are served by other containers:

- `/assets/` (logo and favicon) by `meshhub-assets`.
- `/stats/*.json` by `meshhub-stats`, which runs `stats/stats.js`. It reads the broker addresses from its environment on the server, never from this repo. After changing `stats/stats.js`, restart the `meshhub-stats` project so it downloads the new version.

## Adding a site

Add an entry to the `S` list near the top of the script in `public/index.html` (id, kind, name, short label, URL, group, networks, area, description). Mirror the entry in the `S` list in `public/embed/map.html` so the embeddable map shows it too.

## Rules for this repo

Meshtastic trademark guidelines: the hub page and the Embed widgets page carry the Meshtastic
attribution statement word for word in their footers, and the first mention of Meshtastic on
each page has the ®. Any new widget that mentions Meshtastic must load `tm.js`. Don't use
the Meshtastic logo or meshtastic.org/e/# channel links.

This repo is public. Keep logins, passwords, API keys, tokens and private broker or home addresses out of it. Those live only in the server's environment settings.

- `embed/observers.html` — every YYC MeshCore observer, green when online, grey when offline or paused, with a 24-hour hourly strip. Feed: `/stats/meshobservers.json` (every minute, from live.meshcore.ca).

- `embed/meshmapper.html` — MeshMapper YYC coverage map (MeshMapper's own read-only `embed.php` in a hub frame, with a colour key).
- `embed/meshmapper-ids.html` — MeshMapper's YYC repeater ID grid (`embed_repeaters.php`).
- `embed/leaderboard.html` — MeshMapper YYC leaderboard cards. Feed: `/stats/meshmapper.json`, read with MeshMapper's
  documented APIs. The key lives only in the meshhub-stats project environment on the server (`MESHMAPPER_KEY`), never here.
  Leaderboard hourly, observers every 30 min, repeaters every 6 h (repeaters need an integration key).
- `embed/malla.html` — the four Malla Meshtastic sites (YYC, Canadaverse, World, USA) with tabs: numbers and channel chat.
  Feed: `/stats/malla.json`, read every minute from each Malla's `/api/chat/messages` (stats every 5 min). Direct messages are dropped.
- `embed/pt35.html` — the PT35 sites: PT35 Malla YYC, Canada, USA and World plus the PT35 MeshMonitor, with tabs. Feed: `/stats/pt35.json`
  (Malla chat every minute and stats every 5 min as for the other Mallas; MeshMonitor from its public `/api/unified/messages`, every minute).
- `embed/unified.html` — YYC MeshMonitor unified messages: every source's channel chat merged, with source pills and a channel menu.
  Feed: `/stats/unified.json`, from its public `/api/unified/messages` (latest 100 each minute; keeps 7 days, up to 1,500).
- `embed/carto.html` — the live YYC MeshCore Carto map (cartoyyc.meshmonitoring.com) in a hub frame; options turn on repeater coverage (scopes), its window and mode.
- `embed/potato.html` — Potato Mesh YYC: overview (packets per hour, nodes, messages, telemetry by protocol), chat on every channel, recently heard nodes. Feed: `/stats/potato.json` from its public API (no node positions).
- `embed/mme.html` — the MME Grafana Main Dashboard (all nodes) in a hub frame, via mmeview.meshmonitoring.com: a proxy on the server that opens it as the public read-only guest viewer (its setup stays on the server, not in this repo).
- `embed/lagoon.html` — the Lagoon Chat Room big and full width (keeps the room's 13:8 shape) with an info strip underneath: name, 24-hour chat counts per network (from `/stats/glance.json`) and links.
