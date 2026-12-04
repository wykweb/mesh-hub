# Mesh Monitoring Hub

One page for every Mesh Monitoring site: a signal map of all the dashboards, maps, Lagoons and analyzers, live MQTT broker health graphs, a searchable site list and a live wall of embedded views.

- Live: https://hub.meshmonitoring.com (also https://meshhub.meshmonitoring.com)
- Embed widgets: https://hub.meshmonitoring.com/embed/

## What's in here

| Path | What it is |
|---|---|
| `public/index.html` | The hub page (signal map, broker health, site list, live wall) |
| `public/embed/index.html` | The Embed widgets page with copy-paste code |
| `public/embed/brokers.html` | Embeddable MQTT broker health widget |
| `public/embed/map.html` | Embeddable signal map widget |
| `stats/stats.js` | Collector behind `/stats/brokers.json` (runs as its own container) |
| `deploy/docker-compose.yml` | How the VPS serves `public/` |

## How it's deployed

The `meshhub` project on the VPS runs two containers:

- **sync** clones this repo and pulls `main` every 2 minutes.
- **web** (nginx) serves `public/` behind Traefik.

So a push to `main` is live within about 2 minutes, with no redeploy.

Two paths on the same hosts are served by other containers:

- `/assets/` (logo and favicon) by `meshhub-assets`.
- `/stats/brokers.json` by `meshhub-stats`, which runs `stats/stats.js`. It reads the broker addresses from its environment on the server, never from this repo.

## Adding a site

Add an entry to the `S` list near the top of the script in `public/index.html` (id, kind, name, short label, URL, group, networks, area, description). Mirror the entry in the `S` list in `public/embed/map.html` so the embeddable map shows it too.

## Rules for this repo

This repo is public. Keep logins, passwords, API keys, tokens and private broker or home addresses out of it. Those live only in the server's environment settings.
