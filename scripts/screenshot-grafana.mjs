#!/usr/bin/env node
// Captures the provisioned Grafana dashboard to docs/evidence/grafana.png using headless Chromium + CDP.
// Usage: node scripts/screenshot-grafana.mjs [outfile]
// Requires: chromium installed (CHROME_BIN override), stack running with Caddy on :8080.
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

const OUT = process.argv[2] || 'docs/evidence/grafana.png';
const BASE = (process.env.GRAFANA_BASE || 'http://localhost:8080').replace(/\/$/, '');
const USER = process.env.GRAFANA_ADMIN_USER || 'admin';
const PASS = process.env.GRAFANA_ADMIN_PASSWORD || 'blinkut-admin';
const CHROME = process.env.CHROME_BIN || '/snap/bin/chromium';
const PORT = Number(process.env.CDP_PORT || 9222);
const DASHBOARD = process.env.GRAFANA_DASHBOARD || 'd/blinkut-overview?orgId=1&from=now-30m&to=now&kiosk';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function login() {
  const res = await fetch(`${BASE}/grafana/login`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ user: USER, password: PASS }),
  });
  if (!res.ok) throw new Error(`grafana login failed: HTTP ${res.status} ${await res.text()}`);
  return res.headers.getSetCookie().map((raw) => {
    const [pair, ...attrs] = raw.split(';').map((s) => s.trim());
    const idx = pair.indexOf('=');
    const attrsLower = attrs.map((a) => a.toLowerCase());
    return {
      name: pair.slice(0, idx),
      value: pair.slice(idx + 1),
      path: '/grafana',
      httpOnly: attrsLower.includes('httponly'),
      sameSite: 'Lax',
    };
  });
}

async function main() {
  const cookies = await login();
  const chrome = spawn(CHROME, [
    '--headless=new',
    '--no-sandbox',
    '--disable-gpu',
    '--disable-dev-shm-usage',
    '--hide-scrollbars',
    `--remote-debugging-port=${PORT}`,
    `--user-data-dir=/tmp/opencode/chrome-grafana-${Date.now()}`,
    'about:blank',
  ], { stdio: 'ignore' });

  try {
    let version = null;
    for (let i = 0; i < 50 && !version; i++) {
      try {
        const r = await fetch(`http://127.0.0.1:${PORT}/json/version`);
        if (r.ok) version = await r.json();
      } catch {
        await sleep(300);
      }
    }
    if (!version) throw new Error('chromium DevTools endpoint did not start');
    const targetRes = await fetch(`http://127.0.0.1:${PORT}/json/new?about:blank`, { method: 'PUT' });
    const target = await targetRes.json();
    const ws = new WebSocket(target.webSocketDebuggerUrl);
    await new Promise((resolve, reject) => {
      ws.addEventListener('open', resolve, { once: true });
      ws.addEventListener('error', reject, { once: true });
    });
    let nextId = 1;
    const pending = new Map();
    ws.addEventListener('message', (ev) => {
      const msg = JSON.parse(ev.data);
      if (msg.id && pending.has(msg.id)) {
        const { resolve, reject } = pending.get(msg.id);
        pending.delete(msg.id);
        if (msg.error) reject(new Error(msg.error.message));
        else resolve(msg.result);
      }
    });
    const send = (method, params = {}) =>
      new Promise((resolve, reject) => {
        const id = nextId++;
        pending.set(id, { resolve, reject });
        ws.send(JSON.stringify({ id, method, params }));
      });

    await send('Network.enable');
    await send('Page.enable');
    for (const c of cookies) {
      await send('Network.setCookie', { ...c, domain: 'localhost', secure: false });
    }
    await send('Emulation.setDeviceMetricsOverride', { width: 1680, height: 1150, deviceScaleFactor: 1, mobile: false });
    await send('Page.navigate', { url: `${BASE}/grafana/${DASHBOARD}` });
    await sleep(11000);
    const title = await send('Runtime.evaluate', { expression: 'document.title', returnByValue: true });
    const shot = await send('Page.captureScreenshot', { format: 'png', captureBeyondViewport: false });
    fs.mkdirSync(path.dirname(OUT), { recursive: true });
    fs.writeFileSync(OUT, Buffer.from(shot.data, 'base64'));
    console.log(`wrote ${OUT} (${(fs.statSync(OUT).size / 1024).toFixed(0)} KiB) title="${title?.result?.value ?? ''}"`);
    ws.close();
  } finally {
    chrome.kill('SIGKILL');
  }
}

main().catch((err) => {
  console.error(`screenshot failed: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
});
