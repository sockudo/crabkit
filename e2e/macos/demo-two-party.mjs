#!/usr/bin/env node
// Two-party browser demo on a locally built crabkit (SCN-MAC-DEMO-1).
//
// Serves demo/ with 'php -S localhost:8080' (CRABKIT_URL=ws://localhost:7880),
// starts 'crabkit --dev' unless one already answers on :7880, and joins two
// Chromium contexts with fake camera and microphone through demo/index.html.
// Passes when RoomService ListParticipants lists both identities with one
// audio and one video track each, and on each page the remote video
// framesDecoded and audio bytesReceived grow between two getStats samples
// 3 s apart.
//
//   node e2e/macos/demo-two-party.mjs
//   node e2e/macos/demo-two-party.mjs --negative different-room
//
// --negative different-room: the second participant joins another room;
// passes only when ListParticipants for the demo room lists one participant
// and neither page receives remote tracks or media.
//
// Evidence (screenshots, JSON) goes to
// .kbd-orchestrator/phases/macos-platform-support/evidence/demo/.
// Needs network access: npm (first run) and livekit-client from the CDN.
// Browsers are installed under $PLAYWRIGHT_BROWSERS_PATH (default: a
// directory in the system temp dir).
import { spawn, spawnSync } from 'node:child_process';
import { createHmac } from 'node:crypto';
import { existsSync, mkdirSync, openSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, '..', '..');
const SERVER = 'http://localhost:7880';
const WS_URL = 'ws://localhost:7880';
const DEMO = 'http://localhost:8080';
const API_KEY = 'devkey';
const API_SECRET = 'secret';
const SAMPLE_GAP_MS = 3000;
const OVERALL_TIMEOUT_MS = 240_000;
const evidenceDir = join(root, '.kbd-orchestrator', 'phases', 'macos-platform-support', 'evidence', 'demo');

let negative = null;
const argv = process.argv.slice(2);
for (let i = 0; i < argv.length; i++) {
  if (argv[i] === '--negative' && argv[i + 1] === 'different-room') {
    negative = argv[++i];
  } else {
    console.error('usage: node e2e/macos/demo-two-party.mjs [--negative different-room]');
    process.exit(2);
  }
}
const prefix = negative ? 'negative-' : '';

const children = [];
let browser = null;
const log = (...a) => console.log('[demo]', ...a);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function cleanup() {
  for (const c of children) {
    if (c.exitCode === null && c.signalCode === null) c.kill('SIGTERM');
  }
}
process.on('SIGINT', () => { cleanup(); process.exit(130); });
process.on('SIGTERM', () => { cleanup(); process.exit(143); });
setTimeout(() => { log(OVERALL_TIMEOUT_MS + ' ms overall timeout'); cleanup(); process.exit(1); }, OVERALL_TIMEOUT_MS).unref();

async function reachable(url) {
  try {
    await fetch(url, { signal: AbortSignal.timeout(1000) });
    return true;
  } catch {
    return false;
  }
}

async function waitUntil(what, fn, timeoutMs, everyMs = 250) {
  const end = Date.now() + timeoutMs;
  let lastErr = null;
  while (Date.now() < end) {
    try {
      const v = await fn();
      if (v) return v;
    } catch (e) {
      lastErr = e;
    }
    await sleep(everyMs);
  }
  throw new Error('timed out after ' + timeoutMs + ' ms waiting for ' + what + (lastErr ? ' (' + lastErr.message + ')' : ''));
}

function start(cmd, args, opts, logName) {
  const fd = openSync(join(evidenceDir, logName), 'w');
  const c = spawn(cmd, args, { ...opts, stdio: ['ignore', fd, fd] });
  c.on('error', (e) => log(cmd + ': ' + e.message));
  children.push(c);
  return c;
}

function adminToken(room) {
  const b64 = (o) => Buffer.from(JSON.stringify(o)).toString('base64url');
  const now = Math.floor(Date.now() / 1000);
  const h = b64({ alg: 'HS256', typ: 'JWT' });
  const p = b64({ iss: API_KEY, sub: 'e2e-demo-admin', nbf: now - 10, exp: now + 600, video: { roomAdmin: true, room } });
  const s = createHmac('sha256', API_SECRET).update(h + '.' + p).digest('base64url');
  return h + '.' + p + '.' + s;
}

async function listParticipants(room) {
  const res = await fetch(SERVER + '/twirp/livekit.RoomService/ListParticipants', {
    method: 'POST',
    headers: { 'content-type': 'application/json', authorization: 'Bearer ' + adminToken(room) },
    body: JSON.stringify({ room }),
  });
  const text = await res.text();
  if (!res.ok) throw new Error('ListParticipants ' + res.status + ': ' + text);
  return JSON.parse(text).participants ?? [];
}

// TrackType: AUDIO = 0, VIDEO = 1 (proto3 JSON may omit the zero value)
function trackKinds(p) {
  let audio = 0;
  let video = 0;
  for (const t of p.tracks ?? []) {
    const type = t.type ?? 'AUDIO';
    if (type === 'AUDIO' || type === 0) audio++;
    else if (type === 'VIDEO' || type === 1) video++;
  }
  return { audio, video };
}

const hasOneOfEach = (p) => { const k = trackKinds(p); return k.audio === 1 && k.video === 1; };

async function loadChromium() {
  if (!existsSync(join(here, 'node_modules', 'playwright'))) {
    log('installing playwright (npm ci in e2e/macos)');
    const r = spawnSync('npm', ['ci', '--no-audit', '--no-fund'], { cwd: here, stdio: 'inherit' });
    if (r.status !== 0) throw new Error('npm ci failed');
  }
  process.env.PLAYWRIGHT_BROWSERS_PATH ||= join(tmpdir(), 'crabkit-e2e-playwright');
  const r = spawnSync(process.execPath, [join(here, 'node_modules', 'playwright', 'cli.js'), 'install', 'chromium'], {
    cwd: here, stdio: 'inherit', env: process.env,
  });
  if (r.status !== 0) throw new Error('playwright install chromium failed');
  return (await import('playwright')).chromium;
}

// every RTCPeerConnection the page creates, whatever the SDK keeps internally
function capturePeerConnections() {
  const Orig = window.RTCPeerConnection;
  window.__pcs = [];
  window.RTCPeerConnection = class extends Orig {
    constructor(...args) {
      super(...args);
      window.__pcs.push(this);
    }
  };
}

// runs in the page: inbound-rtp totals over all peer connections
async function pageSample() {
  const pcs = new Set(window.__pcs || []);
  const m = room?.engine?.pcManager;
  for (const t of [m?.subscriber, m?.publisher]) if (t?.pc) pcs.add(t.pc);
  let framesDecoded = 0;
  let audioBytesReceived = 0;
  let videoReports = 0;
  let audioReports = 0;
  for (const pc of pcs) {
    if (pc.connectionState === 'closed') continue;
    const report = await pc.getStats();
    report.forEach((s) => {
      if (s.type !== 'inbound-rtp') return;
      if (s.kind === 'video') { videoReports++; framesDecoded += s.framesDecoded ?? 0; }
      if (s.kind === 'audio') { audioReports++; audioBytesReceived += s.bytesReceived ?? 0; }
    });
  }
  const remotes = [...room.remoteParticipants.values()];
  return {
    at: Date.now(),
    peerConnections: pcs.size,
    framesDecoded,
    audioBytesReceived,
    videoReports,
    audioReports,
    remoteParticipants: remotes.map((p) => p.identity),
    remoteTracks: remotes.reduce((n, p) => n + (p.trackPublications?.size ?? 0), 0),
  };
}

async function joinDemo(page, roomName, name) {
  await page.goto(DEMO + '/index.html');
  await page.waitForFunction(() => typeof LivekitClient !== 'undefined', null, { timeout: 30_000 });
  await page.fill('#room', roomName);
  await page.fill('#name', name);
  await page.click('#joinBtn');
  await page.waitForFunction(() => {
    const s = document.getElementById('status').textContent;
    return s.startsWith('connected to') || s.startsWith('failed');
  }, null, { timeout: 30_000 });
  const status = await page.textContent('#status');
  if (!status.startsWith('connected to')) throw new Error(name + ' could not join: ' + status);
  await page.waitForFunction(
    () => room.localParticipant.isCameraEnabled && room.localParticipant.isMicrophoneEnabled,
    null, { timeout: 30_000 },
  );
  return page.evaluate(() => room.localParticipant.identity);
}

async function main(ev) {
  mkdirSync(evidenceDir, { recursive: true });

  if (await reachable(SERVER + '/')) {
    log('using the crabkit already answering on ' + SERVER);
    ev.server = 'existing';
  } else {
    const bin = join(root, 'target', process.env.PROFILE || 'debug', 'crabkit');
    if (!existsSync(bin)) throw new Error(bin + ' not built');
    const env = { ...process.env };
    delete env.LIVEKIT_CONFIG;
    start(bin, ['--dev'], { env }, prefix + 'crabkit.log');
    await waitUntil('crabkit on ' + SERVER, () => reachable(SERVER + '/'), 15_000);
    ev.server = 'started';
  }

  if (await reachable(DEMO + '/')) throw new Error('something already listens on ' + DEMO + '; stop it first');
  start('php', ['-S', 'localhost:8080', '-t', join(root, 'demo')], { env: { ...process.env, CRABKIT_URL: WS_URL } }, prefix + 'php.log');
  const probe = await waitUntil('php -S on ' + DEMO, async () => {
    const r = await fetch(DEMO + '/token.php?room=probe&name=probe', { signal: AbortSignal.timeout(1000) });
    return r.ok ? r.json() : null;
  }, 15_000);
  if (probe.url !== WS_URL) throw new Error('token.php returned url ' + probe.url + ', want ' + WS_URL + ' (CRABKIT_URL override)');

  const chromium = await loadChromium();
  browser = await chromium.launch({
    args: ['--use-fake-ui-for-media-stream', '--use-fake-device-for-media-stream', '--autoplay-policy=no-user-gesture-required'],
  });

  const room = 'macdemo-' + Date.now();
  const names = ['alice', 'bob'];
  const rooms = negative ? [room, room + '-other'] : [room, room];
  ev.expected = names.map((name, i) => ({ name, room: rooms[i], publishes: ['audio', 'video'] }));
  log('expected', JSON.stringify(ev.expected));

  const pages = [];
  const identities = [];
  for (let i = 0; i < names.length; i++) {
    const context = await browser.newContext({ permissions: ['camera', 'microphone'], viewport: { width: 1280, height: 720 } });
    await context.addInitScript(capturePeerConnections);
    const page = await context.newPage();
    page.on('console', (m) => { if (m.type() === 'error') log(names[i] + ' console: ' + m.text()); });
    identities.push(await joinDemo(page, rooms[i], names[i]));
    pages.push(page);
  }
  ev.identities = identities;
  log('joined as', identities.join(', '));
  identities.forEach((id, i) => {
    if (!id.startsWith(names[i] + '-')) throw new Error('identity ' + id + ' does not belong to ' + names[i]);
  });

  if (!negative) {
    ev.listParticipants = await waitUntil('both participants with one audio and one video track', async () => {
      const ps = await listParticipants(room);
      const ok = ps.length === 2 && identities.every((id) => ps.some((p) => p.identity === id && hasOneOfEach(p)));
      return ok ? ps : null;
    }, 30_000, 500);
    await Promise.all(pages.map((page, i) => waitUntil(names[i] + ' receiving remote audio and video', async () => {
      const s = await page.evaluate(pageSample);
      return s.videoReports > 0 && s.audioReports > 0 && s.framesDecoded > 0;
    }, 30_000, 500)));
  } else {
    ev.listParticipants = await waitUntil('each participant publishing in its own room', async () => {
      const [a, b] = await Promise.all([listParticipants(rooms[0]), listParticipants(rooms[1])]);
      const ok = a.some((p) => p.identity === identities[0] && hasOneOfEach(p))
        && b.some((p) => p.identity === identities[1] && hasOneOfEach(p));
      return ok ? { [rooms[0]]: a, [rooms[1]]: b } : null;
    }, 30_000, 500);
    await sleep(5000); // time for anything to leak across rooms
  }

  const first = await Promise.all(pages.map((p) => p.evaluate(pageSample)));
  await sleep(SAMPLE_GAP_MS);
  const second = await Promise.all(pages.map((p) => p.evaluate(pageSample)));
  ev.samples = names.map((name, i) => ({ name, first: first[i], second: second[i] }));

  await Promise.all(pages.map((page, i) => page.screenshot({ path: join(evidenceDir, prefix + names[i] + '.png') })));

  const checks = [];
  const check = (what, ok, detail) => { checks.push({ what, ok, detail }); log((ok ? 'ok   ' : 'FAIL ') + what + (detail ? ': ' + detail : '')); };
  if (!negative) {
    const ps = await listParticipants(room);
    ev.listParticipantsFinal = ps;
    check('ListParticipants lists exactly the two identities', ps.length === 2 && identities.every((id) => ps.some((p) => p.identity === id)),
      ps.map((p) => p.identity).join(', '));
    for (const id of identities) {
      const p = ps.find((x) => x.identity === id);
      check(id + ' has one audio and one video track', !!p && hasOneOfEach(p), p ? JSON.stringify(trackKinds(p)) : 'missing');
    }
    names.forEach((name, i) => {
      const [a, b] = [first[i], second[i]];
      check(name + ': remote video framesDecoded increases over ' + SAMPLE_GAP_MS + ' ms', b.framesDecoded > a.framesDecoded, a.framesDecoded + ' -> ' + b.framesDecoded);
      check(name + ': remote audio bytesReceived increases over ' + SAMPLE_GAP_MS + ' ms', b.audioBytesReceived > a.audioBytesReceived, a.audioBytesReceived + ' -> ' + b.audioBytesReceived);
    });
  } else {
    const ps = await listParticipants(room);
    ev.listParticipantsFinal = ps;
    check('ListParticipants for the demo room lists one participant', ps.length === 1 && ps[0].identity === identities[0],
      ps.map((p) => p.identity).join(', ') || 'none');
    names.forEach((name, i) => {
      const [a, b] = [first[i], second[i]];
      check(name + ': no remote participants or tracks', a.remoteParticipants.length === 0 && b.remoteParticipants.length === 0 && b.remoteTracks === 0,
        'participants ' + JSON.stringify(b.remoteParticipants) + ', tracks ' + b.remoteTracks);
      check(name + ': no inbound media', b.framesDecoded === 0 && b.audioBytesReceived === 0,
        'framesDecoded ' + b.framesDecoded + ', audio bytesReceived ' + b.audioBytesReceived);
    });
  }
  ev.checks = checks;
  return checks.every((c) => c.ok);
}

const ev = { scenario: 'SCN-MAC-DEMO-1', negative, startedAt: new Date().toISOString(), argv: process.argv.slice(1) };
let ok = false;
try {
  ok = await main(ev);
} catch (e) {
  ev.error = String(e?.stack || e);
  log('error: ' + (e?.message || e));
} finally {
  ev.result = ok ? 'PASS' : 'FAIL';
  ev.finishedAt = new Date().toISOString();
  try {
    mkdirSync(evidenceDir, { recursive: true });
    writeFileSync(join(evidenceDir, prefix + 'evidence.json'), JSON.stringify(ev, null, 2) + '\n');
  } catch (e) {
    log('could not write evidence: ' + e.message);
  }
  if (browser) await browser.close().catch(() => {});
  cleanup();
}
log(ev.result + (negative ? ' (negative: ' + negative + ')' : ''));
process.exit(ok ? 0 : 1);
