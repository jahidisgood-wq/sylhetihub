const express = require('express');
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const app = express();
const PORT = process.env.PORT || 3000;
app.disable('x-powered-by');
// Frontend is also served from https://sylhetihub.vercel.app (Vercel static),
// which calls this backend cross-origin. Allow that origin (and localhost dev)
// for API fetches. WebSocket upgrades are not CORS-gated and no origin check
// is done on /ws, so wss:// from the Vercel page connects as-is.
const CORS_ORIGINS = new Set(['https://sylhetihub.vercel.app']);
app.use((req, res, next) => {
  const origin = req.headers.origin;
  if (origin && (CORS_ORIGINS.has(origin) || /^http:\/\/(localhost|127\.0\.0\.1)(:\d+)?$/.test(origin))) {
    res.set('Access-Control-Allow-Origin', origin);
    res.set('Vary', 'Origin');
    res.set('Access-Control-Allow-Methods', 'GET, OPTIONS');
    res.set('Access-Control-Allow-Headers', 'Content-Type');
    if (req.method === 'OPTIONS') return res.sendStatus(204);
  }
  next();
});
app.use(express.json({ limit: '16kb' }));
app.use(express.static(path.join(__dirname, 'public'), { maxAge: '1h' }));
app.get('/health', (_req, res) => res.json({ ok: true, app: 'SylhetiHub', online: onlineCount(), waiting: queue.length }));
app.get('/api/online', (_req, res) => res.json({ online: onlineCount() }));

// Optional live GIPHY search. Without a key the client uses its curated set.
app.get('/api/gifs', async (req, res) => {
  const key = process.env.GIPHY_API_KEY;
  if (!key) return res.json({ source: 'curated', gifs: [] });
  const q = String(req.query.q || '').slice(0, 60).trim();
  const endpoint = q
    ? `https://api.giphy.com/v1/gifs/search?api_key=${encodeURIComponent(key)}&q=${encodeURIComponent(q)}&limit=24&rating=pg-13`
    : `https://api.giphy.com/v1/gifs/trending?api_key=${encodeURIComponent(key)}&limit=24&rating=pg-13`;
  try {
    const r = await fetch(endpoint);
    if (!r.ok) throw new Error('giphy ' + r.status);
    const data = await r.json();
    const gifs = (data.data || []).map(g => ({
      id: g.id, title: g.title || 'GIF',
      url: g.images?.fixed_height?.url || g.images?.original?.url,
      preview: g.images?.fixed_height_small?.url || g.images?.fixed_height?.url
    })).filter(g => g.url);
    res.json({ source: 'giphy', gifs });
  } catch (e) { res.json({ source: 'curated', gifs: [], error: 'giphy_unavailable' }); }
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });

const clients = new Map();      // id -> client
const byToken = new Map();      // resumeToken -> client (for reconnect grace)
const queue = [];               // waiting clients
const reports = [];             // in-memory only, capped
const LANGS = new Set(['Banglish', 'Sylheti', 'English']);
const RECONNECT_GRACE_MS = 15000;

function send(c, obj) { if (c && c.ws && c.ws.readyState === 1) c.ws.send(JSON.stringify(obj)); }
function onlineCount() { let n = 0; for (const c of clients.values()) if (c.ws && c.ws.readyState === 1) n++; return n; }
function broadcastOnline() { const online = onlineCount(); for (const c of clients.values()) send(c, { type: 'online', online }); }
function cleanText(s, max = 1000) { return String(s ?? '').replace(/\u0000/g, '').trim().slice(0, max); }
function validGifUrl(u) {
  try { const url = new URL(u); return url.protocol === 'https:' && /(^|\.)giphy\.com$/.test(url.hostname); }
  catch { return false; }
}
function removeFromQueue(c) { const i = queue.indexOf(c); if (i >= 0) queue.splice(i, 1); }

// Region (country only — IPs are never stored or shared)
function countryNameFor(code) {
  try { return new Intl.DisplayNames(['en'], { type: 'region' }).of(code) || code; }
  catch { return code; }
}
function cleanCountry(code, name) {
  const cc = String(code || '').trim().toUpperCase();
  if (!/^[A-Z]{2}$/.test(cc) || cc === 'XX' || cc === 'T1') return null;
  let nm = cleanText(name, 56).replace(/[<>"'`]/g, '').trim();
  if (!nm || !/[A-Za-z]/.test(nm)) nm = countryNameFor(cc);
  return { code: cc, name: nm };
}
function countryFromHeaders(req) {
  const h = req.headers || {};
  for (const key of ['cf-ipcountry', 'x-vercel-ip-country', 'x-country-code', 'x-geo-country', 'cloudfront-viewer-country']) {
    const c = cleanCountry(h[key]);
    if (c) return c;
  }
  return null;
}
function partnerInfo(c) {
  if (!c) return { lang: null, interests: [], country: null };
  return { lang: c.lang, interests: c.interests, country: c.country || null };
}
function applyClientCountry(c, m) {
  if (c.countryFromHeader) return; // trusted server header wins over client claim
  const incoming = m && typeof m.country === 'object' ? m.country : {};
  const cleaned = cleanCountry(incoming.code || m?.countryCode, incoming.name || m?.countryName);
  if (cleaned) c.country = cleaned;
}

function tryMatch() {
  while (queue.length >= 2) {
    const a = queue.shift(), b = queue.shift();
    if (!a.ws || a.ws.readyState !== 1) { if (b.ws?.readyState === 1) queue.unshift(b); continue; }
    if (!b.ws || b.ws.readyState !== 1) { queue.unshift(a); continue; }
    a.partner = b; b.partner = a; a.state = b.state = 'matched';
    a.roomId = b.roomId = crypto.randomUUID();
    send(a, { type: 'matched', roomId: a.roomId, online: onlineCount(), partner: partnerInfo(b) });
    send(b, { type: 'matched', roomId: b.roomId, online: onlineCount(), partner: partnerInfo(a) });
  }
  queue.forEach((c, i) => send(c, { type: 'waiting', position: i + 1, online: onlineCount() }));
}

function endMatch(c, { notifyPartner = true, reason = 'left' } = {}) {
  const p = c.partner;
  c.partner = null; c.roomId = null; if (c.state === 'matched') c.state = 'idle';
  if (p) {
    p.partner = null; p.roomId = null; if (p.state === 'matched') p.state = 'idle';
    if (notifyPartner) send(p, { type: 'stranger_left', reason });
  }
  return p;
}

function joinQueue(c) {
  if (c.state === 'matched' || queue.includes(c)) return;
  c.state = 'waiting'; queue.push(c);
  send(c, { type: 'waiting', position: queue.length, online: onlineCount() });
  tryMatch();
}

wss.on('connection', (ws, req) => {
  const c = {
    id: crypto.randomUUID(), token: crypto.randomUUID(), ws,
    state: 'idle', partner: null, roomId: null, lang: 'Banglish', interests: [],
    msgTimes: [], alive: true, disconnectTimer: null,
    country: countryFromHeaders(req), countryFromHeader: false
  };
  c.countryFromHeader = !!c.country;
  clients.set(c.id, c); byToken.set(c.token, c);
  send(c, { type: 'welcome', token: c.token, online: onlineCount(), country: c.country });
  broadcastOnline();

  ws.on('pong', () => { c.alive = true; });

  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m.type !== 'string') return;

    if (m.type === 'resume') {
      const old = byToken.get(String(m.token || ''));
      if (old && old !== c && old.state === 'matched' && old.partner) {
        clearTimeout(old.disconnectTimer);
        // move identity/state onto the new socket
        Object.assign(c, { partner: old.partner, roomId: old.roomId, state: 'matched', lang: old.lang, interests: old.interests, token: old.token, country: old.country || c.country, countryFromHeader: old.countryFromHeader || c.countryFromHeader });
        if (c.partner) c.partner.partner = c;
        byToken.set(c.token, c); clients.delete(old.id); broadcastOnline();
        send(c, { type: 'resumed', roomId: c.roomId, online: onlineCount(), partner: partnerInfo(c.partner) });
        send(c.partner, { type: 'stranger_reconnected' });
      } else send(c, { type: 'resume_failed' });
      return;
    }

    if (m.type === 'join') {
      if (m.ageConfirmed !== true) return send(c, { type: 'error', message: 'Adults only (18+).' });
      c.lang = LANGS.has(m.lang) ? m.lang : 'Banglish';
      c.interests = Array.isArray(m.interests) ? m.interests.map(x => cleanText(x, 24)).filter(Boolean).slice(0, 6) : [];
      applyClientCountry(c, m);
      joinQueue(c); return;
    }

    if (m.type === 'message' || m.type === 'gif') {
      if (!c.partner) return;
      const now = Date.now();
      c.msgTimes = c.msgTimes.filter(t => now - t < 10000);
      if (c.msgTimes.length >= 20) return send(c, { type: 'error', message: 'Slow down a bit.' });
      c.msgTimes.push(now);
      const quote = m.quote && typeof m.quote === 'object'
        ? { text: cleanText(m.quote.text, 200), mine: !!m.quote.mine } : null;
      if (m.type === 'gif') {
        if (!validGifUrl(m.url)) return send(c, { type: 'error', message: 'Invalid GIF.' });
        send(c.partner, { type: 'gif', url: m.url, title: cleanText(m.title, 80) || 'GIF', quote, at: now });
      } else {
        const text = cleanText(m.text, 1000);
        if (!text) return;
        send(c.partner, { type: 'message', text, quote, at: now });
      }
      return;
    }

    if (m.type === 'typing' || m.type === 'stop_typing') { if (c.partner) send(c.partner, { type: m.type }); return; }

    if (m.type === 'next') {           // leave current, find a new stranger
      applyClientCountry(c, m);
      removeFromQueue(c); endMatch(c, { reason: 'next' }); joinQueue(c); return;
    }
    if (m.type === 'leave') { removeFromQueue(c); endMatch(c, { reason: 'left' }); c.state = 'idle'; return; }

    if (m.type === 'report') {
      reports.push({ at: new Date().toISOString(), reason: cleanText(m.reason, 200) || 'unspecified', roomId: c.roomId });
      if (reports.length > 500) reports.shift();
      console.log('[report]', reports[reports.length - 1]);
      send(c, { type: 'reported' }); return;
    }
    if (m.type === 'ping') send(c, { type: 'pong', online: onlineCount() });
  });

  ws.on('close', () => {
    removeFromQueue(c); clients.delete(c.id); broadcastOnline();
    if (c.state === 'matched' && c.partner) {
      // weak-signal grace: hold the room briefly for a reconnect with the token
      send(c.partner, { type: 'stranger_weak_signal' });
      c.disconnectTimer = setTimeout(() => {
        if (c.partner) { endMatch(c, { reason: 'disconnected' }); }
        byToken.delete(c.token);
      }, RECONNECT_GRACE_MS);
    } else byToken.delete(c.token);
  });
  ws.on('error', () => {});
});

// heartbeat: drop dead sockets
setInterval(() => {
  for (const c of clients.values()) {
    if (!c.alive) { try { c.ws.terminate(); } catch {} continue; }
    c.alive = false; try { c.ws.ping(); } catch {}
  }
  broadcastOnline();
}, 30000).unref();

server.listen(PORT, '0.0.0.0', () => console.log(`SylhetiHub listening on ${PORT}`));
