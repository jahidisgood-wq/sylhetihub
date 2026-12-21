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
    res.set('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.set('Access-Control-Allow-Headers', 'Content-Type, Authorization');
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
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 2621440 });

const clients = new Map();      // id -> client
const byToken = new Map();      // resumeToken -> client (for reconnect grace)
const queue = [];               // waiting clients
const reports = [];             // in-memory only, capped
const LANGS = new Set(['Banglish', 'Sylheti', 'English']);
const VOICE_MIMES = new Set(['audio/webm', 'audio/mp4', 'audio/ogg', 'audio/mpeg', 'audio/wav']);
const VOICE_MAX_BYTES = 1536 * 1024; // ~1.5MB decoded, ~60s voice note
const VOICE_MAX_DURATION = 60;
const RECONNECT_GRACE_MS = 15000;

function send(c, obj) { if (c && c.ws && c.ws.readyState === 1) c.ws.send(JSON.stringify(obj)); }
function onlineCount() { let n = 0; for (const c of clients.values()) if (!c.kicked && c.ws && c.ws.readyState === 1) n++; return n; }
function broadcastOnline() { const online = onlineCount(); for (const c of clients.values()) if (!c.kicked) send(c, { type: 'online', online }); }
function cleanText(s, max = 1000) { return String(s ?? '').replace(/\u0000/g, '').trim().slice(0, max); }
function validGifUrl(u) {
  try { const url = new URL(u); return url.protocol === 'https:' && /(^|\.)giphy\.com$/.test(url.hostname); }
  catch { return false; }
}
function removeFromQueue(c) { const i = queue.indexOf(c); if (i >= 0) queue.splice(i, 1); }
function cleanMsgId(id) { const v = String(id || '').slice(0, 80); return /^[A-Za-z0-9_-]{1,80}$/.test(v) ? v : null; }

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
  const incoming = m && m.country && typeof m.country === 'object' ? m.country : {}; // null country must not crash join
  const cleaned = cleanCountry(incoming.code || m?.countryCode, incoming.name || m?.countryName);
  if (cleaned) c.country = cleaned;
}


// ---------------------------------------------------------------------------
// Admin panel (secret /admin page). Passwords come ONLY from Railway env vars:
//   ADMIN_PASSWORD   -> Jahid (role "owner")
//   ADMIN2_PASSWORD  -> friend (role "friend")
// If neither is set, admin login is disabled (fail closed); public chat is
// unaffected. No password is ever hardcoded, stored, or sent to the browser.
// No IP addresses are stored or shown anywhere in admin (country only, same
// privacy promise as the public site); login rate-limiting is global for
// that reason. Reports and bans are in-memory and reset on redeploy/restart.
// ---------------------------------------------------------------------------
const adminSessions = new Map();   // opaque token -> { role, expiresAt }
const bannedTokens = new Map();    // resume token -> ban expiry timestamp
const ADMIN_SESSION_MS = 60 * 60 * 1000;      // 1 hour, then log in again
const ADMIN_MAX_FAILS = 8;                    // failed logins per window...
const ADMIN_FAIL_WINDOW_MS = 10 * 60 * 1000;  // ...in 10 minutes -> lockout
let adminLoginFails = [];
let adminLockedUntil = 0;

function timingSafeEqualStr(a, b) {
  const ha = crypto.createHash('sha256').update(String(a)).digest();
  const hb = crypto.createHash('sha256').update(String(b)).digest();
  return crypto.timingSafeEqual(ha, hb);
}
function adminRoleForPassword(password) {
  if (!password) return null;
  const owner = process.env.ADMIN_PASSWORD || '';
  const friend = process.env.ADMIN2_PASSWORD || '';
  // Compare against both (when set) so timing does not reveal which matched.
  const isOwner = owner ? timingSafeEqualStr(password, owner) : false;
  const isFriend = friend ? timingSafeEqualStr(password, friend) : false;
  if (isOwner) return 'owner';
  if (isFriend) return 'friend';
  return null;
}
function requireAdmin(req, res, next) {
  res.set('Cache-Control', 'no-store');
  const header = String(req.headers.authorization || '');
  const token = header.startsWith('Bearer ') ? header.slice(7) : '';
  const session = token ? adminSessions.get(token) : null;
  if (!session || session.expiresAt < Date.now()) {
    if (token) adminSessions.delete(token);
    return res.status(401).json({ error: 'unauthorized' });
  }
  req.adminRole = session.role;
  next();
}
function pruneBans() {
  const now = Date.now();
  for (const [token, expiresAt] of bannedTokens) if (expiresAt <= now) bannedTokens.delete(token);
}
function isBannedToken(token) {
  if (!token) return false;
  pruneBans();
  return bannedTokens.has(String(token));
}
// Adopt the browser-stored resume token as this client's identity so a
// token ban sticks across reconnects. Refuses if another live client (or a
// matched client in reconnect grace) already holds that token.
function adoptToken(c, presented) {
  const token = String(presented || '').slice(0, 128);
  if (!token || token === c.token) return true;
  const holder = byToken.get(token);
  if (holder && holder !== c && (holder.ws?.readyState === 1 || holder.state === 'matched')) return false;
  byToken.delete(c.token);
  c.token = token;
  byToken.set(c.token, c);
  return true;
}
function kickClient(c, reason = 'kicked') {
  if (!c || c.kicked) return false;
  c.kicked = true;
  removeFromQueue(c);
  endMatch(c, { reason: 'left' });   // partner gets the normal stranger_left
  c.state = 'idle';
  send(c, {
    type: reason === 'banned' ? 'banned' : 'kicked',
    message: reason === 'banned'
      ? 'You have been temporarily banned by an admin.'
      : 'You have been disconnected by an admin.'
  });
  setTimeout(() => { try { c.ws.close(4001, reason); } catch {} }, 100).unref();
  broadcastOnline();
  return true;
}
function adminStats() {
  pruneBans();
  const now = Date.now();
  const live = [...clients.values()].filter(c => !c.kicked && c.ws && c.ws.readyState === 1);
  const rooms = new Set(live.filter(c => c.state === 'matched' && c.roomId).map(c => c.roomId));
  const byCountry = new Map();
  for (const c of live) {
    const key = c.country ? c.country.code : '??';
    const entry = byCountry.get(key) || { code: c.country?.code || null, name: c.country?.name || 'Unknown', count: 0 };
    entry.count++; byCountry.set(key, entry);
  }
  return {
    online: live.length,
    waiting: queue.filter(c => !c.kicked && c.ws && c.ws.readyState === 1).length,
    matchedPairs: rooms.size,
    countries: [...byCountry.values()].sort((a, b) => b.count - a.count),
    clients: live.map(c => ({
      id: c.id,
      shortId: c.id.slice(0, 8),
      country: c.country || null,
      lang: c.lang,
      state: c.state,
      connectedSec: Math.max(0, Math.floor((now - (c.connectedAt || now)) / 1000))
    })).sort((a, b) => b.connectedSec - a.connectedSec),
    reports: reports.slice(-50).reverse().map(r => ({
      at: r.at, reason: r.reason, roomId: r.roomId,
      reporterShortId: r.reporterShortId || null,
      reportedClientId: r.reportedClientId || null,
      reportedShortId: r.reportedShortId || null,
      reportedOnline: !!(r.reportedClientId && clients.get(r.reportedClientId) && !clients.get(r.reportedClientId).kicked)
    })),
    bans: [...bannedTokens.entries()].map(([token, expiresAt]) => ({
      id: crypto.createHash('sha256').update(token).digest('hex').slice(0, 12),
      expiresAt: new Date(expiresAt).toISOString()
    }))
  };
}

app.get('/admin', (_req, res) => {
  res.set('Cache-Control', 'no-store');
  res.set('X-Robots-Tag', 'noindex, nofollow');
  res.sendFile(path.join(__dirname, 'public', 'admin.html'));
});
app.post('/api/admin/login', (req, res) => {
  res.set('Cache-Control', 'no-store');
  if (!process.env.ADMIN_PASSWORD && !process.env.ADMIN2_PASSWORD) {
    return res.status(503).json({ error: 'admin_disabled' });
  }
  const now = Date.now();
  if (now < adminLockedUntil) return res.status(429).json({ error: 'too_many_attempts' });
  const role = adminRoleForPassword(cleanText(req.body?.password, 256));
  if (!role) {
    adminLoginFails = adminLoginFails.filter(t => now - t < ADMIN_FAIL_WINDOW_MS);
    adminLoginFails.push(now);
    if (adminLoginFails.length >= ADMIN_MAX_FAILS) {
      adminLockedUntil = now + ADMIN_FAIL_WINDOW_MS;
      adminLoginFails = [];
    }
    return res.status(401).json({ error: 'wrong_password' });
  }
  adminLoginFails = [];
  const token = crypto.randomBytes(32).toString('hex');
  adminSessions.set(token, { role, expiresAt: now + ADMIN_SESSION_MS });
  res.json({ token, role, expiresInSec: ADMIN_SESSION_MS / 1000 });
});
app.post('/api/admin/logout', requireAdmin, (req, res) => {
  adminSessions.delete(String(req.headers.authorization || '').slice(7));
  res.json({ ok: true });
});
app.get('/api/admin/stats', requireAdmin, (req, res) => {
  res.json({ role: req.adminRole, ...adminStats() });
});
app.post('/api/admin/kick', requireAdmin, (req, res) => {
  const c = clients.get(String(req.body?.clientId || ''));
  if (!c || c.kicked) return res.status(404).json({ error: 'client_not_found' });
  kickClient(c, 'kicked');
  console.log('[admin] kick by', req.adminRole, c.id.slice(0, 8));
  res.json({ ok: true });
});
app.post('/api/admin/ban', requireAdmin, (req, res) => {
  const c = clients.get(String(req.body?.clientId || ''));
  if (!c || c.kicked) return res.status(404).json({ error: 'client_not_found' });
  const hours = Math.min(168, Math.max(1, Number(req.body?.hours) || 24));
  bannedTokens.set(c.token, Date.now() + hours * 60 * 60 * 1000);
  kickClient(c, 'banned');
  console.log('[admin] ban by', req.adminRole, c.id.slice(0, 8), hours + 'h');
  res.json({ ok: true, hours });
});
app.post('/api/admin/unban', requireAdmin, (req, res) => {
  pruneBans();
  const id = String(req.body?.banId || '');
  for (const token of bannedTokens.keys()) {
    if (crypto.createHash('sha256').update(token).digest('hex').slice(0, 12) === id) {
      bannedTokens.delete(token);
      return res.json({ ok: true });
    }
  }
  res.status(404).json({ error: 'ban_not_found' });
});
app.post('/api/admin/notice', requireAdmin, (req, res) => {
  const text = cleanText(req.body?.text, 200);
  if (!text) return res.status(400).json({ error: 'empty_notice' });
  let sent = 0;
  for (const c of clients.values()) {
    if (!c.kicked && c.ws && c.ws.readyState === 1) { send(c, { type: 'admin_notice', text, at: Date.now() }); sent++; }
  }
  console.log('[admin] notice by', req.adminRole, 'to', sent, 'clients');
  res.json({ ok: true, sent });
});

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
    msgTimes: [], voiceTimes: [], alive: true, disconnectTimer: null, connectedAt: Date.now(), kicked: false,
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
      if (isBannedToken(m.token)) { kickClient(c, 'banned'); return; }
      const old = byToken.get(String(m.token || ''));
      if (old && old !== c && old.state === 'matched' && old.partner) {
        clearTimeout(old.disconnectTimer);
        // move identity/state onto the new socket
        Object.assign(c, { partner: old.partner, roomId: old.roomId, state: 'matched', lang: old.lang, interests: old.interests, token: old.token, connectedAt: old.connectedAt || c.connectedAt, country: old.country || c.country, countryFromHeader: old.countryFromHeader || c.countryFromHeader });
        if (c.partner) c.partner.partner = c;
        byToken.set(c.token, c); clients.delete(old.id); broadcastOnline();
        send(c, { type: 'resumed', roomId: c.roomId, online: onlineCount(), partner: partnerInfo(c.partner) });
        send(c.partner, { type: 'stranger_reconnected' });
      } else send(c, { type: 'resume_failed' });
      return;
    }

    if (m.type === 'identify') {
      if (isBannedToken(m.token)) { kickClient(c, 'banned'); return; }
      adoptToken(c, m.token);
      return;
    }

    if (m.type === 'join') {
      if (isBannedToken(m.token) || isBannedToken(c.token)) { kickClient(c, 'banned'); return; }
      adoptToken(c, m.token);
      if (m.ageConfirmed !== true) return send(c, { type: 'error', message: 'Adults only (18+).' });
      c.lang = LANGS.has(m.lang) ? m.lang : 'Banglish';
      c.interests = Array.isArray(m.interests) ? m.interests.map(x => cleanText(x, 24)).filter(Boolean).slice(0, 6) : [];
      applyClientCountry(c, m);
      joinQueue(c); return;
    }


    if (m.type === 'voice') {
      if (!c.partner) return send(c, { type: 'error', message: 'Voice message not sent.' });
      const now = Date.now();
      c.voiceTimes = (c.voiceTimes || []).filter(t => now - t < 30000);
      if (c.voiceTimes.length >= 5) return send(c, { type: 'error', message: 'Slow down a bit.' });
      const mime = String(m.mime || '').split(';')[0].trim().toLowerCase();
      if (!VOICE_MIMES.has(mime)) return send(c, { type: 'error', message: 'Voice message not supported.' });
      const data = typeof m.data === 'string' ? m.data : '';
      if (!data || !/^[A-Za-z0-9+/]+={0,2}$/.test(data)) return send(c, { type: 'error', message: 'Voice message not sent.' });
      const padding = data.endsWith('==') ? 2 : data.endsWith('=') ? 1 : 0;
      const decodedBytes = Math.floor(data.length * 3 / 4) - padding;
      if (decodedBytes <= 0 || decodedBytes > VOICE_MAX_BYTES) return send(c, { type: 'error', message: 'Voice message too large.' });
      const duration = Math.min(VOICE_MAX_DURATION, Math.max(0, Number(m.duration) || 0));
      const quote = m.quote && typeof m.quote === 'object'
        ? { text: cleanText(m.quote.text, 200), mine: !!m.quote.mine } : null;
      c.voiceTimes.push(now);
      // Relay only; audio is never stored or logged.
      send(c.partner, { type: 'voice', id: cleanMsgId(m.id), mime, data, duration, quote, at: now });
      return;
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
        send(c.partner, { type: 'gif', id: cleanMsgId(m.id), url: m.url, title: cleanText(m.title, 80) || 'GIF', quote, at: now });
      } else {
        const text = cleanText(m.text, 1000);
        if (!text) return;
        send(c.partner, { type: 'message', id: cleanMsgId(m.id), text, quote, at: now });
      }
      return;
    }

    if (m.type === 'typing' || m.type === 'stop_typing') { if (c.partner) send(c.partner, { type: m.type }); return; }

    if (m.type === 'seen') { const id = cleanMsgId(m.id); if (c.partner && id) send(c.partner, { type: 'seen', id, at: Date.now() }); return; }

    if (m.type === 'next') {           // leave current, find a new stranger
      if (isBannedToken(m.token) || isBannedToken(c.token)) { kickClient(c, 'banned'); return; }
      applyClientCountry(c, m);
      removeFromQueue(c); endMatch(c, { reason: 'next' }); joinQueue(c); return;
    }
    if (m.type === 'leave') { removeFromQueue(c); endMatch(c, { reason: 'left' }); c.state = 'idle'; return; }

    if (m.type === 'report') {
      reports.push({ at: new Date().toISOString(), reason: cleanText(m.reason, 200) || 'unspecified', roomId: c.roomId, reporterShortId: c.id.slice(0, 8), reportedClientId: c.partner ? c.partner.id : null, reportedShortId: c.partner ? c.partner.id.slice(0, 8) : null });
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
    if (c.kicked) continue;
    if (!c.alive) { try { c.ws.terminate(); } catch {} continue; }
    c.alive = false; try { c.ws.ping(); } catch {}
  }
  broadcastOnline();
}, 30000).unref();

server.listen(PORT, '0.0.0.0', () => console.log(`SylhetiHub listening on ${PORT}`));
