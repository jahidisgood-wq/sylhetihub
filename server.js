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


// ---------------------------------------------------------------------------
// Multiplayer games between matched strangers. Server owns game state and
// validates turns/moves; clients only render. English labels only.
// ---------------------------------------------------------------------------
const GAMES = new Set(['tod', 'ttt', 'carrom']);
const TOD_TRUTHS = [
  'What is the funniest thing that happened to you this week?',
  'What song have you had on repeat lately?',
  'What is your most useless talent?',
  'What food could you eat every single day?',
  'What is the best compliment you ever got?',
  'What movie can you watch again and again?',
  'What is one small thing that always makes you happy?',
  'What did you want to be when you were a kid?',
  'What is your favourite place in your hometown?',
  'What is the silliest fear you have?',
  'Tea or coffee, and how do you take it?',
  'What is the last thing that made you laugh out loud?'
];
const TOD_DARES = [
  'Send a GIF that matches your mood right now.',
  'Type your next message using only emojis.',
  'Describe your day in exactly three words.',
  'Send a voice message saying hello in your best movie voice.',
  'Make up a funny nickname for the stranger.',
  'Type the alphabet backwards as fast as you can.',
  'Send your favourite emoji ten times.',
  'Invent a one-line song about tea and type it.',
  'Describe the room you are in like a movie trailer.',
  'Send a GIF of an animal you feel like today.',
  'Write a compliment for the stranger in all caps.',
  'Tell a joke, even a bad one.'
];
function roleOf(session, c) { return session.a === c ? 'a' : 'b'; }
function otherRole(r) { return r === 'a' ? 'b' : 'a'; }
function carromInitialDiscs() {
  const discs = [{ id: 'queen', kind: 'queen', x: 200, y: 200, vx: 0, vy: 0, pocketed: false }];
  const ring = [[200,174],[223,187],[223,213],[200,226],[177,213],[177,187]];
  ring.forEach(([x,y],i)=>discs.push({id:'c'+i,kind:i%2?'black':'white',x,y,vx:0,vy:0,pocketed:false}));
  const outer = [[200,148],[245,174],[245,226],[200,252],[155,226],[155,174]];
  outer.forEach(([x,y],i)=>discs.push({id:'d'+i,kind:i%2?'white':'black',x,y,vx:0,vy:0,pocketed:false}));
  return discs;
}
function newGameState(game) {
  if (game === 'tod') return { turn: 'a', scores: {a:0,b:0}, phase: 'spin', result: null, prompt: null, thread: [] };
  if (game === 'ttt') return { board: Array(9).fill(''), turn: 'a', winner: null, scores: {a:0,b:0}, draws: 0 };
  return { discs: carromInitialDiscs(), turn: 'a', scores: {a:0,b:0}, winner: null, lastShot: null };
}
function publicState(session) {
  const st = session.state;
  if (session.game === 'carrom') {
    return { turn: st.turn, scores: st.scores, winner: st.winner,
      discs: st.discs.map(d=>({id:d.id,kind:d.kind,x:Math.round(d.x*10)/10,y:Math.round(d.y*10)/10,pocketed:d.pocketed})) };
  }
  return JSON.parse(JSON.stringify(st));
}
function sendGame(session, event, extra = {}) {
  for (const c of [session.a, session.b]) {
    send(c, { type: 'game_update', game: session.game, event, role: roleOf(session, c), state: publicState(session), ...extra });
  }
}
function clearGame(c) {
  const session = c.game || c.pendingGame;
  if (session) {
    for (const x of [session.a, session.b]) if (x) { if (x.game === session) x.game = null; if (x.pendingGame === session) x.pendingGame = null; }
  }
  c.game = null; c.pendingGame = null;
}
function simulateCarrom(st, shooterRole, sx, dx, dy, power) {
  const pockets = [[24,24],[376,24],[24,376],[376,376]];
  const striker = { id:'striker', kind:'striker', x:sx, y: shooterRole==='a'?348:52, vx:dx*power*14, vy:dy*power*14, pocketed:false, r:14 };
  const discs = st.discs.filter(d=>!d.pocketed).map(d=>({...d, vx:0, vy:0, r:11}));
  const all = [striker, ...discs];
  const frames = [];
  let pocketedNow = [];
  for (let step=0; step<900; step++) {
    let moving = false;
    for (const d of all) {
      if (d.pocketed) continue;
      if (Math.abs(d.vx)>0.02 || Math.abs(d.vy)>0.02) moving = true;
      d.x += d.vx; d.y += d.vy; d.vx *= 0.985; d.vy *= 0.985;
      if (d.x < 18+d.r) { d.x = 18+d.r; d.vx = Math.abs(d.vx)*0.82; }
      if (d.x > 382-d.r) { d.x = 382-d.r; d.vx = -Math.abs(d.vx)*0.82; }
      if (d.y < 18+d.r) { d.y = 18+d.r; d.vy = Math.abs(d.vy)*0.82; }
      if (d.y > 382-d.r) { d.y = 382-d.r; d.vy = -Math.abs(d.vy)*0.82; }
      for (const [px,py] of pockets) {
        if ((d.x-px)**2 + (d.y-py)**2 < 24*24) { d.pocketed = true; d.vx = d.vy = 0; if (d.id!=='striker') pocketedNow.push(d.id); }
      }
    }
    for (let i=0;i<all.length;i++) for (let j=i+1;j<all.length;j++) {
      const A=all[i], B=all[j];
      if (A.pocketed || B.pocketed) continue;
      const ddx=B.x-A.x, ddy=B.y-A.y, dist=Math.hypot(ddx,ddy), min=A.r+B.r;
      if (dist>0 && dist<min) {
        const nx=ddx/dist, ny=ddy/dist, overlap=(min-dist)/2;
        A.x-=nx*overlap; A.y-=ny*overlap; B.x+=nx*overlap; B.y+=ny*overlap;
        const rvx=B.vx-A.vx, rvy=B.vy-A.vy, rel=rvx*nx+rvy*ny;
        if (rel<0) {
          const ma=A.id==='striker'?1.6:1, mb=B.id==='striker'?1.6:1;
          const imp=-(1.9)*rel/(1/ma+1/mb);
          A.vx-=imp*nx/ma; A.vy-=imp*ny/ma; B.vx+=imp*nx/mb; B.vy+=imp*ny/mb;
        }
      }
    }
    if (step%6===0) frames.push(all.map(d=>[d.id, Math.round(d.x), Math.round(d.y), d.pocketed?1:0]));
    if (!moving && step>30) break;
  }
  frames.push(all.map(d=>[d.id, Math.round(d.x), Math.round(d.y), d.pocketed?1:0]));
  // write back coin positions
  for (const d of discs) {
    const orig = st.discs.find(x=>x.id===d.id);
    if (orig) { orig.x=d.x; orig.y=d.y; orig.pocketed=d.pocketed; }
  }
  let gained = 0;
  for (const id of pocketedNow) gained += id==='queen' ? 3 : 1;
  if (striker.pocketed) gained -= 1;
  st.scores[shooterRole] = Math.max(0, st.scores[shooterRole] + gained);
  const remaining = st.discs.some(d=>!d.pocketed);
  if (!remaining) st.winner = st.scores.a===st.scores.b ? 'draw' : (st.scores.a>st.scores.b?'a':'b');
  else if (!(pocketedNow.length && !striker.pocketed)) st.turn = otherRole(shooterRole);
  return { frames, pocketed: pocketedNow, strikerPocketed: striker.pocketed, gained };
}
function handleGame(c, m) {
  if (!c.partner) return;
  const now = Date.now();
  c.gameTimes = (c.gameTimes||[]).filter(t=>now-t<10000);
  if (c.gameTimes.length >= 40) return send(c, { type:'error', message:'Slow down a bit.' });
  c.gameTimes.push(now);

  if (m.type === 'game_invite') {
    const game = String(m.game||'');
    if (!GAMES.has(game) || c.game || c.pendingGame || c.partner.game || c.partner.pendingGame) return;
    const session = { game, a: c, b: c.partner, state: newGameState(game), pending: true };
    c.pendingGame = session; c.partner.pendingGame = session;
    send(c.partner, { type:'game_invite', game });
    send(c, { type:'game_invite_sent', game });
    return;
  }
  if (m.type === 'game_decline') {
    const session = c.pendingGame;
    if (session && session.b === c) { send(session.a, { type:'game_declined', game: session.game }); clearGame(c); }
    return;
  }
  if (m.type === 'game_accept') {
    const session = c.pendingGame;
    if (!session || session.b !== c || session.a.partner !== c) { clearGame(c); return; }
    session.pending = false;
    session.a.pendingGame = null; session.b.pendingGame = null;
    session.a.game = session; session.b.game = session;
    for (const x of [session.a, session.b]) {
      send(x, { type:'game_start', game: session.game, role: roleOf(session,x), state: publicState(session) });
    }
    return;
  }
  if (m.type === 'game_close') {
    const session = c.game || c.pendingGame;
    if (session) {
      const other = session.a === c ? session.b : session.a;
      if (other) send(other, { type:'game_closed', game: session.game });
      clearGame(c);
    }
    return;
  }
  if (m.type !== 'game_action') return;
  const session = c.game;
  if (!session || session.pending) return;
  const role = roleOf(session, c), st = session.state, action = String(m.action||'');

  if (session.game === 'tod') {
    if (action === 'spin' && st.phase === 'spin' && st.turn === role) {
      const result = Math.random() < 0.5 ? 'truth' : 'dare';
      const list = result === 'truth' ? TOD_TRUTHS : TOD_DARES;
      st.result = result; st.prompt = list[Math.floor(Math.random()*list.length)]; st.phase = 'answer';
      sendGame(session, 'tod_spin', { result, prompt: st.prompt, by: role });
    } else if (action === 'answer' && st.phase === 'answer' && st.turn === role) {
      const text = cleanText(m.text, 500);
      if (!text) return;
      st.thread.push({ role, kind: st.result, prompt: st.prompt, text });
      if (st.thread.length > 40) st.thread.shift();
      st.scores[role]++; st.turn = otherRole(role); st.phase = 'spin'; st.result = null; st.prompt = null;
      sendGame(session, 'tod_answer', { by: role, text });
    }
    return;
  }
  if (session.game === 'ttt') {
    if (action === 'move' && !st.winner && st.turn === role) {
      const i = Number(m.cell);
      if (!Number.isInteger(i) || i < 0 || i > 8 || st.board[i]) return;
      st.board[i] = role === 'a' ? 'X' : 'O';
      const lines = [[0,1,2],[3,4,5],[6,7,8],[0,3,6],[1,4,7],[2,5,8],[0,4,8],[2,4,6]];
      const win = lines.find(([x,y,z])=>st.board[x] && st.board[x]===st.board[y] && st.board[y]===st.board[z]);
      if (win) { st.winner = role; st.scores[role]++; }
      else if (st.board.every(Boolean)) { st.winner = 'draw'; st.draws++; }
      else st.turn = otherRole(role);
      sendGame(session, 'ttt_move', { by: role, cell: i });
    } else if (action === 'rematch' && st.winner) {
      const scores = st.scores, draws = st.draws;
      session.state = newGameState('ttt'); session.state.scores = scores; session.state.draws = draws;
      session.state.turn = otherRole(role);
      sendGame(session, 'ttt_rematch', { by: role });
    }
    return;
  }
  if (session.game === 'carrom') {
    if (action === 'shot' && !st.winner && st.turn === role) {
      const sx = Math.min(320, Math.max(80, Number(m.sx)||200));
      let dx = Number(m.dx), dy = Number(m.dy);
      const power = Math.min(1, Math.max(0.08, Number(m.power)||0));
      if (!Number.isFinite(dx) || !Number.isFinite(dy)) return;
      const len = Math.hypot(dx,dy); if (len < 0.01) return;
      dx/=len; dy/=len;
      // must shoot toward the board centre half
      if (role==='a' && dy > -0.15) return;
      if (role==='b' && dy < 0.15) return;
      const shot = simulateCarrom(st, role, sx, dx, dy, power);
      sendGame(session, 'carrom_shot', { by: role, frames: shot.frames, pocketed: shot.pocketed, strikerPocketed: shot.strikerPocketed });
    } else if (action === 'rematch' && st.winner) {
      const scores = {a:0,b:0};
      session.state = newGameState('carrom'); session.state.turn = otherRole(role);
      sendGame(session, 'carrom_rematch', { by: role });
    }
  }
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
  clearGame(c);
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
        Object.assign(c, { partner: old.partner, roomId: old.roomId, state: 'matched', lang: old.lang, interests: old.interests, token: old.token, connectedAt: old.connectedAt || c.connectedAt, country: old.country || c.country, countryFromHeader: old.countryFromHeader || c.countryFromHeader, game: old.game || null, pendingGame: old.pendingGame || null });
        if (c.game) { if (c.game.a === old) c.game.a = c; if (c.game.b === old) c.game.b = c; }
        if (c.pendingGame) { if (c.pendingGame.a === old) c.pendingGame.a = c; if (c.pendingGame.b === old) c.pendingGame.b = c; }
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

    if (typeof m.type === 'string' && m.type.startsWith('game_')) { handleGame(c, m); return; }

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
