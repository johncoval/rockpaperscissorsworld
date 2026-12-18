'use strict';
// Rock Paper Scissors Country - server
// HTTP (static + JSON stats) and WebSocket (matchmaking + game) on one port.
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const { DatabaseSync } = require('node:sqlite');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 3000);
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const PUBLIC_DIR = path.join(__dirname, 'public');
const PUBLIC_URL = (process.env.PUBLIC_URL || '').replace(/\/$/, '');
const MIN_ROUNDS = Number(process.env.MIN_ROUNDS || 50); // decisive rounds to be ranked (all time)
const MIN_ROUNDS_DAILY = Math.max(10, Math.round(MIN_ROUNDS / 5));
const ALLOW_COUNTRY_PICK = process.env.ALLOW_COUNTRY_PICK === '1';
const ALLOW_SAME_IP = process.env.ALLOW_SAME_IP === '1';

const ROUND_MS = 7000;
const WIN_TARGET = 3; // best of 5
const REVEAL_MS = 2300;
const SAME_COUNTRY_AFTER_MS = 8000;
const GHOST_AFTER_MS = 15000;
const MAX_CONN_PER_IP = 8;
const RANKED_MATCHES_PER_IP_HOUR = 60;
const MAX_MSGS_PER_SEC = 30;

const COUNTRIES = JSON.parse(fs.readFileSync(path.join(PUBLIC_DIR, 'countries.json'), 'utf8'));
const BEATS = { R: 'S', S: 'P', P: 'R' }; // key beats value
const MOVES = ['R', 'P', 'S'];

// ---------- database ----------
fs.mkdirSync(DATA_DIR, { recursive: true });
const db = new DatabaseSync(path.join(DATA_DIR, 'rpsc.db'));
db.exec(`
  PRAGMA journal_mode=WAL;
  CREATE TABLE IF NOT EXISTS daily(
    day TEXT NOT NULL, country TEXT NOT NULL,
    won INTEGER NOT NULL DEFAULT 0, lost INTEGER NOT NULL DEFAULT 0, tied INTEGER NOT NULL DEFAULT 0,
    matches_won INTEGER NOT NULL DEFAULT 0, matches_lost INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(day, country));
  CREATE TABLE IF NOT EXISTS streaks(
    country TEXT PRIMARY KEY, best INTEGER NOT NULL, day TEXT NOT NULL);
`);
const upRound = db.prepare(`INSERT INTO daily(day,country,won,lost,tied) VALUES(?,?,?,?,?)
  ON CONFLICT(day,country) DO UPDATE SET won=won+excluded.won, lost=lost+excluded.lost, tied=tied+excluded.tied`);
const upMatch = db.prepare(`INSERT INTO daily(day,country,matches_won,matches_lost) VALUES(?,?,?,?)
  ON CONFLICT(day,country) DO UPDATE SET matches_won=matches_won+excluded.matches_won, matches_lost=matches_lost+excluded.matches_lost`);
const upStreak = db.prepare(`INSERT INTO streaks(country,best,day) VALUES(?,?,?)
  ON CONFLICT(country) DO UPDATE SET best=excluded.best, day=excluded.day WHERE excluded.best>streaks.best`);

const today = () => new Date().toISOString().slice(0, 10);

// ---------- stats ----------
let statsCache = { at: 0, data: null };
function buildBoard(rows, min) {
  const list = rows.map((r) => {
    const won = Number(r.won), lost = Number(r.lost), tied = Number(r.tied);
    const decisive = won + lost;
    return {
      country: r.country, won, lost, tied, decisive,
      rounds: decisive + tied,
      matchesWon: Number(r.mw), matchesLost: Number(r.ml),
      rate: decisive ? won / decisive : 0,
    };
  });
  const ranked = list.filter((r) => r.decisive >= min).sort((a, b) => b.rate - a.rate || b.decisive - a.decisive);
  const provisional = list.filter((r) => r.decisive < min && r.decisive > 0).sort((a, b) => b.decisive - a.decisive);
  return { min, ranked: ranked.slice(0, 100), provisional: provisional.slice(0, 100), countries: list.length };
}
function getStats() {
  const now = Date.now();
  if (statsCache.data && now - statsCache.at < 3000) return statsCache.data;
  const all = db.prepare(`SELECT country, SUM(won) won, SUM(lost) lost, SUM(tied) tied,
    SUM(matches_won) mw, SUM(matches_lost) ml FROM daily GROUP BY country`).all();
  const day = db.prepare(`SELECT country, won, lost, tied, matches_won mw, matches_lost ml FROM daily WHERE day=?`).all(today());
  const allBoard = buildBoard(all, MIN_ROUNDS);
  const dayBoard = buildBoard(day, MIN_ROUNDS_DAILY);
  const pool = all.map((r) => ({ country: r.country, mw: Number(r.mw), rounds: Number(r.won) + Number(r.lost) + Number(r.tied) }));
  const topBy = (k) => pool.slice().sort((a, b) => b[k] - a[k])[0];
  const streak = db.prepare('SELECT country, best, day FROM streaks ORDER BY best DESC LIMIT 1').get();
  const mostMatches = topBy('mw'), mostRounds = topBy('rounds');
  const data = {
    all: allBoard,
    today: dayBoard,
    records: {
      streak: streak ? { country: streak.country, value: Number(streak.best), day: streak.day } : null,
      matches: mostMatches && mostMatches.mw ? { country: mostMatches.country, value: mostMatches.mw } : null,
      rounds: mostRounds && mostRounds.rounds ? { country: mostRounds.country, value: mostRounds.rounds } : null,
    },
    totals: {
      rounds: pool.reduce((s, r) => s + r.rounds, 0) / 2,
      matches: pool.reduce((s, r) => s + r.mw, 0),
      countries: pool.length,
    },
  };
  statsCache = { at: now, data };
  return data;
}

// ---------- helpers ----------
const ipConns = new Map();       // ip -> open sockets
const ipMatches = new Map();     // ip -> timestamps of ranked matches
function ipOf(req) {
  const h = req.headers;
  const f = h['cf-connecting-ip'] || (h['x-forwarded-for'] || '').split(',')[0].trim();
  return f || req.socket.remoteAddress || '?';
}
function detectCountry(req) {
  const h = req.headers;
  const c = String(h['cf-ipcountry'] || h['x-vercel-ip-country'] || h['cloudfront-viewer-country'] || h['x-country-code'] || '').toUpperCase();
  return COUNTRIES[c] ? c : null;
}
function rankedAllowed(ip) {
  const cut = Date.now() - 3600e3;
  const arr = (ipMatches.get(ip) || []).filter((t) => t > cut);
  ipMatches.set(ip, arr);
  return arr.length < RANKED_MATCHES_PER_IP_HOUR;
}
function noteRankedMatch(ip) { (ipMatches.get(ip) || ipMatches.set(ip, []).get(ip)).push(Date.now()); }
const randMove = () => MOVES[crypto.randomInt(3)];
const send = (p, o) => { if (p && p.ws && p.ws.readyState === 1) p.ws.send(JSON.stringify(o)); };

// ---------- matchmaking ----------
const queue = []; // players waiting
function leaveQueue(p) { const i = queue.indexOf(p); if (i >= 0) queue.splice(i, 1); if (p.state === 'queued') p.state = 'idle'; }

function enqueue(p) {
  if (p.state !== 'idle' || !p.country) return;
  p.state = 'queued'; p.queuedAt = Date.now();
  queue.push(p);
  send(p, { t: 'queued' });
  tryPair();
}
function compatible(a, b, allowSameCountry) {
  if (a === b) return false;
  if (!ALLOW_SAME_IP && a.ip === b.ip) return false;
  if (!allowSameCountry && a.country === b.country) return false;
  return true;
}
function tryPair() {
  const now = Date.now();
  for (let i = 0; i < queue.length; i++) {
    const a = queue[i];
    for (let j = i + 1; j < queue.length; j++) {
      const b = queue[j];
      const relaxed = now - Math.min(a.queuedAt, b.queuedAt) > SAME_COUNTRY_AFTER_MS;
      if (compatible(a, b, relaxed)) {
        queue.splice(j, 1); queue.splice(i, 1);
        startMatch(a, b);
        return tryPair();
      }
    }
  }
  for (const p of queue.slice()) {
    if (now - p.queuedAt > GHOST_AFTER_MS) { leaveQueue(p); startMatch(p, null); }
  }
}
setInterval(tryPair, 1000);

// ---------- match ----------
function startMatch(a, b) {
  const ghost = !b;
  const ranked = !ghost && rankedAllowed(a.ip) && rankedAllowed(b.ip);
  if (ranked) { noteRankedMatch(a.ip); noteRankedMatch(b.ip); }
  const m = {
    id: crypto.randomUUID(), a, b: b || { ghost: true, country: pickGhostCountry(a.country) },
    ghost, ranked, score: [0, 0], round: 0, moves: [null, null], timer: null, ended: false,
  };
  a.state = 'playing'; a.match = m;
  if (b) { b.state = 'playing'; b.match = m; }
  const opp = (x) => ({ country: x.country, ghost: !!x.ghost });
  send(a, { t: 'match', opp: opp(m.b), ranked, ghost, target: WIN_TARGET });
  if (b) send(b, { t: 'match', opp: opp(a), ranked, ghost: false, target: WIN_TARGET });
  setTimeout(() => nextRound(m), 1200);
}
function pickGhostCountry(not) {
  const codes = Object.keys(COUNTRIES).filter((c) => c !== not);
  return codes[crypto.randomInt(codes.length)];
}
function nextRound(m) {
  if (m.ended) return;
  m.round++; m.moves = [null, null];
  const payload = { t: 'round_start', n: m.round, ms: ROUND_MS };
  send(m.a, payload); send(m.b, payload);
  m.timer = setTimeout(() => resolveRound(m), ROUND_MS + 500);
  if (m.ghost) setTimeout(() => { if (!m.ended && !m.moves[1]) { m.moves[1] = randMove(); maybeResolve(m); } }, 700 + crypto.randomInt(2200));
}
function onMove(p, mv) {
  const m = p.match;
  if (!m || m.ended || !MOVES.includes(mv)) return;
  const idx = m.a === p ? 0 : 1;
  if (m.moves[idx] || !m.timer) return;
  m.moves[idx] = mv;
  maybeResolve(m);
}
function maybeResolve(m) { if (m.moves[0] && m.moves[1]) resolveRound(m); }

function resolveRound(m) {
  if (m.ended || !m.timer) return;
  clearTimeout(m.timer); m.timer = null;
  const auto = [!m.moves[0], !m.moves[1]];
  const mv = [m.moves[0] || randMove(), m.moves[1] || randMove()];
  let winner = -1;
  if (mv[0] !== mv[1]) winner = BEATS[mv[0]] === mv[1] ? 0 : 1;
  if (winner >= 0) m.score[winner]++;
  if (m.ranked) recordRound(m, winner);
  const view = (i) => ({
    t: 'round_result', n: m.round, you: mv[i], opp: mv[1 - i], auto: auto[i],
    outcome: winner < 0 ? 'tie' : winner === i ? 'win' : 'lose',
    score: { you: m.score[i], opp: m.score[1 - i] },
  });
  send(m.a, view(0)); send(m.b, view(1));
  if (m.score[0] >= WIN_TARGET || m.score[1] >= WIN_TARGET) {
    setTimeout(() => endMatch(m, m.score[0] > m.score[1] ? 0 : 1, false), REVEAL_MS);
  } else {
    setTimeout(() => nextRound(m), REVEAL_MS);
  }
}
function recordRound(m, winner) {
  const day = today();
  const [A, B] = [m.a, m.b];
  if (winner < 0) { upRound.run(day, A.country, 0, 0, 1); upRound.run(day, B.country, 0, 0, 1); return; }
  const W = winner === 0 ? A : B, L = winner === 0 ? B : A;
  upRound.run(day, W.country, 1, 0, 0);
  upRound.run(day, L.country, 0, 1, 0);
  W.streak = (W.streak || 0) + 1; L.streak = 0;
  upStreak.run(W.country, W.streak, day);
  statsCache.at = 0;
}
function endMatch(m, winner, forfeit) {
  if (m.ended) return;
  m.ended = true; clearTimeout(m.timer);
  if (m.ranked) {
    const day = today();
    upMatch.run(day, (winner === 0 ? m.a : m.b).country, 1, 0);
    upMatch.run(day, (winner === 0 ? m.b : m.a).country, 0, 1);
    statsCache.at = 0;
  }
  const view = (i) => ({
    t: 'match_end', result: winner === i ? 'win' : 'lose', forfeit,
    score: { you: m.score[i], opp: m.score[1 - i] }, ranked: m.ranked, ghost: m.ghost,
  });
  send(m.a, view(0)); send(m.b, view(1));
  for (const p of [m.a, m.b]) if (p && !p.ghost) { p.state = 'idle'; p.match = null; }
}
function dropPlayer(p) {
  leaveQueue(p);
  const m = p.match;
  if (m && !m.ended) {
    const idx = m.a === p ? 0 : 1;
    if (m.ghost) { m.ended = true; clearTimeout(m.timer); }
    else { send(idx === 0 ? m.b : m.a, { t: 'opp_left' }); endMatch(m, 1 - idx, true); }
  }
  p.state = 'idle'; p.match = null;
}

// ---------- http ----------
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.json': 'application/json',
  '.png': 'image/png', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.txt': 'text/plain' };
function originOf(req) { return PUBLIC_URL || `${(req.headers['x-forwarded-proto'] || 'http').split(',')[0]}://${req.headers.host}`; }

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
  if (url.pathname === '/healthz') { res.end('ok'); return; }
  if (url.pathname === '/api/me') {
    res.setHeader('Content-Type', 'application/json'); res.setHeader('Cache-Control', 'no-store');
    res.end(JSON.stringify({ country: detectCountry(req), canPick: ALLOW_COUNTRY_PICK || !detectCountry(req) })); return;
  }
  if (url.pathname === '/api/stats') {
    res.setHeader('Content-Type', 'application/json'); res.setHeader('Cache-Control', 'no-store');
    res.end(JSON.stringify({ ...getStats(), online: wss.clients.size, searching: queue.length })); return;
  }
  let file = url.pathname === '/' ? '/index.html' : decodeURIComponent(url.pathname);
  const full = path.normalize(path.join(PUBLIC_DIR, file));
  if (!full.startsWith(PUBLIC_DIR + path.sep)) { res.statusCode = 403; res.end('forbidden'); return; }
  fs.readFile(full, (err, buf) => {
    if (err) { res.statusCode = 404; res.end('not found'); return; }
    const ext = path.extname(full);
    res.setHeader('Content-Type', MIME[ext] || 'application/octet-stream');
    if (ext === '.html') {
      res.setHeader('Cache-Control', 'no-cache');
      buf = Buffer.from(buf.toString().replaceAll('%%ORIGIN%%', originOf(req)));
    } else res.setHeader('Cache-Control', 'public, max-age=3600');
    res.end(buf);
  });
});

// ---------- websocket ----------
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 512 });
wss.on('connection', (ws, req) => {
  const ip = ipOf(req);
  const n = (ipConns.get(ip) || 0) + 1;
  if (n > MAX_CONN_PER_IP) { ws.close(1013, 'too many connections'); return; }
  ipConns.set(ip, n);
  const detected = detectCountry(req);
  const p = { ws, ip, country: detected, detected: !!detected, state: 'idle', match: null, streak: 0, msgs: 0 };
  const rl = setInterval(() => { p.msgs = 0; }, 1000);
  send(p, { t: 'welcome', country: p.country, online: wss.clients.size });

  ws.on('message', (raw) => {
    if (++p.msgs > MAX_MSGS_PER_SEC) { ws.close(1008, 'rate limit'); return; }
    let msg; try { msg = JSON.parse(raw); } catch { return; }
    if (msg.t === 'hello') {
      const c = String(msg.country || '').toUpperCase();
      if (COUNTRIES[c] && (!p.detected || ALLOW_COUNTRY_PICK)) p.country = c;
      send(p, { t: 'welcome', country: p.country, online: wss.clients.size });
    } else if (msg.t === 'play') {
      if (!p.country) { send(p, { t: 'error', msg: 'Pick your country first.' }); return; }
      enqueue(p);
    } else if (msg.t === 'cancel') { leaveQueue(p); send(p, { t: 'idle' }); }
    else if (msg.t === 'move') onMove(p, msg.m);
    else if (msg.t === 'leave') { dropPlayer(p); send(p, { t: 'idle' }); }
  });
  ws.on('close', () => {
    clearInterval(rl); dropPlayer(p);
    const left = (ipConns.get(ip) || 1) - 1;
    if (left <= 0) ipConns.delete(ip); else ipConns.set(ip, left);
  });
  ws.on('error', () => {});
});
setInterval(() => {
  const msg = JSON.stringify({ t: 'online', n: wss.clients.size, searching: queue.length });
  for (const c of wss.clients) if (c.readyState === 1) c.send(msg);
}, 5000);

server.listen(PORT, () => console.log(`Rock Paper Scissors Country on :${PORT}`));
process.on('SIGTERM', () => { server.close(); db.close(); process.exit(0); });
