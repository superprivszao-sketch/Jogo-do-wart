'use strict';
/**
 * BATTLE PRIVS — servidor online
 * - Serve o index.html (com gzip) e aceita WebSocket na MESMA porta/host.
 * - Matchmaking por modo, contagem de 15s, host dos bots, relay de jogadores.
 * Uso: npm install && npm start   (PORT opcional, padrão 3000)
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const LOBBY_SECONDS = 15;
const MAX_MSG_PER_SEC = 200;

/* ---------- HTTP (arquivo estático) ---------- */
const INDEX_PATH = path.join(__dirname, 'index.html');
let indexRaw = fs.readFileSync(INDEX_PATH);
let indexGz = zlib.gzipSync(indexRaw, { level: 9 });
if (process.env.NODE_ENV !== 'production') {
  fs.watchFile(INDEX_PATH, () => {
    try { indexRaw = fs.readFileSync(INDEX_PATH); indexGz = zlib.gzipSync(indexRaw, { level: 9 }); } catch (e) {}
  });
}

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (url === '/' || url === '/index.html') {
    const gz = /\bgzip\b/.test(req.headers['accept-encoding'] || '');
    const h = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', 'X-Content-Type-Options': 'nosniff' };
    if (gz) { h['Content-Encoding'] = 'gzip'; res.writeHead(200, h); return res.end(indexGz); }
    res.writeHead(200, h); return res.end(indexRaw);
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('Not found');
});

/* ---------- Helpers ---------- */
const num = (v, d = 0) => (typeof v === 'number' && Number.isFinite(v) ? v : d);
const int = (v, d = 0) => Math.trunc(num(v, d));
const clamp = (v, a, b) => Math.max(a, Math.min(b, v));
const vec3 = (a) => Array.isArray(a) && a.length === 3 && a.every(n => typeof n === 'number' && Number.isFinite(n)) ? a.map(n => Math.round(n * 10) / 10) : null;

/* ---------- Salas ---------- */
let nextId = 1;
const waiting = new Map(); // key -> room (ainda na contagem)
const players = new Set();

function roomCap(m, du) { return du ? 2 : m === 6 ? 16 : m === 5 ? 20 : m === 2 ? 12 : 30; }
function minPlayers(m, du) { return du ? 2 : m === 3 ? 2 : 1; }

function sendRaw(p, str) { if (p.ws.readyState === 1) p.ws.send(str); }
function send(p, obj) { sendRaw(p, JSON.stringify(obj)); }
function toRoom(room, obj, except) {
  const s = JSON.stringify(obj);
  for (const p of room.players) if (p !== except) sendRaw(p, s);
}

function lobbyTick(room) {
  if (room.started) return;
  const n = room.players.size;
  const min = minPlayers(room.m, room.du);
  if (room.du && n >= 2) room.left = Math.min(room.left, 1);
  if (n >= roomCap(room.m, room.du)) room.left = Math.min(room.left, 1);
  room.left--;
  if (room.left <= 0) {
    if (n < min) room.left = LOBBY_SECONDS; // espera mais jogadores
    else return startRoom(room);
  }
  toRoom(room, { t: 'lobby', left: Math.max(0, room.left), n });
}

function startRoom(room) {
  room.started = true;
  clearInterval(room.timer);
  if (waiting.get(room.key) === room) waiting.delete(room.key);
  const list = [...room.players];
  room.host = list[0];
  const ps = list.map(p => ({ id: p.id, n: p.name, skin: p.skin }));
  const seed = (Math.random() * 1e9) | 0;
  const msgBase = { t: 'start', seed, c: room.m === 1 ? 1 : 0, du: room.du ? 1 : 0, dq: room.dq ? 1 : 0, ps, host: room.host.id };
  for (const p of list) send(p, msgBase);
}

function joinRoom(p, m, du, dq) {
  leaveRoom(p);
  const key = `${m}|${du}|${dq}`;
  let room = waiting.get(key);
  if (!room || room.started || room.players.size >= roomCap(m, du)) {
    room = { key, m, du, dq, players: new Set(), left: LOBBY_SECONDS, started: false, host: null, timer: null, rd: 1 };
    room.timer = setInterval(() => lobbyTick(room), 1000);
    waiting.set(key, room);
  }
  room.players.add(p);
  p.room = room;
  send(p, { t: 'lobby', left: room.left, n: room.players.size });
  toRoom(room, { t: 'lobby', left: room.left, n: room.players.size }, p);
}

function leaveRoom(p) {
  const room = p.room;
  if (!room) return;
  p.room = null;
  room.players.delete(p);
  if (!room.started) {
    if (room.players.size === 0) { clearInterval(room.timer); if (waiting.get(room.key) === room) waiting.delete(room.key); }
    else toRoom(room, { t: 'lobby', left: room.left, n: room.players.size });
    return;
  }
  if (room.players.size === 0) { clearInterval(room.timer); return; }
  toRoom(room, { t: 'left', id: p.id });
  if (room.host === p) {
    room.host = [...room.players][0];
    toRoom(room, { t: 'host', id: room.host.id });
  }
}

/* ---------- WebSocket ---------- */
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024, perMessageDeflate: false });

wss.on('connection', (ws) => {
  const p = { ws, id: nextId++, name: 'Jogador', skin: 0, room: null, alive: true, cnt: 0 };
  players.add(p);
  send(p, { t: 'hi', id: p.id });
  ws.on('pong', () => { p.alive = true; });

  ws.on('message', (data) => {
    if (++p.cnt > MAX_MSG_PER_SEC) return; // anti-flood simples
    let m;
    try { m = JSON.parse(data.toString()); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    const room = p.room;
    switch (m.t) {
      case 'join': {
        p.name = String(m.n || 'Jogador').replace(/[<>&"'`]/g, '').slice(0, 12) || 'Jogador';
        p.skin = clamp(int(m.skin), 0, 40);
        const mode = clamp(int(m.m), 0, 6);
        joinRoom(p, mode, m.du ? 1 : 0, m.dq ? 1 : 0);
        break;
      }
      case 'leave': leaveRoom(p); break;
      case 'p': {
        if (!room || !room.started) break;
        const x = num(m.x), y = num(m.y), z = num(m.z);
        toRoom(room, { t: 'p', id: p.id, x, y, z, yaw: num(m.yaw), w: clamp(int(m.w), 0, 3), n: m.n ? 1 : 0, c: m.c ? 1 : 0 }, p);
        break;
      }
      case 'f': {
        if (!room || !room.started) break;
        const a = vec3(m.a), b = vec3(m.b);
        if (a && b) toRoom(room, { t: 'f', a, b, w: m.w == null ? null : clamp(int(m.w), -1, 3) }, p);
        break;
      }
      case 'pk': if (room && room.started) toRoom(room, { t: 'pk', i: clamp(int(m.i), 0, 5000) }, p); break;
      case 'em': if (room && room.started) toRoom(room, { t: 'em', id: p.id, k: clamp(int(m.k), 0, 3) }, p); break;
      case 'dmg': {
        if (!room || !room.started) break;
        const to = [...room.players].find(q => q.id === int(m.to));
        if (to && to !== p) send(to, { t: 'dmg', from: p.id, d: clamp(num(m.d), 0, 150), bot: m.bot ? 1 : 0 });
        break;
      }
      case 'hit': { // dano em bot → vai para o host
        if (!room || !room.started || !room.host || room.host === p) break;
        send(room.host, { t: 'hit', i: clamp(int(m.i), 0, 100), d: clamp(num(m.d), 0, 150), from: p.id });
        break;
      }
      case 'd': if (room && room.started) toRoom(room, { t: 'd', id: p.id, by: int(m.by) }, p); break;
      case 'rv': {
        if (!room || !room.started) break;
        const pos = vec3(m.p);
        if (pos) toRoom(room, { t: 'rv', id: p.id, a: m.a ? 1 : 0, i: int(m.i), p: pos }, p);
        break;
      }
      case 'rd': { // modo Rodadas: troca de rodada sincronizada (só a 1ª solicitação vale)
        if (!room || !room.started || room.m !== 6) break;
        const n = int(m.n);
        if (n === room.rd + 1 && n <= 3) { room.rd = n; toRoom(room, { t: 'rd', n }); }
        break;
      }
      case 'b': { // estado dos bots — só o host pode enviar
        if (!room || !room.started || room.host !== p || !Array.isArray(m.a) || m.a.length > 40) break;
        toRoom(room, { t: 'b', a: m.a }, p);
        break;
      }
    }
  });

  const cleanup = () => { leaveRoom(p); players.delete(p); };
  ws.on('close', cleanup);
  ws.on('error', cleanup);
});

setInterval(() => { for (const p of players) p.cnt = 0; }, 1000);
setInterval(() => {
  for (const p of players) {
    if (!p.alive) { try { p.ws.terminate(); } catch (e) {} continue; }
    p.alive = false;
    try { p.ws.ping(); } catch (e) {}
  }
}, 30000);

server.listen(PORT, () => console.log(`BATTLE PRIVS online na porta ${PORT}`));
process.on('SIGTERM', () => { server.close(() => process.exit(0)); });
