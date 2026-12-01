'use strict';
const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const { WebSocketServer, WebSocket } = require('ws');
const PORT = Number(process.env.PORT || 3000);
const MAX_PLAYERS = 4;
const rooms = new Map();
const indexPath = path.join(__dirname, 'index.html');

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (url.pathname === '/health') {
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8' });
    return res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
  }
  if (url.pathname === '/' || url.pathname === '/index.html') {
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
    return fs.createReadStream(indexPath).pipe(res);
  }
  res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('Not found');
});
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 16 * 1024 });
const send = (ws, data) => { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data)); };
const broadcast = (room, data, except) => { for (const p of room.players.values()) if (p !== except) send(p, data); };
const lobby = room => broadcast(room, { type: 'lobby', members: [...room.players.keys()] });
function removePlayer(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  if (room.host === ws) {
    broadcast(room, { type: 'room_closed' }, ws);
    for (const p of room.players.values()) { p.room = null; try { p.close(1000, 'Host left'); } catch {} }
    rooms.delete(room.code);
    return;
  }
  room.players.delete(ws.clientId);
  room.states.delete(ws.clientId);
  lobby(room);
}
function fail(ws, code) { send(ws, { type: 'error', code }); try { ws.close(1008, code); } catch {} }

wss.on('connection', ws => {
  ws.clientId = crypto.randomUUID();
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return fail(ws, 'bad-message'); }
    if (!msg || typeof msg.type !== 'string') return;
    if (msg.type === 'create') {
      const code = String(msg.room || '').toLowerCase().replace(/[^a-z0-9]/g, '').slice(0, 8);
      if (!code) return fail(ws, 'bad-room');
      if (rooms.has(code)) return fail(ws, 'taken');
      const room = { code, host: ws, players: new Map(), states: new Map(), started: false };
      room.players.set(ws.clientId, ws);
      rooms.set(code, room); ws.room = room;
      return send(ws, { type: 'created', id: ws.clientId, members: [...room.players.keys()], started: false });
    }
    if (msg.type === 'join') {
      const code = String(msg.room || '').toLowerCase().replace(/[^a-z0-9]/g, '').slice(0, 8);
      const room = rooms.get(code);
      if (!room) return fail(ws, 'not-found');
      if (room.players.size >= MAX_PLAYERS) return fail(ws, 'full');
      if (room.started) return fail(ws, 'already-started');
      room.players.set(ws.clientId, ws); ws.room = room;
      send(ws, { type: 'joined', id: ws.clientId, members: [...room.players.keys()], started: room.started });
      lobby(room);
      for (const [id, presence] of room.states) send(ws, { type: 'state', id, presence });
      return;
    }
    const room = ws.room;
    if (!room || !room.players.has(ws.clientId)) return;
    if (msg.type === 'state') {
      const presence = msg.presence && typeof msg.presence === 'object' ? msg.presence : {};
      room.states.set(ws.clientId, presence);
      return broadcast(room, { type: 'state', id: ws.clientId, presence }, ws);
    }
    if (msg.type === 'start' && room.host === ws) {
      room.started = true;
      return broadcast(room, { type: 'start' }, ws);
    }
    if (msg.type === 'leave') { removePlayer(ws); try { ws.close(1000, 'Left'); } catch {} }
  });
  ws.on('close', () => removePlayer(ws));
  ws.on('error', () => removePlayer(ws));
});
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false; ws.ping();
  }
}, 30000);
server.listen(PORT, '0.0.0.0', () => console.log(`Kurilka 3D server listening on ${PORT}`));
server.on('close', () => clearInterval(heartbeat));
