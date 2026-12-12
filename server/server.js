// Douala BR online server: matchmaking (50 players, bots fill the rest), message relay, kills leaderboard.
// Run:  npm install && npm start      (Render / Railway / Fly / any Node host; uses the PORT variable)
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const MAX = 50;                                   // players per match
const WAIT_MS = +process.env.WAIT_MS || 20000;    // countdown before the match starts (bots fill the empty slots)
const LB_FILE = path.join(__dirname, 'leaderboard.json');

let lb = {};
try { lb = JSON.parse(fs.readFileSync(LB_FILE, 'utf8')); } catch (e) {}
let dirty = false;
setInterval(() => { if (dirty) { dirty = false; try { fs.writeFileSync(LB_FILE, JSON.stringify(lb)); } catch (e) {} } }, 10000);
const addLB = (name, field) => { const o = lb[name] || (lb[name] = { kills: 0, wins: 0 }); o[field]++; dirty = true; };

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  if (req.url.startsWith('/leaderboard')) {
    const rows = Object.entries(lb).map(([name, v]) => ({ name, kills: v.kills, wins: v.wins })).sort((a, b) => b.kills - a.kills).slice(0, 20);
    res.setHeader('Content-Type', 'application/json'); return res.end(JSON.stringify(rows));
  }
  res.end('Douala BR server is running. Players online: ' + clients.size);
});
const wss = new WebSocketServer({ server, maxPayload: 20000 });

let nextId = 1, waiting = null;
const clients = new Map();                         // id -> client
const send = (c, o) => { try { if (c.ws.readyState === 1) c.ws.send(JSON.stringify(o)); } catch (e) {} };
const clean = (s, n) => String(s || '').replace(/[<>&"'`]/g, '').slice(0, n);
const online = () => { for (const c of clients.values()) send(c, { t: 'online', n: clients.size }); };

function startRoom(room) {
  if (room.state !== 'waiting' || !room.players.size) return;
  room.state = 'playing'; clearTimeout(room.timer); clearInterval(room.tick);
  if (waiting === room) waiting = null;
  const players = [...room.players.values()].map(p => ({ id: p.id, name: p.name, skin: p.skin, pick: p.pick }));
  room.host = players[0].id;
  const seed = (Math.random() * 1e9) | 0;
  for (const p of room.players.values()) send(p, { t: 'start', seed, host: room.host, players, max: MAX });
}
function leaveRoom(c) {
  const room = c.room; if (!room) return; c.room = null;
  room.players.delete(c.id);
  if (!room.players.size) { clearTimeout(room.timer); clearInterval(room.tick); if (waiting === room) waiting = null; return; }
  if (room.state === 'playing') {
    for (const p of room.players.values()) send(p, { t: 'left', id: c.id });
    if (room.host === c.id) { room.host = room.players.keys().next().value; for (const p of room.players.values()) send(p, { t: 'host', id: room.host }); }
  }
}
function lobbyInfo(room) {
  const left = Math.max(0, Math.ceil((room.startAt - Date.now()) / 1000));
  for (const p of room.players.values()) send(p, { t: 'lobby', n: room.players.size, max: MAX, in: left });
}

wss.on('connection', ws => {
  const c = { ws, id: 'p' + (nextId++), name: 'Player', skin: 0, pick: 0, room: null };
  clients.set(c.id, c);
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    switch (m.t) {
      case 'hello': send(c, { t: 'hi', id: c.id, online: clients.size }); online(); break;
      case 'join': {
        leaveRoom(c);
        c.name = clean(m.name, 16) || 'Player'; c.skin = (m.skin | 0) % 40; c.pick = (m.pick | 0) % 10;
        if (!waiting) {
          const room = waiting = { players: new Map(), state: 'waiting', host: null, startAt: Date.now() + WAIT_MS };
          room.timer = setTimeout(() => startRoom(room), WAIT_MS);
          room.tick = setInterval(() => lobbyInfo(room), 1000);
        }
        c.room = waiting; waiting.players.set(c.id, c);
        lobbyInfo(waiting);
        if (waiting.players.size >= MAX) startRoom(waiting);
        break;
      }
      case 'startnow': if (c.room && c.room.state === 'waiting') startRoom(c.room); break;
      case 'leaveq': case 'leave': leaveRoom(c); break;
      case 'win': if (c.room) addLB(c.name, 'wins'); break;
      case 'r': {            // relay a game message to the room (or to one player)
        const room = c.room; if (!room || room.state !== 'playing' || !m.m) break;
        if (m.m.t === 'die' && m.m.by && m.m.by !== m.m.id) { const k = room.players.get(m.m.by); if (k) addLB(k.name, 'kills'); }   // a human killed someone
        const out = { t: 'r', from: c.id, m: m.m };
        if (m.to) { const p = room.players.get(m.to); if (p) send(p, out); }
        else for (const p of room.players.values()) if (p !== c) send(p, out);
        break;
      }
    }
  });
  ws.on('close', () => { leaveRoom(c); clients.delete(c.id); online(); });
  ws.on('error', () => {});
});
server.listen(PORT, () => console.log('Douala BR server on port ' + PORT));
