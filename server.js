// Booster Club TCG — serveur relais multijoueur (aucune dépendance).
// Lancer : node server.js   (port via la variable PORT, 8080 par défaut)
// Le jeu s'y connecte avec ws://localhost:8080 ou wss://ton-domaine ; ajoute ?room=nom pour séparer des groupes d'amis.
const http = require('http'), crypto = require('crypto');
const PORT = +process.env.PORT || 8080, MAX = 256 * 1024, MAXROOM = 100;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const rooms = new Map();
let nid = 0;

const srv = http.createServer((q, r) => {
  r.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  r.end('Booster Club TCG : serveur multijoueur OK\n');
});

function frame(op, buf) {
  const n = buf.length;
  let h;
  if (n < 126) h = Buffer.from([0x80 | op, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | op; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x80 | op; h[1] = 127; h.writeUInt32BE(0, 2); h.writeUInt32BE(n, 6); }
  return Buffer.concat([h, buf]);
}
function send(c, o) { if (!c.dead) try { c.sock.write(frame(1, Buffer.from(JSON.stringify(o)))); } catch (e) {} }
const listOf = room => [...room.values()].map(c => ({ id: c.id, p: c.p }));
function bcast(room, left) { const list = listOf(room); for (const c of room.values()) send(c, { k: 'peers', list, left: left || [] }); }
function drop(c) {
  if (c.dead) return;
  c.dead = true;
  try { c.sock.destroy(); } catch (e) {}
  const room = rooms.get(c.room);
  if (!room) return;
  room.delete(c.id);
  if (room.size) bcast(room, [c.id]); else rooms.delete(c.room);
}

function onText(c, txt) {
  let m; try { m = JSON.parse(txt); } catch (e) { return; }
  const room = rooms.get(c.room);
  if (!room || !m || typeof m !== 'object') return;
  if (m.k === 'pres' && m.p && typeof m.p === 'object' && JSON.stringify(m.p).length < 2000) {
    c.p = m.p; bcast(room);
  } else if (m.k === 'ev' && typeof m.ch === 'string' && m.ch.length <= 32) {
    for (const o of room.values()) if (o !== c) send(o, { k: 'ev', ch: m.ch, d: m.d, from: c.id });
  }
}

function onData(c, chunk) {
  c.buf = Buffer.concat([c.buf, chunk]);
  for (;;) {
    const b = c.buf;
    if (b.length < 2) return;
    const fin = b[0] & 0x80, op = b[0] & 0x0f, masked = b[1] & 0x80;
    let len = b[1] & 0x7f, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; if (b.readUInt32BE(2)) return drop(c); len = b.readUInt32BE(6); off = 10; }
    if (!masked || len > MAX) return drop(c);
    if (b.length < off + 4 + len) return;
    const mask = b.subarray(off, off + 4), pl = Buffer.from(b.subarray(off + 4, off + 4 + len));
    for (let i = 0; i < len; i++) pl[i] ^= mask[i & 3];
    c.buf = b.subarray(off + 4 + len);
    if (op === 0x8) return drop(c);
    if (op === 0x9) { try { c.sock.write(frame(0xA, pl)); } catch (e) {} continue; }
    if (op === 0xA) { c.alive = true; continue; }
    if (op === 0x1 || op === 0x0) {
      if (op === 0x1) c.frag = [];
      c.frag.push(pl);
      if (c.frag.reduce((s, x) => s + x.length, 0) > MAX) return drop(c);
      if (fin) { const t = Buffer.concat(c.frag).toString('utf8'); c.frag = []; onText(c, t); }
    }
  }
}

srv.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || String(req.headers.upgrade).toLowerCase() !== 'websocket') return sock.destroy();
  let name = 'main';
  try { name = (new URL(req.url, 'http://x').searchParams.get('room') || 'main').slice(0, 40); } catch (e) {}
  if (!rooms.has(name)) rooms.set(name, new Map());
  const room = rooms.get(name);
  if (room.size >= MAXROOM) return sock.destroy();
  const acc = crypto.createHash('sha1').update(key + GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = { sock, room: name, id: 'p' + (++nid).toString(36) + crypto.randomBytes(3).toString('hex'), p: {}, buf: Buffer.alloc(0), frag: [], alive: true, dead: false };
  room.set(c.id, c);
  sock.on('data', d => onData(c, d));
  sock.on('error', () => drop(c));
  sock.on('close', () => drop(c));
  send(c, { k: 'hello', id: c.id });
  bcast(room);
});

// Ping toutes les 25 s : garde la connexion ouverte derrière les proxys et supprime les joueurs fantômes.
setInterval(() => {
  for (const room of rooms.values()) for (const c of [...room.values()]) {
    if (!c.alive) { drop(c); continue; }
    c.alive = false;
    try { c.sock.write(frame(0x9, Buffer.alloc(0))); } catch (e) {}
  }
}, 25000);

srv.listen(PORT, () => console.log('Serveur Booster Club TCG prêt sur le port ' + PORT));
