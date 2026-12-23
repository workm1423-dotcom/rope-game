'use strict';
// Rope Mates room server. No npm packages needed: node server.js
const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');

const PORT = Number(process.env.PORT) || 8080;
const VERSION = '1.0.0';            // must match VERSION in index.html
const MAX_MSG = 64 * 1024;
const HOLD_SLOT_MS = 45000;         // how long a dropped player's seat is kept
const rooms = new Map();            // code -> { seats: [host, guest], snapshot }

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/' || url === '/index.html') {
    fs.readFile(path.join(__dirname, 'index.html'), (err, data) => {
      if (err) { res.writeHead(404); return res.end('index.html must sit next to server.js'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      res.end(data);
    });
  } else if (url === '/version') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ version: VERSION, rooms: rooms.size }));
  } else { res.writeHead(404); res.end('Not found'); }
});

function frame(opcode, payload) {
  const n = payload.length;
  let head;
  if (n < 126) head = Buffer.from([0x80 | opcode, n]);
  else if (n < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | opcode; head[1] = 126; head.writeUInt16BE(n, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | opcode; head[1] = 127; head.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([head, payload]);
}

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key) return socket.destroy();
  const accept = crypto.createHash('sha1')
    .update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`);
  socket.setNoDelay(true);
  handleClient(socket);
});

function handleClient(socket) {
  let buf = Buffer.alloc(0), parts = [], partsLen = 0;
  const c = {
    room: null, seat: -1, lastSeen: Date.now(), dead: false,
    send(obj) { if (!c.dead) socket.write(frame(1, Buffer.from(JSON.stringify(obj)))); },
    close() {
      if (c.dead) return;
      socket.end(frame(8, Buffer.alloc(0)));
      drop();
      setTimeout(() => socket.destroy(), 1000).unref();
    }
  };
  clients.add(c);

  function drop() {
    if (c.dead) return;
    c.dead = true;
    clients.delete(c);
    const room = rooms.get(c.room);
    if (!room) return;
    const seat = room.seats[c.seat];
    if (!seat || seat.client !== c) return;   // seat was already taken over by a reconnect
    seat.client = null;
    seat.goneAt = Date.now();
    const other = room.seats[1 - c.seat];
    if (other && other.client) other.client.send({ t: 'peer', name: seat.name, online: false });
  }

  socket.on('data', chunk => {
    c.lastSeen = Date.now();
    buf = Buffer.concat([buf, chunk]);
    while (!c.dead && buf.length >= 2) {
      const fin = buf[0] & 0x80, op = buf[0] & 0x0f, masked = buf[1] & 0x80;
      let len = buf[1] & 0x7f, off = 2;
      if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (buf.length < 10) return; len = Number(buf.readBigUInt64BE(2)); off = 10; }
      if (!masked || len > MAX_MSG) return c.close();
      if (buf.length < off + 4 + len) return;
      const mask = buf.subarray(off, off + 4);
      const data = Buffer.from(buf.subarray(off + 4, off + 4 + len));
      for (let i = 0; i < data.length; i++) data[i] ^= mask[i & 3];
      buf = buf.subarray(off + 4 + len);
      if (op === 8) return c.close();
      if (op === 9) { socket.write(frame(10, data)); continue; }
      if (op === 10) continue;
      parts.push(data); partsLen += data.length;
      if (partsLen > MAX_MSG) return c.close();
      if (!fin) continue;
      const text = Buffer.concat(parts).toString('utf8');
      parts = []; partsLen = 0;
      let msg;
      try { msg = JSON.parse(text); } catch { continue; }
      if (msg && typeof msg === 'object') onMessage(c, msg);
    }
  });
  socket.on('close', drop);
  socket.on('error', drop);
}

const clients = new Set();

function fail(c, code, msg) { c.send({ t: 'error', code, msg }); }

function onMessage(c, m) {
  if (m.t === 'ping') return c.send({ t: 'pong', ts: m.ts });
  if (m.t === 'create' || m.t === 'join') return enter(c, m);
  const room = rooms.get(c.room);
  if (!room) return;
  if (m.t === 'leave') {
    const other = room.seats[1 - c.seat];
    if (c.seat === 0) {
      rooms.delete(c.room);
      if (other && other.client) fail(other.client, 'closed', 'The host left the room.');
    } else {
      room.seats[1] = null;
      if (other && other.client) other.client.send({ t: 'peer', name: null, online: false });
    }
    c.room = null;
    return;
  }
  // Only the host may send state; only the guest may send input.
  if (m.t === 'state' && c.seat === 0) room.snapshot = m.s;
  else if (!((m.t === 'input' || m.t === 'retry') && c.seat === 1) && m.t !== 'away') return;
  const other = room.seats[1 - c.seat];
  if (other && other.client) other.client.send(m);
}

function enter(c, m) {
  if (m.v !== VERSION) return fail(c, 'version', `Version mismatch: server ${VERSION}, game ${String(m.v).slice(0, 12)}. Reload the page.`);
  const code = String(m.room || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 8);
  const token = String(m.token || '').slice(0, 40);
  const name = String(m.name || 'Climber').replace(/[\u0000-\u001f]/g, '').slice(0, 12) || 'Climber';
  if (code.length < 3 || !token) return fail(c, 'bad', 'Room code needs at least 3 letters or numbers.');

  let room = rooms.get(code);
  let seat = room ? room.seats.findIndex(s => s && s.token === token) : -1;
  if (seat < 0) {
    if (m.t === 'create') {
      if (room) return fail(c, 'taken', 'That code is in use. Pick another, or tap Join.');
      if (rooms.size >= 500) return fail(c, 'busy', 'Server is full. Try again later.');
      room = { seats: [null, null], snapshot: null };
      rooms.set(code, room);
      seat = 0;
    } else {
      if (!room) return fail(c, 'noroom', 'No room with that code yet. Ask the host to create it.');
      if (room.seats[1]) return fail(c, 'full', 'That room already has two climbers.');
      seat = 1;
    }
  }
  const old = room.seats[seat] && room.seats[seat].client;
  room.seats[seat] = { token, name, client: c, goneAt: 0 };
  c.room = code; c.seat = seat;
  if (old && old !== c) { fail(old, 'replaced', 'This seat was opened somewhere else.'); old.close(); }

  const other = room.seats[1 - seat];
  c.send({ t: 'joined', role: seat + 1, room: code, v: VERSION,
    peer: other ? { name: other.name, online: !!other.client } : null,
    snapshot: room.snapshot });
  if (other && other.client) other.client.send({ t: 'peer', name, online: true });
}

setInterval(() => {
  const now = Date.now();
  for (const c of clients) if (now - c.lastSeen > 15000) c.close();   // clients ping every 2 s
  for (const [code, room] of rooms) {
    const [host, guest] = room.seats;
    if (host && !host.client && now - host.goneAt > HOLD_SLOT_MS) {
      if (guest && guest.client) fail(guest.client, 'closed', 'The host did not come back.');
      rooms.delete(code);
    } else if (guest && !guest.client && now - guest.goneAt > HOLD_SLOT_MS) {
      room.seats[1] = null;
      if (host && host.client) host.client.send({ t: 'peer', name: null, online: false });
    }
  }
}, 3000);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Rope Mates ${VERSION} is running.`);
  console.log(`  This computer:  http://localhost:${PORT}`);
  for (const list of Object.values(os.networkInterfaces()))
    for (const i of list || [])
      if (i.family === 'IPv4' && !i.internal) console.log(`  Phones on Wi-Fi: http://${i.address}:${PORT}`);
});
