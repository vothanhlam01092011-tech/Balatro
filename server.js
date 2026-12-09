// Bad Hand Bureau server: serves the game and runs the multiplayer broker.
//
// The game's built-in versus mode talks the PeerJS signalling protocol. This file
// implements that protocol (rooms = peer ids), so players find each other through
// YOUR server instead of the public peerjs.com one. If a direct WebRTC link can't
// be made (strict NATs / mobile data) the game tunnels its messages through this
// same WebSocket, so it works on any network.
//
// To build your own multiplayer rules later, add message handling in `relay()`.

const http = require('http');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const HTML_PATH = path.join(__dirname, 'public', 'index.html');

// ---- static page (read once, pre-compressed) ----
const html = fs.readFileSync(HTML_PATH);
const htmlGz = zlib.gzipSync(html, { level: 6 });
const htmlBr = zlib.brotliCompressSync(html, { params: { [zlib.constants.BROTLI_PARAM_QUALITY]: 5 } }); // low quality = fast boot

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/healthz') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (url === '/stats') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ peers: peers.size }));
  }
  if (url === '/' || url === '/index.html') {
    const ae = String(req.headers['accept-encoding'] || '');
    const head = { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', Vary: 'Accept-Encoding' };
    if (/\bbr\b/.test(ae)) { res.writeHead(200, { ...head, 'Content-Encoding': 'br' }); return res.end(htmlBr); }
    if (/\bgzip\b/.test(ae)) { res.writeHead(200, { ...head, 'Content-Encoding': 'gzip' }); return res.end(htmlGz); }
    res.writeHead(200, head); return res.end(html);
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('Not found');
});

// ---- PeerJS-compatible broker ----
const peers = new Map(); // id -> WebSocket
const wss = new WebSocketServer({ noServer: true });
const RELAYED = new Set(['OFFER', 'ANSWER', 'CANDIDATE', 'LEAVE', 'EXPIRE']);

server.on('upgrade', (req, socket, head) => {
  const u = new URL(req.url, 'http://x');
  if (u.pathname !== '/peerjs') return socket.destroy();
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, u));
});

const send = (ws, obj) => { if (ws.readyState === 1) ws.send(JSON.stringify(obj)); };

wss.on('connection', (ws, u) => {
  const id = (u.searchParams.get('id') || '').slice(0, 64);
  if (!id) { send(ws, { type: 'ERROR', payload: { msg: 'No id' } }); return ws.close(); }
  if (peers.has(id)) { send(ws, { type: 'ID-TAKEN', payload: { msg: 'ID is taken' } }); return ws.close(); }

  peers.set(id, ws);
  ws.isAlive = true;
  send(ws, { type: 'OPEN' });

  ws.on('message', (data) => {
    ws.isAlive = true;
    if (data.length > 64 * 1024) return;
    let m; try { m = JSON.parse(data); } catch { return; }
    if (m.type === 'HEARTBEAT') return;
    if (RELAYED.has(m.type) && m.dst) relay(id, m);
  });
  ws.on('close', () => { if (peers.get(id) === ws) peers.delete(id); });
  ws.on('error', () => {});
});

function relay(srcId, m) {
  const dst = peers.get(m.dst);
  if (dst) send(dst, { type: m.type, src: srcId, dst: m.dst, payload: m.payload });
  else if (m.type !== 'LEAVE' && m.type !== 'EXPIRE') send(peers.get(srcId), { type: 'EXPIRE', src: m.dst });
}

// Drop dead connections (Render's proxy closes idle sockets; the game heartbeats every 5 s).
setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch {}
  }
}, 30000);
wss.on('connection', (ws) => ws.on('pong', () => { ws.isAlive = true; }));

server.listen(PORT, () => console.log(`Bad Hand Bureau on :${PORT}`));
