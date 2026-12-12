/* WebSocket-реле для дуэли Мини-Доты: пересылает сообщения между хостом и гостем комнаты */
const http = require('http');
const { WebSocketServer } = require('ws');
const port = process.env.PORT || 9000;
const rooms = new Map(); // code -> {host, guest}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
  res.end('mini-dota relay ok, rooms: ' + rooms.size);
});
const wss = new WebSocketServer({ server, path: '/relay' });
const snd = (ws, o) => { try { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); } catch (e) {} };

wss.on('connection', (ws, req) => {
  const u = new URL(req.url, 'http://x');
  const code = (u.searchParams.get('room') || '').toUpperCase().slice(0, 12);
  const role = u.searchParams.get('role');
  if (!code || (role !== 'host' && role !== 'guest')) { ws.close(); return; }
  ws.isAlive = true; ws.on('pong', () => (ws.isAlive = true));
  let r = rooms.get(code);

  if (role === 'host') {
    if (r && r.host && r.host.readyState === 1) { snd(ws, { __s: 'taken' }); ws.close(); return; }
    r = { host: ws, guest: null }; rooms.set(code, r);
    snd(ws, { __s: 'hosted' });
  } else {
    if (!r || !r.host || r.host.readyState !== 1) { snd(ws, { __s: 'nohost' }); ws.close(); return; }
    if (r.guest && r.guest.readyState === 1) { snd(ws, { t: 'full' }); setTimeout(() => ws.close(), 300); return; }
    r.guest = ws;
    snd(r.host, { __s: 'peer' }); snd(ws, { __s: 'peer' });
  }

  ws.on('message', (d) => {
    const cur = rooms.get(code); if (!cur) return;
    const other = ws === cur.host ? cur.guest : ws === cur.guest ? cur.host : null;
    try { if (other && other.readyState === 1) other.send(d.toString()); } catch (e) {}
  });
  ws.on('close', () => {
    const cur = rooms.get(code); if (!cur) return;
    if (ws === cur.host) { snd(cur.guest, { __s: 'left' }); try { cur.guest && cur.guest.close(); } catch (e) {} rooms.delete(code); }
    else if (ws === cur.guest) { cur.guest = null; snd(cur.host, { __s: 'left' }); }
  });
});

setInterval(() => wss.clients.forEach((w) => { if (!w.isAlive) return w.terminate(); w.isAlive = false; try { w.ping(); } catch (e) {} }), 25000);
server.listen(port, () => console.log('relay on port ' + port));
