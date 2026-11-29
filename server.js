const http = require('http');
const net = require('net');
const dgram = require('dgram');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const ID = (process.env.APP_ID || 'abdc755d-84c4-48b0-b445-7bc465d8f411').toLowerCase();
const ID_BYTES = Buffer.from(ID.replace(/-/g, ''), 'hex');
const PATH = '/' + ID;
const started = Date.now();
let requests = 0;

function page() {
  const up = Math.floor((Date.now() - started) / 1000);
  return '<!doctype html><html lang="en"><head><meta charset="utf-8">' +
    '<meta name="viewport" content="width=device-width, initial-scale=1">' +
    '<title>Edge Status</title><style>body{font-family:system-ui,sans-serif;margin:2rem;color:#222}' +
    '.ok{color:#137333;font-weight:600}</style></head><body>' +
    '<h1>Edge Status</h1><p class="ok">Service is running.</p>' +
    '<p>Uptime: ' + up + 's<br>Requests served: ' + requests + '</p>' +
    '</body></html>';
}

const server = http.createServer((req, res) => {
  requests++;
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/' || url.pathname === '/index.html') {
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(page());
    return;
  }
  if (url.pathname === PATH) {
    res.writeHead(400, { 'Content-Type': 'text/plain' });
    res.end('Bad Request');
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('Not Found');
});

function tryParse(buf) {
  if (buf.length > 65536) return false;
  if (buf.length < 18) return null;
  if (buf[0] !== 0) return false;
  if (!buf.subarray(1, 17).equals(ID_BYTES)) return false;
  const addonsLen = buf[17];
  let off = 18 + addonsLen;
  if (buf.length < off + 4) return null;
  const cmd = buf[off]; off += 1;
  const port = buf.readUInt16BE(off); off += 2;
  const atyp = buf[off]; off += 1;
  let host;
  if (atyp === 1) {
    if (buf.length < off + 4) return null;
    host = Array.from(buf.subarray(off, off + 4)).join('.');
    off += 4;
  } else if (atyp === 2) {
    if (buf.length < off + 1) return null;
    const len = buf[off]; off += 1;
    if (buf.length < off + len) return null;
    host = buf.subarray(off, off + len).toString('utf8');
    off += len;
  } else if (atyp === 3) {
    if (buf.length < off + 16) return null;
    const parts = [];
    for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(off + i).toString(16));
    host = parts.join(':');
    off += 16;
  } else {
    return false;
  }
  return { cmd, host, port, rest: Buffer.from(buf.subarray(off)) };
}

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname !== PATH) {
    socket.write('HTTP/1.1 404 Not Found\r\n\r\n');
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
});

wss.on('connection', (ws) => {
  let buf = Buffer.alloc(0);
  let stage = 'header';
  let tcp = null;
  let udp = null;
  let udpTarget = null;
  let udpBuf = Buffer.alloc(0);
  let pending = [];
  let alive = true;

  const timer = setInterval(() => {
    if (!alive) { ws.terminate(); return; }
    alive = false;
    try { ws.ping(); } catch (e) { /* ignore */ }
  }, 30000);
  ws.on('pong', () => { alive = true; });

  function cleanup() {
    clearInterval(timer);
    if (tcp) tcp.destroy();
    if (udp) { try { udp.close(); } catch (e) { /* ignore */ } }
  }

  function handleUdp(data) {
    udpBuf = Buffer.concat([udpBuf, data]);
    while (udpBuf.length >= 2) {
      const len = udpBuf.readUInt16BE(0);
      if (udpBuf.length < 2 + len) break;
      const packet = udpBuf.subarray(2, 2 + len);
      udpBuf = Buffer.from(udpBuf.subarray(2 + len));
      udp.send(packet, udpTarget.port, udpTarget.host);
    }
  }

  ws.on('message', (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (stage === 'header') {
      buf = Buffer.concat([buf, chunk]);
      const parsed = tryParse(buf);
      if (parsed === null) return;
      if (parsed === false) { ws.close(); return; }
      buf = Buffer.alloc(0);
      const { cmd, host, port, rest } = parsed;
      if (cmd === 1) {
        stage = 'tcp-pending';
        tcp = net.connect(port, host, () => {
          stage = 'tcp';
          if (ws.readyState === ws.OPEN) ws.send(Buffer.from([0, 0]));
          if (rest.length) tcp.write(rest);
          for (const p of pending) tcp.write(p);
          pending = [];
        });
        tcp.on('data', (d) => { if (ws.readyState === ws.OPEN) ws.send(d); });
        tcp.on('error', () => ws.close());
        tcp.on('close', () => ws.close());
      } else if (cmd === 2) {
        stage = 'udp';
        udpTarget = { host, port };
        udp = dgram.createSocket('udp4');
        udp.on('message', (msg) => {
          const hdr = Buffer.alloc(2);
          hdr.writeUInt16BE(msg.length, 0);
          if (ws.readyState === ws.OPEN) ws.send(Buffer.concat([hdr, msg]));
        });
        udp.on('error', () => ws.close());
        if (ws.readyState === ws.OPEN) ws.send(Buffer.from([0, 0]));
        if (rest.length) handleUdp(rest);
      } else {
        ws.close();
      }
      return;
    }
    if (stage === 'tcp-pending') { pending.push(chunk); return; }
    if (stage === 'tcp') { tcp.write(chunk); return; }
    if (stage === 'udp') { handleUdp(chunk); }
  });

  ws.on('close', cleanup);
  ws.on('error', cleanup);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log('listening on ' + PORT);
});
