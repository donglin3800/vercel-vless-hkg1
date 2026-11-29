'use strict';
/*
 * VLESS + WebSocket relay, written from scratch for Vercel Functions.
 *
 * One file, one dependency (`ws`). No template, no copied server code.
 *
 * How it works
 * - A client opens a WebSocket to /ws and sends a VLESS request as the
 *   first binary message(s): version(1) + UUID(16) + addon-len(1) +
 *   addon + command(1) + port(2) + address-type(1) + address + payload.
 * - command 1 = TCP, 2 = UDP. MUX (3) is refused.
 * - The server checks the UUID against the VLESS_UUID environment
 *   variable (never hard-coded here), dials the target with net/dgram,
 *   and relays bytes both ways. The first relayed chunk is prefixed
 *   with the 2-byte VLESS response header [version=0, addon-len=0].
 * - Vercel Hobby closes a function invocation after 300 s, so a
 *   WebSocket lives at most 5 minutes; clients must reconnect.
 *   That is a platform limit, not a bug in this file.
 */
const http = require('http');
const net = require('net');
const dgram = require('dgram');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const WS_PATH = process.env.VLESS_PATH || '/ws';

function uuidToBytes(text) {
  if (!text) return null;
  const hex = String(text).trim().replace(/-/g, '');
  if (!/^[0-9a-fA-F]{32}$/.test(hex)) return null;
  return Buffer.from(hex, 'hex');
}

function uuidMatches(received, expected) {
  if (!expected || !received || received.length !== 16) return false;
  return crypto.timingSafeEqual(received, expected);
}

// Parse a VLESS request header from the front of `buf`.
// Returns null when more bytes are needed, or an object:
// { headerLength, command, port, host, payload }.
// Throws on a malformed header (bad version / address type).
function parseHeader(buf) {
  if (buf.length < 18) return null; // version + uuid + addon-len
  const version = buf[0];
  if (version !== 0) throw new Error('unsupported vless version: ' + version);
  const addonLen = buf[17];
  let off = 18 + addonLen;
  if (buf.length < off + 1 + 2 + 1) return null;
  const command = buf[off];
  off += 1;
  const port = buf.readUInt16BE(off);
  off += 2;
  const addrType = buf[off];
  off += 1;
  let host;
  if (addrType === 1) {
    if (buf.length < off + 4) return null;
    host = Array.from(buf.subarray(off, off + 4)).join('.');
    off += 4;
  } else if (addrType === 2) {
    if (buf.length < off + 1) return null;
    const len = buf[off];
    off += 1;
    if (buf.length < off + len) return null;
    host = buf.subarray(off, off + len).toString('utf8');
    off += len;
  } else if (addrType === 3) {
    if (buf.length < off + 16) return null;
    const parts = [];
    for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(off + i).toString(16));
    host = parts.join(':');
    off += 16;
  } else {
    throw new Error('unsupported address type: ' + addrType);
  }
  return { headerLength: off, command, port, host, payload: buf.subarray(off) };
}

function handleConnection(ws, req) {
  const expectedUuid = uuidToBytes(process.env.VLESS_UUID);
  if (!expectedUuid) {
    ws.close(1011, 'server uuid not configured');
    return;
  }

  let header = null; // parsed header once known
  let inbound = Buffer.alloc(0); // bytes not yet consumed (pre-header, or UDP frames)
  let target = null; // net.Socket for TCP, dgram.Socket for UDP
  let targetKind = null;
  let responseHeaderSent = false;
  let closed = false;

  function sendDownstream(chunk) {
    if (closed || ws.readyState !== ws.OPEN) return;
    if (!responseHeaderSent) {
      responseHeaderSent = true;
      ws.send(Buffer.concat([Buffer.from([0, 0]), chunk]), { binary: true });
    } else {
      ws.send(chunk, { binary: true });
    }
  }

  function cleanup() {
    if (closed) return;
    closed = true;
    try { if (target) target.close ? target.close() : target.destroy(); } catch (e) { /* ignore */ }
    try { if (ws.readyState === ws.OPEN) ws.close(); } catch (e) { /* ignore */ }
  }

  function startTcp() {
    const sock = net.connect(header.port, header.host);
    target = sock;
    targetKind = 'tcp';
    sock.on('connect', () => {
      if (header.payload.length) sock.write(header.payload);
    });
    sock.on('data', (data) => sendDownstream(data));
    sock.on('error', () => cleanup());
    sock.on('close', () => cleanup());
    // If the first payload arrived split across frames it is already in
    // header.payload; later messages go straight to the socket (below).
  }

  function startUdp() {
    const isV6 = header.host.includes(':');
    const sock = dgram.createSocket(isV6 ? 'udp6' : 'udp4');
    target = sock;
    targetKind = 'udp';
    sock.on('message', (msg) => {
      const framed = Buffer.alloc(2 + msg.length);
      framed.writeUInt16BE(msg.length, 0);
      msg.copy(framed, 2);
      sendDownstream(framed);
    });
    sock.on('error', () => cleanup());
    // Feed any UDP packets that arrived with the header.
    if (header.payload.length) feedUdp(header.payload, sock);
  }

  // Client -> target UDP packets are length-prefixed: [len(2)][packet]...
  function feedUdp(chunk, sock) {
    inbound = Buffer.concat([inbound, chunk]);
    while (inbound.length >= 2) {
      const len = inbound.readUInt16BE(0);
      if (inbound.length < 2 + len) break;
      const packet = inbound.subarray(2, 2 + len);
      inbound = inbound.subarray(2 + len);
      try { sock.send(packet, header.port, header.host); } catch (e) { /* ignore */ }
    }
  }

  // Optional 0-RTT early data: ?ed=<base64url> (used by some clients).
  try {
    const url = new URL(req.url || '/', 'http://localhost');
    const ed = url.searchParams.get('ed');
    if (ed) {
      const b64 = ed.replace(/-/g, '+').replace(/_/g, '/');
      inbound = Buffer.concat([inbound, Buffer.from(b64, 'base64')]);
    }
  } catch (e) { /* ignore a bad query string */ }

  ws.on('message', (data) => {
    if (closed) return;
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (!header) {
      inbound = Buffer.concat([inbound, chunk]);
      let parsed;
      try {
        parsed = parseHeader(inbound);
      } catch (e) {
        ws.close(1002, 'bad vless header');
        return;
      }
      if (!parsed) return; // header split across frames, wait for more
      if (!uuidMatches(inbound.subarray(1, 17), expectedUuid)) {
        ws.close(1008, 'bad uuid');
        return;
      }
      header = { ...parsed, payload: Buffer.from(parsed.payload) };
      inbound = Buffer.alloc(0);
      if (header.command === 1) {
        startTcp();
      } else if (header.command === 2) {
        startUdp();
      } else {
        ws.close(1003, 'command not supported');
        return;
      }
      return;
    }
    if (targetKind === 'tcp') {
      try { target.write(chunk); } catch (e) { cleanup(); }
    } else if (targetKind === 'udp') {
      feedUdp(chunk, target);
    }
  });

  ws.on('close', cleanup);
  ws.on('error', cleanup);
}

const server = http.createServer((req, res) => {
  const path = (req.url || '/').split('?')[0];
  if (path === '/health') {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, region: process.env.VERCEL_REGION || 'local' }));
    return;
  }
  // Any other path that reaches this function (/, /api/index, /api/index.js
  // after a Vercel rewrite) is the plain health page.
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('ok\n');
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 16 * 1024 * 1024 });

server.on('upgrade', (req, socket, head) => {
  // Accept the upgrade on any path that reaches this function. Vercel
  // rewrites /ws -> /api/index, so the function may see the rewritten
  // path instead of /ws; the VLESS UUID check in handleConnection is
  // the real authentication, not the path.
  wss.handleUpgrade(req, socket, head, (ws) => handleConnection(ws, req));
});

// Local run: `VLESS_UUID=... node api/index.js` listens on :3000.
// On Vercel this block never runs; Vercel imports the exported server.
if (require.main === module) {
  const port = Number(process.env.PORT || 3000);
  server.listen(port, () => console.log('listening on ' + port + ' path ' + WS_PATH));
}

module.exports = server;
