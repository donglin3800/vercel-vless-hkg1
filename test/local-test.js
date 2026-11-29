'use strict';
// Local test: spins up api/index.js on :3000 and a plain HTTP target on
// :18080, then speaks VLESS over WS to 127.0.0.1:18080 and expects the
// target's body back through the relay.
// It deliberately targets localhost: this VM's sandbox blocks direct
// outbound TCP, so an external target (example.com) cannot prove the
// relay here — external proof happens after deploy, with a real client.
// Run: VLESS_UUID=<uuid> npm test
const http = require('http');
const WebSocket = require('ws');
const server = require('../api/index.js');

const UUID = process.env.VLESS_UUID;
if (!UUID) { console.error('VLESS_UUID not set'); process.exit(2); }
const uuidBytes = Buffer.from(UUID.replace(/-/g, ''), 'hex');

function vlessHeaderIPv4(octets, port) {
  const h = Buffer.alloc(1 + 16 + 1 + 1 + 2 + 1 + 4);
  let o = 0;
  h[o++] = 0;
  uuidBytes.copy(h, o); o += 16;
  h[o++] = 0; // addon len
  h[o++] = 1; // TCP
  h.writeUInt16BE(port, o); o += 2;
  h[o++] = 1; // IPv4
  Buffer.from(octets).copy(h, o);
  return h;
}

function get(path) {
  return new Promise((resolve, reject) => {
    http.get({ host: '127.0.0.1', port: 3000, path }, (res) => {
      let b = '';
      res.on('data', (c) => (b += c));
      res.on('end', () => resolve({ status: res.statusCode, body: b }));
    }).on('error', reject);
  });
}

async function main() {
  const target = http.createServer((req, res) => { res.writeHead(200); res.end('HELLO-LOCAL-TARGET'); });
  await new Promise((r) => target.listen(18080, r));
  await new Promise((r) => server.listen(3000, r));
  const health = await get('/health');
  console.log('health:', health.status, health.body);
  if (health.status !== 200) throw new Error('health failed');

  const payload = Buffer.from('GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n');
  const first = Buffer.concat([vlessHeaderIPv4([127, 0, 0, 1], 18080), payload]);

  const received = await new Promise((resolve, reject) => {
    const ws = new WebSocket('ws://127.0.0.1:3000/ws');
    const chunks = [];
    const timer = setTimeout(() => reject(new Error('timeout waiting for relayed data')), 10000);
    ws.on('open', () => ws.send(first, { binary: true }));
    ws.on('message', (d) => {
      chunks.push(Buffer.from(d));
      const body = Buffer.concat(chunks).subarray(2).toString('utf8');
      if (body.includes('HELLO-LOCAL-TARGET')) {
        clearTimeout(timer);
        ws.close();
        resolve(body);
      }
    });
    ws.on('close', () => reject(new Error('ws closed before relayed data arrived')));
    ws.on('error', reject);
  });
  console.log('relay OK, body contains HELLO-LOCAL-TARGET');
  server.close();
  target.close();
  console.log('LOCAL TEST PASSED');
  process.exit(0);
}

main().catch((e) => { console.error('LOCAL TEST FAILED:', e.message); try { server.close(); } catch (err) { /* ignore */ } process.exit(1); });
