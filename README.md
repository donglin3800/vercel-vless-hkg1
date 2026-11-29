# VLESS + WebSocket on Vercel (hkg1, Hobby)

Hand-written from scratch. One file (`api/index.js`), one dependency
(`ws`). No template was used.

## What it is

A VLESS relay over WebSocket, running as a Vercel Function:

- client connects `wss://<host>/ws`, sends a VLESS header
  (version + UUID + TCP/UDP + port + address), server dials the target
  and relays bytes both ways;
- UUID comes from the `VLESS_UUID` environment variable — it is never
  in this repo;
- `GET /` returns `ok`, `GET /health` returns `{ok:true}`. Vercel only
  routes `/api/index.js` to the function by itself, so `vercel.json`
  rewrites `/`, `/health` and `/ws` to `/api/index`;

## Deploy

1. Import this repo in Vercel (GitHub), Hobby plan.
2. Function region: `hkg1` (Hong Kong) — set in `vercel.json` and in
   Project Settings → Functions.
3. Add environment variable `VLESS_UUID` (a fresh UUID, all
   environments), redeploy.

## Known platform limits (Vercel docs, Nov 2026)

- Hobby: one function region only; max duration 300 s — a WebSocket
  is closed when the function hits 300 s, so the client must
  reconnect about every 5 minutes. This is not usable as a
  always-on long-lived tunnel; it is a light-use relay.
- Hobby: 100 GB Fast Data Transfer / month, 1M function invocations,
  Fluid compute billed while the connection is active.

## Client link shape

`vless://<UUID>@<host>:443?encryption=none&security=tls&sni=<host>&fp=chrome&type=ws&host=<host>&path=%2Fws#Vercel-hkg1`
