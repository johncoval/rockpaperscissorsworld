# Rock Paper Scissors Country

Play rock paper scissors (best of 5) against a stranger from another country.
Every decisive round counts for your country's win rate. Rankings, daily board,
records, share button, practice bot when nobody is online.

## Run locally
    npm install
    npm start          # http://localhost:3000

Needs Node 22.5+ (uses the built-in node:sqlite). Locally there is no country
detection, so a country picker is shown. Open two browsers with different countries
and set ALLOW_SAME_IP=1 to test a match on one machine.

## Deploy (any host that runs Node or Docker with a persistent disk)
1. Push this folder to GitHub.
2. Create a web service on Render, Railway, or Fly.io. Start command: `npm start`
   (or use the Dockerfile).
3. Attach a persistent disk and set `DATA_DIR` to its path (SQLite lives there).
4. Put your domain behind Cloudflare (free). It supplies the visitor country header
   (CF-IPCountry) and real IP header the app relies on.
5. Set `PUBLIC_URL=https://yourdomain.com` so link previews use the right address.

Run ONE instance. Matchmaking and the queue are in memory.

## Settings (environment variables)
- `MIN_ROUNDS` (50): decisive rounds a country needs to be ranked (daily board uses a fifth, min 10).
- `ALLOW_COUNTRY_PICK=1`: let players override the detected country.
- `ALLOW_SAME_IP=1`: allow two players on one IP to match (testing only).
- `PUBLIC_URL`, `DATA_DIR`, `PORT`.

## What it stores
Only per-country, per-day counts (rounds won/lost/tied, matches won/lost) and best streaks.
No accounts, no IPs on disk, no cookies. IPs are held in memory for rate limits only.

## Known limits
- Country comes from the connection, so VPN users can appear as another country.
- Per-IP caps: 8 connections, 60 ranked matches per hour (extra matches are unranked).
- Practice bot matches never count toward rankings.
- RPS is chance, so win rates drift toward 50%; the ranking mostly shows luck over a day.
