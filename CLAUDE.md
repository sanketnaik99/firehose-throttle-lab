# firehose-throttle-lab

Local test tool: Node server (`server.mjs`, ESM, no framework) + single static page (`public/index.html`, Chart.js from cdnjs). Pushes synthetic rows into a Firehose stream to study throttling for webhooks-ms's Icehouse pipeline (`../../webhooks-ms/docs/icehouse-events-plan.md`).

## Rules
- Credentials: the user adds keys to `.env` themselves. Never ask for, read, print or commit keys; `.env` is gitignored. `.env.example` documents the variable names only and must never contain real values (a real key was once found there). `runs.json` is local run history and stays gitignored.
- Keep the safety rails: auto-stop duration, `MAX_TARGET_MIBPS`, and the "prod"-name guard on start.
- SDK `maxAttempts: 1` on the Firehose client is deliberate (matches the plan); don't add SDK retries.
- Hot path runs up to ~3k calls/s (PutRecord): no sync I/O or per-call file reads there (`refreshEnv` is throttled), and both `httpAgent` and `httpsAgent` must set `maxSockets` (the SDK default of 50 caps calls/s).
- Rate is counted in `config.rateUnit` (records or bytes) by one token bucket; per-second buckets store `targetPerSec` + `targetUnit` and the snapshot converts to both MiB/s and records/s.
- Record bytes are counted from the exact `Data` buffer sent; keep row padding inside `resource` so rows still fit the Iceberg schema.

## Code style
- 4-space indent, spaces inside parens/brackets/braces (`fn( a, b )`, `[ x ]`), leading commas in multi-line lists — matches webhooks-ms.
- Server: plain `node:http`, JSON endpoints under `/api/*`, live state over SSE (`/api/events`, 1 s snapshots).
- UI: colors only through CSS tokens on `:root` with light/dark variants; series colors follow the entity (accepted = series-1, throttled = series-2, other = series-3) across every chart.

## Verify
Run against a mock with `FIREHOSE_ENDPOINT` + dummy `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` before touching a real stream.
