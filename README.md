# The Resilient Warehouse Material Flow Engine

A concurrency-safe, idempotent backend service for shop-floor warehouse material flows (`Receive`, `Move`, `Pick`), backed by PostgreSQL with an append-only audit ledger and real-time Server-Sent Events (SSE) updates.

## Architecture & Guarantees at a Glance

| Requirement | Implementation Guarantee |
|---|---|
| **No negative stock under concurrent picks** | Single PostgreSQL transaction per mutation under `READ COMMITTED` + `SELECT ... FOR UPDATE` on parent `bins` rows (serializes writers even when a bin is empty). |
| **Deadlock-free atomic moves** | `MOVE` debits `from_bin` and credits `to_bin` in one transaction, locking both `bins` rows in deterministic ascending `id` order (`ORDER BY id ASC FOR UPDATE`). |
| **Exactly-once idempotent retries** | `INSERT INTO idempotency_records ... ON CONFLICT DO NOTHING` blocks concurrent duplicate `transaction_id`s until the first commits/rolls back; SHA-256 semantic payload hash (excluding `client_ts`) detects key reuse (`409 IDEMPOTENCY_KEY_REUSED`). |
| **Product & batch isolation** | `inventory` has `bin_id` as primary key (`CHECK (quantity > 0)`). Occupied bins reject mismatched `(product_id, batch_id)` with `409 BIN_BATCH_CONFLICT`. Reaching `0` deletes the row so the bin can accept a new batch. |
| **Immutable audit trail** | `inventory_transactions` records every `ACCEPTED` and `REJECTED` operation with authoritative server `recorded_at` (`ts`). A `BEFORE UPDATE OR DELETE` PostgreSQL trigger rejects mutations. |
| **Fast non-blocking reads & `<1s` live updates** | `GET /inventory/{bin}` and `GET /transactions/{bin}` use lock-free MVCC snapshot reads. Accepted writes insert into `outbox_events` in the same commit; an advisory-locked relay assigns monotonic `stream_seq` and pushes SSE updates with `Last-Event-ID` replay and bounded subscriber backpressure. |

## Stack

- **Runtime:** Node.js (`>=20`)
- **HTTP Layer:** Express 4
- **Database:** PostgreSQL 16+ via `pg` (`node-postgres`)
- **Testing:** Node.js built-in test runner (`node --test`)

---

## Quick Start

### Option 1: Full Stack with Docker Compose (Recommended)

```bash
docker compose up -d --build
```

This starts PostgreSQL (`postgres:16-alpine` with persistent volume `warehouse_pg_data`) and the Node.js API on `http://localhost:3000`. Database schema migrations and sample hierarchy seeding (`PLANT-01` → `WH-01` → `ZONE-A`/`ZONE-B` → bins `A-12`, `B-05`) run automatically on startup.

Stop services (preserving data):
```bash
docker compose down
```

### Option 2: PostgreSQL in Docker + Node.js Locally

1. Start PostgreSQL and wait until it is healthy:
   ```bash
   docker compose up -d postgres --wait
   ```
2. Install Node.js dependencies:
   ```bash
   npm install
   ```
3. (Optional) Copy `.env.example` to `.env` (defaults already target `127.0.0.1:5432`):
   ```bash
   cp .env.example .env
   ```
4. Run migrations & seed (`A-12`, `B-05`):
   ```bash
   npm run migrate
   ```
5. Start the API server:
   ```bash
   npm start
   ```

### Option 3: Existing Local PostgreSQL

1. Create role `warehouse` (password `warehouse`) and database `warehouse_engine`, or set `DATABASE_URL` in `.env`.
2. Run:
   ```bash
   npm install
   npm run migrate
   npm start
   ```

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `PORT` | `3000` | HTTP server listen port |
| `DATABASE_URL` | `postgres://warehouse:warehouse@127.0.0.1:5432/warehouse_engine` | PostgreSQL connection string (`127.0.0.1` avoids Windows IPv6 `::1` resolution mismatches) |
| `PGPOOL_MAX` | `30` | Maximum `pg.Pool` connections |
| `PG_LOCK_TIMEOUT_MS` | `5000` | PostgreSQL row/relation lock acquisition timeout (ms) |
| `PG_STATEMENT_TIMEOUT_MS` | `10000` | PostgreSQL statement execution timeout (ms) |
| `RELAY_POLL_INTERVAL_MS` | `25` | Outbox relay polling interval (ms) |
| `SSE_HEARTBEAT_INTERVAL_MS` | `15000` | SSE `: heartbeat` comment interval (ms) |

---

## API Endpoints

| Endpoint | Method | Purpose | Target p95 | Key Invariants |
|---|---|---|---|---|
| `/inventory/receive` | `POST` | Receive stock into a bin | `< 100 ms` | Idempotent via `transaction_id`; rejects mixed product/batch (`409 BIN_BATCH_CONFLICT`) |
| `/inventory/pick` | `POST` | Pick stock from a bin | `< 100 ms` | Idempotent; serialized by bin row lock; never negative (`409 INSUFFICIENT_STOCK`) |
| `/inventory/move` | `POST` | Move stock from `from_bin` to `to_bin` | `< 100 ms` | Single atomic transaction; deadlock-free ascending `bins.id` lock order |
| `/inventory/{bin}` | `GET` | Current bin inventory snapshot | `< 50 ms` | Lock-free MVCC read; returns `quantity: 0, empty: true` for empty bins |
| `/transactions/{bin}` | `GET` | Full audit ledger for a bin | `< 100 ms` | Chronological `ACCEPTED` + `REJECTED` entries protected by DB immutability trigger |
| `/stream/inventory` | `GET` | Real-time SSE updates | `< 1 s` | Emits committed changes only; supports `Last-Event-ID` header (or `?lastEventId=`) |

### HTTP Status & Error Code Reference

| Status | Error Code | Meaning | Ledgered? |
|---|---|---|---|
| `200` | — | Successful snapshot, ledger read, or SSE stream connection | No |
| `201` | — | Accepted mutation committed (or replayed `201` with `X-Idempotent-Replay: true`) | Yes (`ACCEPTED`, once) |
| `400` | `VALIDATION_ERROR` | Missing/invalid fields, non-positive or unsafe `quantity`, invalid `client_ts`, malformed JSON | No |
| `404` | `BIN_NOT_FOUND` | Unknown bin code (`bins` lookup failed) | Yes on mutations (`REJECTED`), No on `GET` |
| `409` | `INSUFFICIENT_STOCK` | Bin empty or `quantity > available` | Yes (`REJECTED`) |
| `409` | `BIN_BATCH_CONFLICT` | Product/batch mismatch on occupied bin or pick source | Yes (`REJECTED`) |
| `409` | `IDEMPOTENCY_KEY_REUSED` | Same `transaction_id` reused with a different semantic payload | No |
| `413` | `PAYLOAD_TOO_LARGE` | JSON request body exceeds `64kb` limit | No |
| `415` | `UNSUPPORTED_MEDIA_TYPE` | Unsupported content encoding | No |
| `422` | `SAME_BIN_MOVE` / `QUANTITY_OVERFLOW` | `from_bin === to_bin`, or resulting stock exceeds `Number.MAX_SAFE_INTEGER` | Yes (`REJECTED`) |

---

## Step-by-Step Verification Walkthrough (Sample Messy Stream)

Seeded bins `A-12` and `B-05` start empty.

### Bash (`curl`)

```bash
# 0. In a separate terminal, watch real-time supervisor updates:
curl -N http://localhost:3000/stream/inventory

# 1. TXN-101: RECEIVE 100 units into A-12 (returns 201, A-12 = 100)
curl -i -X POST http://localhost:3000/inventory/receive \
  -H "Content-Type: application/json" \
  -d '{"transaction_id":"TXN-101","operation":"RECEIVE","bin":"A-12","product_id":"CAP-100","batch_id":"BATCH-001","quantity":100,"operator_id":"OP-23","client_ts":"2026-11-10T09:00:00+05:30"}'

# 2. TXN-102: MOVE 20 units from A-12 to B-05 (returns 201, A-12 = 80, B-05 = 20)
curl -i -X POST http://localhost:3000/inventory/move \
  -H "Content-Type: application/json" \
  -d '{"transaction_id":"TXN-102","operation":"MOVE","from_bin":"A-12","to_bin":"B-05","product_id":"CAP-100","batch_id":"BATCH-001","quantity":20,"operator_id":"OP-23","client_ts":"2026-11-10T09:05:00+05:30"}'

# 3. TXN-103: PICK 70 units from A-12 (returns 201, A-12 = 10)
curl -i -X POST http://localhost:3000/inventory/pick \
  -H "Content-Type: application/json" \
  -d '{"transaction_id":"TXN-103","operation":"PICK","bin":"A-12","product_id":"CAP-100","batch_id":"BATCH-001","quantity":70,"order_id":"SO-10045","operator_id":"OP-11","client_ts":"2026-11-10T09:10:00+05:30"}'

# 4. TXN-103 Duplicate Retry (4s later): replays 201 with X-Idempotent-Replay: true; A-12 stays 10
curl -i -X POST http://localhost:3000/inventory/pick \
  -H "Content-Type: application/json" \
  -d '{"transaction_id":"TXN-103","operation":"PICK","bin":"A-12","product_id":"CAP-100","batch_id":"BATCH-001","quantity":70,"order_id":"SO-10045","operator_id":"OP-11","client_ts":"2026-11-10T09:10:04+05:30"}'

# 5. Concurrent Contention on remaining 10 units (TXN-104 Pick 8 vs TXN-105 Pick 5)
#    Exactly one succeeds (201) and one cleanly rejects (409 INSUFFICIENT_STOCK)
curl -s -X POST http://localhost:3000/inventory/pick -H "Content-Type: application/json" \
  -d '{"transaction_id":"TXN-104","operation":"PICK","bin":"A-12","product_id":"CAP-100","batch_id":"BATCH-001","quantity":8,"order_id":"SO-10046","operator_id":"OP-12","client_ts":"2026-11-10T09:12:00+05:30"}' &
curl -s -X POST http://localhost:3000/inventory/pick -H "Content-Type: application/json" \
  -d '{"transaction_id":"TXN-105","operation":"PICK","bin":"A-12","product_id":"CAP-100","batch_id":"BATCH-001","quantity":5,"order_id":"SO-10047","operator_id":"OP-19","client_ts":"2026-11-10T09:12:00+05:30"}' &
wait

# 6. Inspect current snapshot, full immutable ledger, and SSE Last-Event-ID replay
curl http://localhost:3000/inventory/A-12
curl http://localhost:3000/transactions/A-12
curl -N -H "Last-Event-ID: 1" http://localhost:3000/stream/inventory
```

### Windows PowerShell (`Invoke-RestMethod`)

```powershell
# 1. TXN-101: RECEIVE 100 into A-12
Invoke-RestMethod -Method Post -Uri http://localhost:3000/inventory/receive -ContentType 'application/json' -Body '{"transaction_id":"TXN-101","operation":"RECEIVE","bin":"A-12","product_id":"CAP-100","batch_id":"BATCH-001","quantity":100,"operator_id":"OP-23","client_ts":"2026-11-10T09:00:00+05:30"}'

# 2. TXN-102: MOVE 20 from A-12 to B-05
Invoke-RestMethod -Method Post -Uri http://localhost:3000/inventory/move -ContentType 'application/json' -Body '{"transaction_id":"TXN-102","operation":"MOVE","from_bin":"A-12","to_bin":"B-05","product_id":"CAP-100","batch_id":"BATCH-001","quantity":20,"operator_id":"OP-23","client_ts":"2026-11-10T09:05:00+05:30"}'

# 3. TXN-103: PICK 70 from A-12 + duplicate retry
Invoke-RestMethod -Method Post -Uri http://localhost:3000/inventory/pick -ContentType 'application/json' -Body '{"transaction_id":"TXN-103","operation":"PICK","bin":"A-12","product_id":"CAP-100","batch_id":"BATCH-001","quantity":70,"order_id":"SO-10045","operator_id":"OP-11","client_ts":"2026-11-10T09:10:00+05:30"}'
Invoke-RestMethod -Method Post -Uri http://localhost:3000/inventory/pick -ContentType 'application/json' -Body '{"transaction_id":"TXN-103","operation":"PICK","bin":"A-12","product_id":"CAP-100","batch_id":"BATCH-001","quantity":70,"order_id":"SO-10045","operator_id":"OP-11","client_ts":"2026-11-10T09:10:04+05:30"}'

# 4. Snapshot and audit ledger
Invoke-RestMethod http://localhost:3000/inventory/A-12
Invoke-RestMethod http://localhost:3000/transactions/A-12
```

---

## Automated Tests & Benchmarks

> **Database Warning:** `npm run test:integration` truncates `outbox_events`, `inventory_transactions`, `idempotency_records`, and `inventory` before each test. Never run it against a database whose data you need to keep.

```bash
# Unit tests (no database required): validation, RFC 3339 UTC normalization, SHA-256 fingerprinting, safe BIGINT bounds
npm run test:unit

# Integration & latency benchmark tests (requires running PostgreSQL on DATABASE_URL)
npm run test:integration

# Full suite
npm test
```

### What the Test Suites Verify

- **`test/unit.test.js` (4 tests):**
  - Sample `RECEIVE`, `MOVE`, and `PICK` validation + RFC 3339 `client_ts` normalization to UTC.
  - Rejection of invalid quantities (`0`, negative, float, string, boolean, `> Number.MAX_SAFE_INTEGER`), unknown fields (`order_id` on `RECEIVE`), and invalid dates (`2026-02-30`).
  - SHA-256 canonical fingerprinting ignores `client_ts` while detecting semantic mutations.
  - Safe PostgreSQL `BIGINT` string parsing (`parseDbSafeInt`).
- **`test/integration.test.js` (10 tests):**
  - Full Sample Messy Transaction Stream (`TXN-101`..`TXN-105`), including duplicate retry and simultaneous Pick `8` vs Pick `5` against `10` units.
  - 10-way concurrent duplicate `transaction_id` race -> executes once, identical `201` responses, 1 ledger row, 1 outbox row.
  - Idempotency key reuse with changed payload -> `409 IDEMPOTENCY_KEY_REUSED`, state untouched.
  - Batch isolation conflict (`409 BIN_BATCH_CONFLICT`), emptying bin (`DELETE` row at `0`), delayed offline pick rejection (`409 INSUFFICIENT_STOCK`), and batch reuse once empty.
  - Atomic `MOVE`: simulated pre-commit crash rollback (`beforeCommitHook`) verifying zero ledger/idempotency/outbox rows + safe retry, 20 opposing simultaneous `A-12 <-> B-05` moves with zero deadlocks, and `422 SAME_BIN_MOVE`.
  - Database trigger enforcement rejecting `UPDATE` and `DELETE` on `inventory_transactions`.
  - SSE real-time push `< 1s`, zero events for rejections or rolled-back transactions, and ordered gapless `Last-Event-ID` replay.
  - 50-worker concurrency benchmark (200 mixed read/write operations across `A-12` and `B-05`) reporting throughput and asserting mutation `p95 < 100 ms` and read `p95 < 50 ms`.
  - Express body-parser mapping (`413 PAYLOAD_TOO_LARGE` and `400 VALIDATION_ERROR` on malformed JSON).
  - Structural `400 VALIDATION_ERROR` leaves zero ledger/idempotency rows, `BIN_BATCH_CONFLICT` on `PICK` and `MOVE` destination, and all required fields in `GET /transactions/{bin}`.

---

## Project Layout

- `DESIGN.md` — System architecture, locking, idempotency, outbox/SSE, and failure semantics
- `ASSUMPTIONS.md` — Explicit and unresolved implementation assumptions
- `DECISIONS.md` — Implementation status summary, ADRs, and AI mistake log
- `PROMPTS.md` — Chronological raw prompt log
- `migrations/` — PostgreSQL DDL (`001_init.sql`) and sample hierarchy seed (`002_seed.sql`)
- `src/` — `config.js`, `db.js`, `migrate.js`, `validation.js`, `idempotency.js`, `inventoryService.js`, `streamHub.js`, `app.js`, `server.js`
- `test/` — `unit.test.js` and `integration.test.js`
