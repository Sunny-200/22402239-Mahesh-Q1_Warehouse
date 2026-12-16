# The Resilient Warehouse Material Flow Engine

A concurrency-safe, idempotent backend service for shop-floor warehouse material flows (`Receive`, `Move`, `Pick`), backed by PostgreSQL with an immutable audit ledger and real-time Server-Sent Events (SSE) updates.

## Stack

- **Runtime:** Node.js (`>=20`)
- **HTTP Layer:** Express 4
- **Database:** PostgreSQL 16+ via `pg` (`node-postgres`)
- **Testing:** Node.js built-in test runner (`node --test`)

## Quick Start

### Option 1: Full Stack with Docker Compose

```bash
docker compose up -d --build
```

This starts PostgreSQL (`postgres:16-alpine` with a persistent volume `warehouse_pg_data`) and the Node.js API on `http://localhost:3000`. Database migrations and sample hierarchy seeding (`PLANT-01` → `WH-01` → `ZONE-A`/`ZONE-B` → bins `A-12`, `B-05`) run automatically on server startup.

### Option 2: PostgreSQL in Docker + Node.js Locally

1. Start PostgreSQL via Docker Compose:
   ```bash
   docker compose up -d postgres --wait
   ```
2. Install Node.js dependencies:
   ```bash
   npm install
   ```
3. (Optional) Create `.env` from `.env.example` (defaults already point to `127.0.0.1:5432`):
   ```bash
   cp .env.example .env
   ```
4. Apply database migrations and seed data:
   ```bash
   npm run migrate
   ```
5. Start the API server:
   ```bash
   npm start
   ```

### Option 3: Existing Local PostgreSQL

1. Create a database and role matching `.env.example` (or set `DATABASE_URL` in `.env` / environment):
   ```env
   PORT=3000
   DATABASE_URL=postgres://warehouse:warehouse@127.0.0.1:5432/warehouse_engine
   ```
2. Install dependencies, migrate, and start:
   ```bash
   npm install
   npm run migrate
   npm start
   ```

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `PORT` | `3000` | HTTP server listen port |
| `DATABASE_URL` | `postgres://warehouse:warehouse@127.0.0.1:5432/warehouse_engine` | PostgreSQL connection string |
| `PGPOOL_MAX` | `30` | Maximum `pg.Pool` connections |
| `RELAY_POLL_INTERVAL_MS` | `25` | Outbox relay polling interval (ms) |
| `SSE_HEARTBEAT_INTERVAL_MS` | `15000` | SSE `: heartbeat` interval (ms) |

## API Endpoints

| Endpoint | Purpose | Key Invariants |
|---|---|---|
| `POST /inventory/receive` | Receive stock into a bin | Idempotent via `transaction_id`; rejects mixed `product_id`/`batch_id` (`409 BIN_BATCH_CONFLICT`) |
| `POST /inventory/pick` | Pick stock from a bin | Idempotent; serialized via parent-bin `FOR UPDATE`; never negative (`409 INSUFFICIENT_STOCK`) |
| `POST /inventory/move` | Move stock from `from_bin` to `to_bin` | Single atomic transaction; deadlock-free ascending `bins.id` lock order |
| `GET /inventory/{bin}` | Current bin snapshot | Lock-free MVCC `READ COMMITTED` read |
| `GET /transactions/{bin}` | Full audit ledger for a bin | Append-only DB-trigger-protected ledger (accepted + rejected attempts) |
| `GET /stream/inventory` | Real-time SSE updates | Committed-only outbox relay; supports `Last-Event-ID` replay |

### Example Requests

```bash
# 1. Receive 100 units into A-12
curl -X POST http://localhost:3000/inventory/receive \
  -H "Content-Type: application/json" \
  -d '{"transaction_id":"TXN-101","operation":"RECEIVE","bin":"A-12","product_id":"CAP-100","batch_id":"BATCH-001","quantity":100,"operator_id":"OP-23","client_ts":"2026-11-10T09:00:00+05:30"}'

# 2. Move 20 units from A-12 to B-05
curl -X POST http://localhost:3000/inventory/move \
  -H "Content-Type: application/json" \
  -d '{"transaction_id":"TXN-102","operation":"MOVE","from_bin":"A-12","to_bin":"B-05","product_id":"CAP-100","batch_id":"BATCH-001","quantity":20,"operator_id":"OP-23","client_ts":"2026-11-10T09:05:00+05:30"}'

# 3. Pick 70 units from A-12
curl -X POST http://localhost:3000/inventory/pick \
  -H "Content-Type: application/json" \
  -d '{"transaction_id":"TXN-103","operation":"PICK","bin":"A-12","product_id":"CAP-100","batch_id":"BATCH-001","quantity":70,"order_id":"SO-10045","operator_id":"OP-11","client_ts":"2026-11-10T09:10:00+05:30"}'

# 4. Read snapshot & audit ledger
curl http://localhost:3000/inventory/A-12
curl http://localhost:3000/transactions/A-12

# 5. Subscribe to SSE stream
curl -N http://localhost:3000/stream/inventory
```

## Running Tests

```bash
# Unit tests (no database required)
npm run test:unit

# Integration, concurrency, crash-rollback, trigger, SSE, and p95 latency tests (requires PostgreSQL)
npm run test:integration

# Run full suite
npm test
```

## Project Layout

- `DESIGN.md` — Architecture, locking, idempotency, outbox/SSE, and failure semantics
- `ASSUMPTIONS.md` — Explicit and unresolved domain/implementation assumptions
- `DECISIONS.md` — Implementation status summary, ADRs, and AI mistake log
- `PROMPTS.md` — Chronological raw prompt log
- `migrations/` — PostgreSQL DDL (`001_init.sql`) and sample hierarchy seed (`002_seed.sql`)
- `src/` — Application config, DB pool/migrations, validation, idempotency, inventory service, SSE hub, Express app, and server entrypoint
- `test/` — Unit (`unit.test.js`) and PostgreSQL integration/benchmark (`integration.test.js`) suites
