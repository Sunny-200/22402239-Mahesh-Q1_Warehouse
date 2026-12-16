# Decisions — The Resilient Warehouse Material Flow Engine

## Implementation Summary

### What Works

- **Input validation & safe-integer bounds (`src/validation.js`):** Strictly validates mutation payloads, rejects unknown fields (e.g., `order_id` on `RECEIVE`/`MOVE`), validates positive safe integers (`1..Number.MAX_SAFE_INTEGER`), normalizes optional RFC 3339 `client_ts` timestamps to UTC, and parses PostgreSQL `BIGINT` values safely via `parseDbSafeInt` (runtime-verified via `test/unit.test.js`: 4/4 passing).
- **PostgreSQL schema, constraints & triggers (`migrations/001_init.sql`, `migrations/002_seed.sql`):** Enforces `plants -> warehouses -> zones -> bins` foreign keys, one positive `inventory` row per occupied bin, unique `idempotency_records`, `BEFORE UPDATE OR DELETE` immutability trigger on `inventory_transactions`, and `outbox_events` with monotonic `stream_seq` (implemented and statically reviewed).
- **Concurrency & idempotency (`src/inventoryService.js`, `src/idempotency.js`):** Runs every mutation inside a single `pg` client transaction (`BEGIN`/`COMMIT`/`ROLLBACK`), reserves `transaction_id` via `INSERT ... ON CONFLICT DO NOTHING` with SHA-256 semantic payload hashing (excluding `client_ts`), locks parent `bins` rows (`SELECT ... FOR UPDATE`, ascending `id` order on `MOVE`), prevents negative stock and mixed batches, and writes `outbox_events` atomically on accepted mutations (implemented and statically reviewed; runtime integration suite pending live DB).
- **Lock-free reads & real-time SSE (`src/inventoryService.js`, `src/streamHub.js`, `src/app.js`, `src/db.js`):** Serves `GET /inventory/{bin}` and `GET /transactions/{bin}` via lock-free MVCC `READ COMMITTED` queries, assigns monotonic `stream_seq` under `pg_advisory_xact_lock`, supports `Last-Event-ID` replay without dropping concurrent live events, bounds slow-consumer backpressure, sets PostgreSQL `lock_timeout` / `statement_timeout`, and maps `400`/`413`/`415`/`503` errors cleanly (implemented and statically reviewed; runtime integration suite pending live DB).

### What Partly Works

- **Live PostgreSQL integration, throughput & p95 latency verification (`test/integration.test.js`):** All 10 integration test cases (the sample messy stream, concurrent Pick 8 vs Pick 5, concurrent duplicate `transaction_id`, `IDEMPOTENCY_KEY_REUSED`, batch isolation across `RECEIVE`/`PICK`/`MOVE`, delayed offline pick, simulated pre-commit crash rollback, opposing-move deadlock test, SQL trigger immutability, SSE `<1s` + rollback silence + `Last-Event-ID`, 50-worker 200-op concurrency/throughput/p95 benchmark, `413`/`400` body-parser checks, and invalid-request DB isolation) are implemented, but execution against a live PostgreSQL instance is pending Docker Desktop startup on this machine.

### What I Did Not Do

- **Explicitly excluded scope:** Production UI, authentication/authorization, Kubernetes/cloud manifests, mobile client, and full WMS workflows.
- **Unresolved operational extensions (`ASSUMPTIONS.md`):** Dynamic bin-provisioning admin endpoints (`U-01`), ledger archival/pagination (`U-05`), multi-process SSE fan-out beyond one Node.js process (`A-11`), and automated offline reconciliation workflows (`U-06`).

---

## Architecture Decision Records (ADRs)

### ADR-01: PostgreSQL `READ COMMITTED` + Explicit `SELECT ... FOR UPDATE` on Parent `bins` Rows

- **Decision:** Serialize writers per bin by locking the parent row in `bins` with `SELECT ... FOR UPDATE` (and locking both bins in `ORDER BY id ASC` for `MOVE`) under `READ COMMITTED`.
- **Alternatives:** Optimistic concurrency (`version` column retries), `SERIALIZABLE` transaction retries, or application-level mutexes in Node.js.
- **Why:** Application mutexes fail across multiple connections/processes; `SERIALIZABLE` introduces retry loops under hot-bin contention. Locking `bins` handles empty bins (which have no `inventory` row yet) and guarantees deterministic first-writer-wins serialization without deadlocks on opposing `MOVE`s.
- **Revisit if:** Throughput on a single hot bin exceeds PostgreSQL row-lock limits or multi-region active-active writes are required.

### ADR-02: In-Transaction Idempotency Reservation + SHA-256 Semantic Fingerprint

- **Decision:** Insert a placeholder row into `idempotency_records` (`ON CONFLICT (transaction_id) DO NOTHING`) at the start of the business transaction, store a SHA-256 hash of semantic fields (excluding `client_ts`), and store the final HTTP status and JSON body before `COMMIT`.
- **Alternatives:** In-memory/Redis idempotency cache, or hashing the raw request body including `client_ts`.
- **Why:** Database-backed reservation inside the same transaction ensures concurrent duplicate arrivals block until the first transaction commits or rolls back, preventing double execution and ensuring no stale cache divergence. Excluding `client_ts` ensures retries with refreshed device timestamps (like `TXN-103`) replay deterministically instead of triggering false conflicts.
- **Revisit if:** Idempotency retention requires TTL pruning or partitioning at high multi-year transaction volume.

### ADR-03: Represent Empty Bins by Deleting the `inventory` Row

- **Decision:** Delete the `inventory` row when stock reaches `0`, enforced by `CHECK (quantity > 0)`.
- **Alternatives:** Keep a `quantity = 0` row and null out `product_id`/`batch_id`.
- **Why:** Absence of an `inventory` row gives "empty" one unambiguous representation, prevents stale batch metadata from lingering in an empty bin, and allows immediate reuse for a new batch while `inventory_transactions` preserves historical traceability.
- **Revisit if:** Bins require persistent bin-level reservation/quarantine state even at zero quantity.

### ADR-04: Commit `REJECTED` Audit Ledger Entries for Business Rejections

- **Decision:** Structurally invalid requests return `400`/`413`/`415` before starting a DB transaction; structurally valid business rejections (`INSUFFICIENT_STOCK`, `BIN_BATCH_CONFLICT`, `BIN_NOT_FOUND`, `SAME_BIN_MOVE`) commit a `REJECTED` row to `inventory_transactions` and cache the `4xx` response in `idempotency_records`, without inserting into `outbox_events`.
- **Alternatives:** Roll back business rejections without ledgering them, or allow negative stock on delayed offline picks.
- **Why:** Resolves the contradiction between auditing delayed offline pick attempts and never allowing negative stock (`MRP` safety), while keeping retries deterministic and preventing malformed payloads from polluting the audit ledger.
- **Revisit if:** Physical reconciliation workflows require an explicit compensating adjustment endpoint.

### ADR-05: Transactional Outbox + Advisory-Locked `stream_seq` + Bounded In-Memory SSE Hub

- **Decision:** Insert accepted mutations into `outbox_events` in the same DB transaction, assign monotonic `stream_seq` numbers in a relay loop under `pg_advisory_xact_lock`, push live updates over SSE with `Last-Event-ID` replay, and drop slow/stalled SSE subscribers exceeding bounded buffer limits (`1 MiB` / `5000` replay-buffered events).
- **Alternatives:** Direct in-memory publish before/after commit, `LISTEN/NOTIFY` without outbox persistence, or WebSockets.
- **Why:** Direct in-memory publish can emit uncommitted or out-of-order events on crash; `LISTEN/NOTIFY` alone drops events during disconnects. Transactional outbox + `stream_seq` guarantees only committed changes emit and supports exact `Last-Event-ID` replay without holding locks during `GET /inventory/{bin}`.
- **Revisit if:** Horizontal scaling across multiple Node.js instances is required (add a shared pub/sub bus such as Redis or `LISTEN/NOTIFY` wakeups feeding each instance).

---

## Where the AI Was Wrong and How I Caught It

1. **Graceful shutdown & test teardown deadlock on open SSE connections (`src/server.js`, `test/integration.test.js`):**
   - *What went wrong:* Initial shutdown and `test.after` logic called `server.close()` before `streamHub.stop()`. Because SSE responses are long-lived open HTTP connections, `server.close()` hangs waiting for subscribers to disconnect before `streamHub.stop()` ever runs to close them.
   - *How it was caught & fixed:* Caught during code review of shutdown paths. Reordered shutdown to stop `streamHub` first, call `server.closeIdleConnections()`, await `server.close()`, and finally call `pool.end()`.
2. **SSE `Last-Event-ID` replay vs. live broadcast race (`src/streamHub.js`):**
   - *What went wrong:* Initially `subscribe()` added the subscriber to `this.subscribers` immediately and then ran the PostgreSQL replay query. A concurrent live broadcast arriving during that `await` could write sequence `N+k` and raise `sub.lastSentSeq`, causing the replay loop to silently skip events `N+1..N+k-1`.
   - *How it was caught & fixed:* Caught by tracing concurrent reconnect interleaving. Added a `sub.replaying` mode with a bounded `sub.buffer` so live events queue behind PostgreSQL replay and drain strictly in `stream_seq` order without duplicates or gaps.
3. **`express.json()` `413` / `415` error handling gap (`src/app.js`):**
   - *What went wrong:* The error middleware only checked `SyntaxError` (`400`) and `ValidationError`, letting `express.json({ limit: '64kb' })` `entity.too.large` (`413`) and unsupported-encoding (`415`) errors fall through to `500 INTERNAL_SERVER_ERROR`.
   - *How it was caught & fixed:* Caught during middleware error-path review. Mapped `413` (`PAYLOAD_TOO_LARGE`) and `415` (`UNSUPPORTED_MEDIA_TYPE`) explicitly and added regression tests in `test/integration.test.js`.
4. **Windows `localhost` IPv6 (`::1`) resolution & hardcoded Compose container names (`src/config.js`, `docker-compose.yml`):**
   - *What went wrong:* Defaulting `DATABASE_URL` to `localhost:5432` caused `ECONNREFUSED ::1:5432` on Windows when Node resolved `localhost` to IPv6 while PostgreSQL listened on IPv4; hardcoded `container_name` in `docker-compose.yml` caused name collisions across invocations.
   - *How it was caught & fixed:* Caught when running `npm start` and `docker compose up -d postgres`. Changed defaults to `127.0.0.1:5432` and removed hardcoded `container_name` fields.
5. **Missing `pg.Pool` `'error'` listener & unbounded SSE slow-consumer writes (`src/db.js`, `src/streamHub.js`):**
   - *What went wrong:* `createPool()` did not attach an `'error'` listener for idle clients, and `writeToSubscriber()` did not enforce backpressure bounds when a client stopped reading.
   - *How it was caught & fixed:* Caught during reliability review. Added `createdPool.on('error', ...)` and bounded SSE buffer/backpressure checks that drop stalled clients so they safely reconnect later with `Last-Event-ID`.
