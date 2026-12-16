# Design — The Resilient Warehouse Material Flow Engine

> Status: implemented. The core Express API, PostgreSQL schema/migrations, transactional inventory service, outbox relay, SSE stream hub, and unit/integration test suites are present in the repository.

## A. Problem Overview

The Warehouse Material Flow Engine is a backend service for busy multi-plant warehouses where operators using handheld scanners over unreliable Wi-Fi **Receive**, **Move**, and **Pick** raw materials and finished goods. Physical bin counts drift from digital records when responses are lost, requests are retried, multiple operators act on the same bin at once, or devices submit queued work after a network outage.

The engine must keep a trustworthy digital inventory, never allow negative stock, isolate product/batch identities inside a bin, keep an immutable audit trail of every operation attempt, and push committed inventory changes to supervisors automatically. The approved stack is **Node.js, Express.js, PostgreSQL, and `pg` (node-postgres)**. Only the six required HTTP endpoints and the stated invariants are in scope.

## B. System Architecture

- **Express.js HTTP layer:** exposes the six required endpoints, parses JSON, validates request structure and field types, maps outcomes to HTTP status codes, and manages SSE responses. Structurally invalid requests are rejected here before any business transaction starts.
- **Service/domain layer:** builds the canonical request representation and SHA-256 fingerprint, checks out a database client, controls the transaction lifecycle, performs inventory and batch rules, decides replay or rejection, and writes the ledger and outbox rows.
- **`pg` connection pool:** supplies connections for independent reads and checked-out clients for writes. **Every statement in one transaction uses the same checked-out `pg` client**; pool-level helpers are not mixed into an open transaction. Clients are rolled back on failure and always released.
- **PostgreSQL database layer:** the single system of record. It enforces hierarchy integrity, one occupied-stock row per bin, non-negative quantity, unique idempotency keys, atomic commits, row locks, and persistent audit/outbox data.
- **Transactional outbox:** an `outbox_events` row is inserted in the same PostgreSQL transaction as an accepted inventory change. A relay loop later assigns a stream sequence to committed pending rows. Rolled-back or rejected operations leave no outbox row.
- **Server-Sent Events (SSE):** the Express stream endpoint pushes committed inventory updates. The initial implementation is **one Node.js application process** with an in-memory subscriber hub. That hub is not a cross-process message bus.

```mermaid
flowchart LR
    HH[Handheld scanners] -->|POST JSON| HTTP[Express.js HTTP layer]
    SUP[Supervisor SSE client] -->|GET /stream/inventory| HTTP
    HTTP --> SVC[Service / domain layer]
    SVC -->|one checked-out pg client per transaction| PG[(PostgreSQL)]
    HTTP -->|GET snapshot and ledger| PG
    SVC --> OUTBOX[(outbox_events)]
    RELAY[Outbox relay loop] -->|claim committed rows| OUTBOX
    RELAY --> HUB[In-memory subscriber hub]
    HUB --> SSE[SSE writer]
    SSE -->|text/event-stream| SUP
    SUP -->|Last-Event-ID on reconnect| HTTP
```

## C. Database Design

- **`plants` → `warehouses` → `zones` → `bins`:** a strict one-to-many hierarchy enforced by foreign keys. Bin codes are globally unique so `/inventory/{bin}` and `/transactions/{bin}` can resolve a bin directly.
- **`inventory`:** keyed by `bin_id` (primary key, foreign key to `bins`). One row represents the current stock of an **occupied** bin: product, batch, positive quantity, and update time. When quantity reaches zero the row is deleted in the same transaction, so an empty bin has no inventory row. Missing row therefore unambiguously means zero stock, and a previously empty bin may accept a different product/batch.
- **`idempotency_records`:** keyed by `transaction_id`, storing the semantic request hash, canonical payload, final HTTP status, and stored response body. A placeholder is inserted first and completed before commit, so incomplete rows are never externally visible.
- **`inventory_transactions`:** the permanent audit ledger. Each row references its `transaction_id` and records the operation, status, reason code when rejected, product, batch, source/destination bin codes, quantity, operator, optional order ID, client timestamp, and authoritative server timestamp. Bin codes are historical snapshots so later bin changes cannot rewrite history.
- **`outbox_events`:** one row per accepted operation, referencing its transaction. It stores the event payload and a relay-assigned `stream_seq`. Rejected operations create none.

## D. Inventory Correctness

Node.js runs request handlers on one event loop, but asynchronous handlers interleave at every `await`, and the database can be shared by multiple connections or processes. JavaScript-level checks therefore cannot protect stock. Correctness comes from PostgreSQL transactions and row locks.

- **`SELECT ... FOR UPDATE` is required:** a plain read followed by an update is a check-then-act race. Locking serializes writers for the same bin so the second writer evaluates stock only after the first commits.
- **Parent bin rows are locked, including empty bins:** locking `bins` gives every operation a consistent lock target even when `inventory` has no row yet. This protects first receipts, receipts after a bin is emptied, and Move destinations.
- **Moves lock both bins in deterministic ID order:** both `bins` rows are locked with `ORDER BY id FOR UPDATE`. Consistent ordering prevents deadlocks when two Moves traverse the same bins in opposite directions.
- **Negative inventory is prevented:** under the bin lock, a Pick or Move validates that the source row matches product/batch and that `quantity >= requested`; otherwise it is rejected as `INSUFFICIENT_STOCK`. An accepted decrement that reaches zero deletes the row. The database also rejects non-positive inventory quantities.
- **Product/batch isolation:** the `inventory` primary key on `bin_id` permits at most one product/batch row per bin. Receive and Move validate that an occupied bin has the same `(product_id, batch_id)` before adding stock; a mismatch becomes `BIN_BATCH_CONFLICT`. Only an empty bin can receive a different product/batch.

## E. Idempotency

`transaction_id` is the client-generated idempotency key. The semantic request—operation, bin(s), product, batch, quantity, operator, and optional `order_id`—is canonicalized and hashed with SHA-256 using Node.js `crypto`. `client_ts` is excluded from the fingerprint because it is informational transport metadata and the brief's duplicate TXN-103 differs only in `client_ts`; including it would misclassify a valid retry as a different payload.

Idempotency is reserved inside the same transaction as the inventory operation using `INSERT ... ON CONFLICT (transaction_id) DO NOTHING`:

- If the key is new, the request proceeds; the final status and response body are stored before commit.
- If the key already exists with the same fingerprint, the stored status and body are replayed. No inventory change, ledger entry, or event is created.
- If two identical requests arrive concurrently, PostgreSQL blocks the second insert on the unique key until the first transaction ends. After its commit the second replays the stored response; if the first rolls back, the second can claim the key and execute.
- If the key exists with a different fingerprint, the request is rejected with `409 IDEMPOTENCY_KEY_REUSED` and no state changes.

A business rejection is also stored as the deterministic response for that key; a later retry replays the rejection even if stock has since changed.

## F. Atomic Transactions and Failure Semantics

All statements for a mutation—idempotency reservation, bin locks, inventory reads/changes, ledger insert, outbox insert, and final idempotency response—run in one PostgreSQL transaction on **the same checked-out `pg` client**, followed by `COMMIT`; any unexpected error triggers `ROLLBACK` and client release in cleanup.

- **Receive:** reserve key, lock the bin, reject `BIN_BATCH_CONFLICT` if occupied with another identity, then insert or increment inventory.
- **Pick:** reserve key, lock the bin, reject insufficient stock or stock mismatch, then decrement or delete at zero.
- **Move:** reserve key, validate `from_bin != to_bin`, lock both bins in ascending ID order, validate source stock/identity and destination identity, debit source, credit destination, and record one ledger entry plus one outbox event.

Three outcomes are distinct:

1. **Structurally invalid request:** rejected by HTTP validation before the business transaction. It creates no idempotency record, ledger entry, or outbox event; no database rollback is involved.
2. **Structurally valid but business-rejected request:** for example insufficient stock, batch conflict, or unknown bin. The transaction records a `REJECTED` ledger entry with a reason code, stores the deterministic error response in idempotency, writes no outbox event, and commits.
3. **Unexpected database or system failure:** the transaction rolls back, removing any uncommitted idempotency placeholder, inventory change, ledger row, and outbox row. No successful outcome is recorded, and a retry with the same key is safe.

## G. Audit Ledger

`inventory_transactions` is append-only because inventory history must never be overwritten. A database trigger rejects `UPDATE` and `DELETE`, and application code only inserts rows. Each entry records `transaction_id`, operation, status, reason code when rejected, product, batch, source and destination bin codes, quantity, operator, optional `order_id`, `client_ts`, and authoritative server `recorded_at` (`ts` in the API). Accepted and business-rejected attempts are both kept; duplicate retries do not add rows.

## H. Real-Time Updates

An accepted mutation inserts its `outbox_events` row in the same transaction as the inventory change, so only committed changes can ever be dispatched. A relay loop acquires a PostgreSQL advisory transaction lock, assigns monotonic `stream_seq` values to committed pending rows, and marks them dispatched; serialized assignment prevents a late-committing row from being skipped. In the single Node.js process, a broadcaster polls committed rows in `stream_seq` order and publishes them to the in-memory hub. SSE handlers subscribe, write events with `id: <stream_seq>`, send heartbeats, and clean up on client disconnect. Reconnecting clients send `Last-Event-ID`; the handler replays committed events after that sequence from PostgreSQL, then continues live delivery. The hub itself does not coordinate multiple application processes.

## I. API Design

| Endpoint | Purpose |
|---|---|
| `POST /inventory/receive` | Receive stock into a bin; idempotent, enforces batch isolation. |
| `POST /inventory/pick` | Pick stock from a bin; idempotent, never negative, safe under concurrency. |
| `POST /inventory/move` | Atomically move stock from source bin to destination bin; idempotent, enforces batch isolation at both ends. |
| `GET /inventory/{bin}` | Return the current bin snapshot (occupied, or zero for an existing empty bin); lock-free read. |
| `GET /transactions/{bin}` | Return the full immutable audit ledger for a bin, including accepted and rejected entries. |
| `GET /stream/inventory` | SSE stream of committed inventory changes with replay by `Last-Event-ID`. |

No additional business endpoints are planned. Accepted mutations return `201`; business rejections use deterministic `4xx` responses and persist a rejected ledger entry; idempotent replays return the original status and body.

## J. Testing Strategy

Unit tests (`test/unit.test.js`) and PostgreSQL-backed integration/concurrency/SSE/benchmark tests (`test/integration.test.js`) are implemented for the scenarios below.

- **Concurrent Pick 8 and Pick 5 against 10 units:** seed A-12 with 10; send TXN-104 (8) and TXN-105 (5) concurrently. Assert exactly one `201`, one `409 INSUFFICIENT_STOCK`, final quantity 2 or 5, one accepted and one rejected ledger entry, no negative stock, and one accepted inventory event.
- **Duplicate transaction retry:** execute the sample TXN-103 Pick 70, retry with the same key and a different `client_ts`; assert the original status/body are replayed and stock, ledger, and events change only once.
- **Same transaction ID with different payload:** reuse a key with a changed quantity or bin; assert `409 IDEMPOTENCY_KEY_REUSED` and no inventory, ledger, or outbox change.
- **Atomic Move:** verify both bin balances, ledger, and event after a committed Move. Force a failure before commit and assert neither bin, ledger, nor outbox changed. Exercise opposing simultaneous Moves to check lock ordering and absence of deadlocks.
- **Product/batch isolation:** reject a different product or batch into an occupied bin and record the rejection; empty the bin and confirm a new product/batch can be received.
- **Audit history:** verify all required fields, rejected attempts, and server timestamps; confirm database triggers reject update/delete and retries create no duplicate ledger rows.
- **SSE updates:** connect a client, perform an accepted mutation, and assert an event arrives within one second. Confirm rejected and rolled-back operations emit nothing, and reconnect with `Last-Event-ID` replays missed committed events.
