# Resilient Warehouse Material Flow Engine — Implementation Approach

> **Working draft:** This document is based on the implementation details and test results provided to me. Please review every statement, replace anything that does not match what you actually did, and edit the wording so it reflects your own understanding before submitting. The assessment brief asks for a personally written explanation, so do not submit this draft unchanged.

## 1. Problem and Core Design Choices

I built the backend with Node.js and Express, using PostgreSQL as the single source of truth. I used the `pg` package to communicate with the database. I kept the design focused instead of adding Redis or relying on application memory to decide how much stock is available. Inventory correctness needs to survive application restarts and concurrent requests, so the important decisions are handled by PostgreSQL.

The main concurrency problem is two operators picking from the same bin at nearly the same time. For example, if A-12 contains 10 units and two operators request 8 and 5, both requests must not read the old quantity and then deduct independently. Each inventory-changing operation runs inside a PostgreSQL transaction at `READ COMMITTED` isolation and locks the corresponding parent row in `bins` with `SELECT ... FOR UPDATE`. I lock the bin row rather than relying only on the `inventory` row, because an empty bin may not have an inventory row to lock. This makes the bin itself the point where competing operations wait and re-check the current stock before making a change.

For a Move, I lock both the source and destination bin rows in ascending `id` order. I then debit the source and credit the destination within the same database transaction. Using a consistent lock order helps avoid deadlocks when two moves involve the same pair of bins in opposite directions. The transaction either commits both sides or rolls both sides back, so a crash cannot leave a partial move.

I also enforced batch isolation at the database level. The inventory table allows only one inventory row for each `bin_id`. If a bin already contains a different product or batch, the request is rejected with `409 BIN_BATCH_CONFLICT`. When its quantity reaches zero, the inventory row is deleted. That leaves the bin empty and allows a later receive operation to place a different batch there without mixing batches.

## 2. Handling Unreliable Wi-Fi and Offline Conflicts

A scanner may send a request successfully even though the response is lost when the Wi-Fi connection drops. If the operator retries, the system must acknowledge the original operation instead of applying it again. I handled this with an `idempotency_records` table. The request key is the transaction ID, and the record is created inside the same database transaction as the inventory change. `INSERT ... ON CONFLICT DO NOTHING` makes concurrent requests using the same key coordinate through PostgreSQL. The request that owns the key performs the operation; a duplicate can return the saved response.

I calculate a SHA-256 hash from the meaningful request fields, but leave `client_ts` out of that hash. A retry may be sent with a slightly different client timestamp even though it represents the same operation, so including that field would make a harmless retry look different. If the same key is reused with a changed quantity, bin, or other meaningful request data, the server returns `409 IDEMPOTENCY_KEY_REUSED` rather than silently treating it as the original request.

Offline picks create a different conflict. An operator may record a pick while disconnected, but another operator could use the remaining stock before the delayed request reaches the server. I chose to process the delayed request against the live stock in PostgreSQL, not against an old quantity from the device. The system never allows inventory to become negative. If there is not enough stock when the request is processed, it records a `REJECTED` transaction with the reason `INSUFFICIENT_STOCK`. This means the attempted operation remains visible in the audit history even though no stock is deducted.

## 3. Real-Time Updates and Key Trade-Offs

The inventory snapshot and transaction-history endpoints use ordinary PostgreSQL reads. These reads use MVCC and do not take the row locks used by inventory mutations, helping supervisors inspect current information without unnecessarily blocking pickers. When an accepted write changes inventory, it also inserts an event into `outbox_events` in the same database commit. This keeps the event record consistent with the inventory change: the event is not published for a change that later rolls back.

A relay processes the outbox and assigns each event a `stream_seq` while holding an advisory lock. The SSE endpoint, `GET /stream/inventory`, sends these events to connected supervisors. It also supports replay through `Last-Event-ID`, so a client that reconnects can request events it missed while disconnected. The goal is to make updates visible without requiring supervisors to refresh the page.

I made a few deliberate scope choices because the assessment had a 90-minute limit. The SSE hub is in memory within one Node.js process. That keeps the first version straightforward, but it would need Redis Pub/Sub or PostgreSQL `LISTEN/NOTIFY` if the application were run across multiple Node.js instances. I seeded the required bins, including A-12 and B-05, through migrations rather than spending time building admin endpoints that were not requested. I also reject malformed or unsupported requests before opening a database transaction: invalid JSON, oversized bodies, and unsupported media types receive `400`, `413`, or `415` responses as appropriate. That avoids creating ledger entries for requests that were not valid operations.

## 4. Where AI Helped and Where It Was Wrong

AI tools helped me move through the initial implementation more quickly. I used them for a starting point for the SQL schema and triggers, Express route structure, idempotency hashing, the outbox relay, and test boilerplate. That gave me more time to concentrate on the parts where correctness mattered most: concurrent picks, duplicate transaction IDs, atomic moves, reconnecting SSE clients, and failure handling. I still needed to inspect and test the generated code rather than assume it was correct.

I found and fixed several problems during review and testing. First, the shutdown and test teardown sequence could hang because `server.close()` was called before `streamHub.stop()`. Open SSE connections could keep the server from closing, so the stream hub needed to be stopped as part of the teardown sequence. Second, the initial `Last-Event-ID` replay flow had a race: subscribing before querying the database could allow a live event to arrive while replay was in progress and be missed. I addressed this by buffering live events during replay and then delivering them in the correct sequence.

I also added safety and error-handling guards that the initial code did not cover adequately. These included handling oversized JSON requests as `413` instead of allowing them to become `500` errors, adding an error handler for the `pg.Pool`, preventing slow SSE clients from causing unbounded writes, and setting database `lock_timeout` and `statement_timeout` limits. During local setup on Windows, I also ran into a connection issue where `localhost:5432` resolved to IPv6 `::1` and produced `ECONNREFUSED`; using `127.0.0.1` avoided that local resolution problem. A hardcoded `container_name` in `docker-compose.yml` was another setup issue that needed attention.

## 5. Verification Status and Next Step

The unit test file, `test/unit.test.js`, passed all **4/4** tests, and the JavaScript syntax checks passed for the files under `src/` and `test/`. **Integration-test status: [replace this with the exact result after running `node test/integration.test.js` against your Docker Desktop PostgreSQL instance].** Do not report a pass or latency figure unless you observed it yourself.

Before submitting, I will confirm that `PROMPTS.md` contains every raw prompt in chronological order (including failed attempts), and that `DECISIONS.md` and `README.md` are complete. I will also check the final GitHub repository visibility and submission requirements.
