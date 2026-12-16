'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const { createPool, runMigrations } = require('../src/db');
const { InventoryStreamHub } = require('../src/streamHub');
const { createApp } = require('../src/app');
const { moveInventory } = require('../src/inventoryService');
const { validateMutationPayload } = require('../src/validation');

const DATABASE_URL =
  process.env.DATABASE_URL ||
  'postgres://warehouse:warehouse@127.0.0.1:5432/warehouse_engine';

let pool;
let streamHub;
let server;
let baseUrl;

async function resetData() {
  if (streamHub && streamHub.started) {
    await streamHub.stop();
  }
  await pool.query(`
    TRUNCATE TABLE outbox_events, inventory_transactions, idempotency_records, inventory
    RESTART IDENTITY CASCADE
  `);
  if (streamHub) {
    await streamHub.start();
  }
}

async function httpJson(method, path, body) {
  const res = await fetch(`${baseUrl}${path}`, {
    method,
    headers: body !== undefined ? { 'content-type': 'application/json' } : {},
    body: body !== undefined ? JSON.stringify(body) : undefined
  });
  const json = await res.json();
  return {
    status: res.status,
    headers: res.headers,
    body: json
  };
}

function openSseClient(path = '/stream/inventory', headers = {}) {
  const url = new URL(path, baseUrl);
  const events = [];
  let buffer = '';
  let req;
  let resRef;

  const connected = new Promise((resolve, reject) => {
    req = http.request(
      url,
      {
        method: 'GET',
        headers: {
          Accept: 'text/event-stream',
          ...headers
        }
      },
      (res) => {
        resRef = res;
        res.setEncoding('utf8');
        res.on('data', (chunk) => {
          buffer += chunk;
          const frames = buffer.split('\n\n');
          buffer = frames.pop();
          for (const frame of frames) {
            if (!frame.trim() || frame.startsWith(':')) {
              continue;
            }
            const parsed = { id: null, event: 'message', data: null };
            for (const line of frame.split('\n')) {
              if (line.startsWith('id:')) {
                parsed.id = Number(line.slice(3).trim());
              } else if (line.startsWith('event:')) {
                parsed.event = line.slice(6).trim();
              } else if (line.startsWith('data:')) {
                parsed.data = JSON.parse(line.slice(5).trim());
              }
            }
            events.push(parsed);
          }
        });
        resolve({ statusCode: res.statusCode });
      }
    );
    req.on('error', reject);
    req.end();
  });

  async function waitForCount(expectedCount, timeoutMs = 1000) {
    const deadline = Date.now() + timeoutMs;
    while (events.length < expectedCount && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 15));
    }
    return events;
  }

  function close() {
    if (resRef && !resRef.destroyed) resRef.destroy();
    if (req && !req.destroyed) req.destroy();
  }

  return { connected, events, waitForCount, close };
}

function percentile(values, p) {
  const sorted = [...values].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[idx];
}

test.before(async () => {
  pool = createPool(DATABASE_URL, 30);
  await runMigrations(pool);
  streamHub = new InventoryStreamHub(pool, {
    pollIntervalMs: 20,
    heartbeatIntervalMs: 30000
  });
  await streamHub.start();
  const app = createApp({ pool, streamHub });
  server = http.createServer(app);
  await new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address();
      baseUrl = `http://127.0.0.1:${addr.port}`;
      resolve();
    });
  });
});

test.after(async () => {
  if (streamHub) {
    await streamHub.stop();
  }
  if (server) {
    if (typeof server.closeIdleConnections === 'function') {
      server.closeIdleConnections();
    }
    await new Promise((resolve) => server.close(resolve));
  }
  if (pool) {
    await pool.end();
  }
});

test.beforeEach(async () => {
  await resetData();
});

test('Sample messy stream: RECEIVE, MOVE, duplicate PICK retry, and concurrent Pick 8 vs Pick 5', async () => {
  const r1 = await httpJson('POST', '/inventory/receive', {
    transaction_id: 'TXN-101',
    operation: 'RECEIVE',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 100,
    operator_id: 'OP-23',
    client_ts: '2026-11-10T09:00:00+05:30'
  });
  assert.equal(r1.status, 201);
  assert.equal(r1.body.new_quantity, 100);

  const r2 = await httpJson('POST', '/inventory/move', {
    transaction_id: 'TXN-102',
    operation: 'MOVE',
    from_bin: 'A-12',
    to_bin: 'B-05',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 20,
    operator_id: 'OP-23',
    client_ts: '2026-11-10T09:05:00+05:30'
  });
  assert.equal(r2.status, 201);
  assert.equal(r2.body.from_bin_quantity, 80);
  assert.equal(r2.body.to_bin_quantity, 20);

  const r3 = await httpJson('POST', '/inventory/pick', {
    transaction_id: 'TXN-103',
    operation: 'PICK',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 70,
    order_id: 'SO-10045',
    operator_id: 'OP-11',
    client_ts: '2026-11-10T09:10:00+05:30'
  });
  assert.equal(r3.status, 201);
  assert.equal(r3.body.new_quantity, 10);

  // Retry TXN-103 with a different client_ts
  const r3Retry = await httpJson('POST', '/inventory/pick', {
    transaction_id: 'TXN-103',
    operation: 'PICK',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 70,
    order_id: 'SO-10045',
    operator_id: 'OP-11',
    client_ts: '2026-11-10T09:10:04+05:30'
  });
  assert.equal(r3Retry.status, 201);
  assert.equal(r3Retry.headers.get('x-idempotent-replay'), 'true');
  assert.deepEqual(r3Retry.body, r3.body);

  // Concurrent contention: TXN-104 (Pick 8) vs TXN-105 (Pick 5) on remaining 10 units
  const [r4, r5] = await Promise.all([
    httpJson('POST', '/inventory/pick', {
      transaction_id: 'TXN-104',
      operation: 'PICK',
      bin: 'A-12',
      product_id: 'CAP-100',
      batch_id: 'BATCH-001',
      quantity: 8,
      order_id: 'SO-10046',
      operator_id: 'OP-12',
      client_ts: '2026-11-10T09:12:00+05:30'
    }),
    httpJson('POST', '/inventory/pick', {
      transaction_id: 'TXN-105',
      operation: 'PICK',
      bin: 'A-12',
      product_id: 'CAP-100',
      batch_id: 'BATCH-001',
      quantity: 5,
      order_id: 'SO-10047',
      operator_id: 'OP-19',
      client_ts: '2026-11-10T09:12:00+05:30'
    })
  ]);

  const statuses = [r4.status, r5.status].sort();
  assert.deepEqual(statuses, [201, 409]);

  const rejected = r4.status === 409 ? r4 : r5;
  assert.equal(rejected.body.error, 'INSUFFICIENT_STOCK');

  const snap = await httpJson('GET', '/inventory/A-12');
  assert.equal(snap.status, 200);
  assert.ok(snap.body.quantity === 2 || snap.body.quantity === 5);

  const ledger = await httpJson('GET', '/transactions/A-12');
  assert.equal(ledger.status, 200);
  // TXN-101, TXN-102, TXN-103 (once!), TXN-104, TXN-105
  assert.equal(ledger.body.transactions.length, 5);
  assert.equal(
    ledger.body.transactions.filter((t) => t.transaction_id === 'TXN-103').length,
    1
  );
  assert.equal(
    ledger.body.transactions.filter((t) => t.status === 'REJECTED').length,
    1
  );
});

test('Concurrent duplicate transaction_id executes exactly once and replays deterministically', async () => {
  await httpJson('POST', '/inventory/receive', {
    transaction_id: 'SEED-1',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 50,
    operator_id: 'OP-1'
  });

  const payload = {
    transaction_id: 'DUP-CONC-1',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 12,
    operator_id: 'OP-2',
    order_id: 'SO-99'
  };

  const results = await Promise.all(
    Array.from({ length: 10 }, () => httpJson('POST', '/inventory/pick', payload))
  );

  for (const r of results) {
    assert.equal(r.status, 201);
    assert.equal(r.body.new_quantity, 38);
    assert.equal(r.body.transaction_id, 'DUP-CONC-1');
  }

  const snap = await httpJson('GET', '/inventory/A-12');
  assert.equal(snap.body.quantity, 38);

  const outboxCount = await pool.query(
    "SELECT COUNT(*)::int AS cnt FROM outbox_events WHERE transaction_id = 'DUP-CONC-1'"
  );
  assert.equal(outboxCount.rows[0].cnt, 1);
});

test('Reusing transaction_id with different payload returns 409 IDEMPOTENCY_KEY_REUSED without mutating state', async () => {
  const first = await httpJson('POST', '/inventory/receive', {
    transaction_id: 'KEY-REUSE-1',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 25,
    operator_id: 'OP-1'
  });
  assert.equal(first.status, 201);

  const conflict = await httpJson('POST', '/inventory/receive', {
    transaction_id: 'KEY-REUSE-1',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 30,
    operator_id: 'OP-1'
  });
  assert.equal(conflict.status, 409);
  assert.equal(conflict.body.error, 'IDEMPOTENCY_KEY_REUSED');

  const snap = await httpJson('GET', '/inventory/A-12');
  assert.equal(snap.body.quantity, 25);
});

test('Batch isolation rejects mixed batch/product and allows reuse once bin is emptied', async () => {
  await httpJson('POST', '/inventory/receive', {
    transaction_id: 'BATCH-REC-1',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 10,
    operator_id: 'OP-1'
  });

  const mixed = await httpJson('POST', '/inventory/receive', {
    transaction_id: 'BATCH-REC-2',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-002',
    quantity: 5,
    operator_id: 'OP-2'
  });
  assert.equal(mixed.status, 409);
  assert.equal(mixed.body.error, 'BIN_BATCH_CONFLICT');

  // Empty A-12 completely
  const emptyPick = await httpJson('POST', '/inventory/pick', {
    transaction_id: 'BATCH-PICK-ALL',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 10,
    operator_id: 'OP-3'
  });
  assert.equal(emptyPick.status, 201);
  assert.equal(emptyPick.body.new_quantity, 0);

  const emptySnap = await httpJson('GET', '/inventory/A-12');
  assert.equal(emptySnap.body.empty, true);
  assert.equal(emptySnap.body.quantity, 0);

  // Delayed offline pick arriving after bin was emptied must be rejected without going negative
  const offlinePick = await httpJson('POST', '/inventory/pick', {
    transaction_id: 'OFFLINE-LATE-1',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 20,
    operator_id: 'OP-4',
    client_ts: '2026-11-10T08:58:00+05:30'
  });
  assert.equal(offlinePick.status, 409);
  assert.equal(offlinePick.body.error, 'INSUFFICIENT_STOCK');

  // Now A-12 can receive BATCH-002 cleanly
  const nextBatch = await httpJson('POST', '/inventory/receive', {
    transaction_id: 'BATCH-REC-3',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-002',
    quantity: 15,
    operator_id: 'OP-5'
  });
  assert.equal(nextBatch.status, 201);
  assert.equal(nextBatch.body.batch_id, 'BATCH-002');
});

test('Atomic Move rolls back cleanly on simulated pre-commit crash and handles opposing Moves without deadlock', async () => {
  await httpJson('POST', '/inventory/receive', {
    transaction_id: 'MV-SEED-A',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 100,
    operator_id: 'OP-1'
  });
  await httpJson('POST', '/inventory/receive', {
    transaction_id: 'MV-SEED-B',
    bin: 'B-05',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 100,
    operator_id: 'OP-1'
  });

  // Simulated crash right before COMMIT
  const moveInput = validateMutationPayload('MOVE', {
    transaction_id: 'MV-CRASH-1',
    from_bin: 'A-12',
    to_bin: 'B-05',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 25,
    operator_id: 'OP-2'
  });

  await assert.rejects(
    () =>
      moveInventory(moveInput, {
        pool,
        beforeCommitHook: async () => {
          throw new Error('Simulated crash before COMMIT');
        }
      }),
    /Simulated crash/
  );

  // Neither bin, ledger, idempotency, outbox, nor SSE stream should have changed
  assert.equal((await httpJson('GET', '/inventory/A-12')).body.quantity, 100);
  assert.equal((await httpJson('GET', '/inventory/B-05')).body.quantity, 100);
  const crashChecks = await Promise.all([
    pool.query("SELECT COUNT(*)::int AS cnt FROM outbox_events WHERE transaction_id = 'MV-CRASH-1'"),
    pool.query("SELECT COUNT(*)::int AS cnt FROM inventory_transactions WHERE transaction_id = 'MV-CRASH-1'"),
    pool.query("SELECT COUNT(*)::int AS cnt FROM idempotency_records WHERE transaction_id = 'MV-CRASH-1'")
  ]);
  assert.equal(crashChecks[0].rows[0].cnt, 0);
  assert.equal(crashChecks[1].rows[0].cnt, 0);
  assert.equal(crashChecks[2].rows[0].cnt, 0);

  // Retry of MV-CRASH-1 succeeds cleanly
  const retryAfterCrash = await httpJson('POST', '/inventory/move', {
    transaction_id: 'MV-CRASH-1',
    from_bin: 'A-12',
    to_bin: 'B-05',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 25,
    operator_id: 'OP-2'
  });
  assert.equal(retryAfterCrash.status, 201);
  assert.equal(retryAfterCrash.body.from_bin_quantity, 75);
  assert.equal(retryAfterCrash.body.to_bin_quantity, 125);

  // Opposing concurrent Moves (10 x A->B and 10 x B->A simultaneously) -> zero deadlocks, total=200
  const opposingMoves = [];
  for (let i = 0; i < 10; i++) {
    opposingMoves.push(
      httpJson('POST', '/inventory/move', {
        transaction_id: `OPPOSE-AB-${i}`,
        from_bin: 'A-12',
        to_bin: 'B-05',
        product_id: 'CAP-100',
        batch_id: 'BATCH-001',
        quantity: 3,
        operator_id: 'OP-10'
      }),
      httpJson('POST', '/inventory/move', {
        transaction_id: `OPPOSE-BA-${i}`,
        from_bin: 'B-05',
        to_bin: 'A-12',
        product_id: 'CAP-100',
        batch_id: 'BATCH-001',
        quantity: 2,
        operator_id: 'OP-11'
      })
    );
  }
  const results = await Promise.all(opposingMoves);
  for (const r of results) {
    assert.equal(r.status, 201);
  }

  const finalA = (await httpJson('GET', '/inventory/A-12')).body.quantity;
  const finalB = (await httpJson('GET', '/inventory/B-05')).body.quantity;
  assert.equal(finalA + finalB, 200);
  assert.equal(finalA, 65);
  assert.equal(finalB, 135);

  // Same-bin move is rejected & ledgered
  const sameBin = await httpJson('POST', '/inventory/move', {
    transaction_id: 'SAME-BIN-1',
    from_bin: 'A-12',
    to_bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 5,
    operator_id: 'OP-12'
  });
  assert.equal(sameBin.status, 422);
  assert.equal(sameBin.body.error, 'SAME_BIN_MOVE');
});

test('Audit ledger trigger prevents UPDATE and DELETE', async () => {
  await httpJson('POST', '/inventory/receive', {
    transaction_id: 'AUDIT-1',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 10,
    operator_id: 'OP-1'
  });

  await assert.rejects(
    () =>
      pool.query(
        "UPDATE inventory_transactions SET quantity = 999 WHERE transaction_id = 'AUDIT-1'"
      ),
    /append-only/
  );

  await assert.rejects(
    () =>
      pool.query(
        "DELETE FROM inventory_transactions WHERE transaction_id = 'AUDIT-1'"
      ),
    /append-only/
  );
});

test('SSE pushes accepted updates under 1 second, ignores rejections, and replays via Last-Event-ID', async () => {
  const client = openSseClient('/stream/inventory');
  const { statusCode } = await client.connected;
  assert.equal(statusCode, 200);

  const startedAt = Date.now();
  const r1 = await httpJson('POST', '/inventory/receive', {
    transaction_id: 'SSE-1',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 30,
    operator_id: 'OP-1'
  });
  assert.equal(r1.status, 201);

  await client.waitForCount(1, 1000);
  const elapsedMs = Date.now() - startedAt;
  assert.equal(client.events.length, 1);
  assert.ok(elapsedMs < 1000, `Expected SSE delivery <1000ms, got ${elapsedMs}ms`);
  assert.equal(client.events[0].event, 'inventory_changed');
  assert.equal(client.events[0].data.transaction_id, 'SSE-1');
  const firstSeq = client.events[0].id;

  // Rejected pick must NOT emit an SSE event
  const rejected = await httpJson('POST', '/inventory/pick', {
    transaction_id: 'SSE-REJ-1',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 999,
    operator_id: 'OP-2'
  });
  assert.equal(rejected.status, 409);

  // Rolled-back pre-commit failure must NOT emit an SSE event either
  const sseRollbackInput = validateMutationPayload('MOVE', {
    transaction_id: 'SSE-ROLLBACK-1',
    from_bin: 'A-12',
    to_bin: 'B-05',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 5,
    operator_id: 'OP-2'
  });
  await assert.rejects(
    () =>
      moveInventory(sseRollbackInput, {
        pool,
        beforeCommitHook: async () => {
          throw new Error('Simulated SSE rollback crash');
        }
      }),
    /Simulated SSE rollback crash/
  );

  await new Promise((r) => setTimeout(r, 120));
  assert.equal(client.events.length, 1);
  client.close();

  // While disconnected, commit 2 accepted operations
  await httpJson('POST', '/inventory/pick', {
    transaction_id: 'SSE-2',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 10,
    operator_id: 'OP-3'
  });
  await httpJson('POST', '/inventory/move', {
    transaction_id: 'SSE-3',
    from_bin: 'A-12',
    to_bin: 'B-05',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 5,
    operator_id: 'OP-4'
  });

  // Reconnect with Last-Event-ID = firstSeq
  const reconnected = openSseClient('/stream/inventory', {
    'Last-Event-ID': String(firstSeq)
  });
  await reconnected.connected;
  await reconnected.waitForCount(2, 1000);

  assert.equal(reconnected.events.length, 2);
  assert.equal(reconnected.events[0].data.transaction_id, 'SSE-2');
  assert.equal(reconnected.events[1].data.transaction_id, 'SSE-3');
  assert.equal(reconnected.events[0].id, firstSeq + 1);
  assert.equal(reconnected.events[1].id, firstSeq + 2);

  // Live event after replay
  await httpJson('POST', '/inventory/pick', {
    transaction_id: 'SSE-4',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 5,
    operator_id: 'OP-5'
  });
  await reconnected.waitForCount(3, 1000);
  assert.equal(reconnected.events.length, 3);
  assert.equal(reconnected.events[2].data.transaction_id, 'SSE-4');
  reconnected.close();
});

test('50-operator concurrency, throughput, and latency benchmark (mutations p95 <100ms, reads p95 <50ms)', async () => {
  await httpJson('POST', '/inventory/receive', {
    transaction_id: 'BENCH-SEED-A',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 2000,
    operator_id: 'OP-0'
  });
  await httpJson('POST', '/inventory/receive', {
    transaction_id: 'BENCH-SEED-B',
    bin: 'B-05',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 2000,
    operator_id: 'OP-0'
  });

  const mutationLatencies = [];
  const readLatencies = [];
  const benchStart = performance.now();

  // 50 concurrent workers across 4 waves: 100 picks + 100 snapshot reads = 200 operations
  for (let wave = 0; wave < 4; wave++) {
    const tasks = [];
    for (let i = 0; i < 25; i++) {
      const targetBin = i % 2 === 0 ? 'A-12' : 'B-05';
      tasks.push(
        (async () => {
          const t0 = performance.now();
          const res = await httpJson('POST', '/inventory/pick', {
            transaction_id: `BENCH-${wave}-${i}`,
            bin: targetBin,
            product_id: 'CAP-100',
            batch_id: 'BATCH-001',
            quantity: 10,
            operator_id: `OP-${i}`
          });
          mutationLatencies.push(performance.now() - t0);
          assert.equal(res.status, 201);
        })()
      );
      tasks.push(
        (async () => {
          const t0 = performance.now();
          const res = await httpJson('GET', `/inventory/${targetBin}`);
          readLatencies.push(performance.now() - t0);
          assert.equal(res.status, 200);
        })()
      );
    }
    await Promise.all(tasks);
  }

  const totalSec = (performance.now() - benchStart) / 1000;
  const totalOps = mutationLatencies.length + readLatencies.length;
  const throughput = totalOps / totalSec;

  const snapA = await httpJson('GET', '/inventory/A-12');
  const snapB = await httpJson('GET', '/inventory/B-05');
  assert.equal(snapA.body.quantity + snapB.body.quantity, 3000);

  const mutP95 = percentile(mutationLatencies, 95);
  const readP95 = percentile(readLatencies, 95);
  console.log(
    `Benchmark: ${totalOps} ops in ${totalSec.toFixed(2)}s (${throughput.toFixed(1)} ops/sec), mutations p95=${mutP95.toFixed(2)}ms, reads p95=${readP95.toFixed(2)}ms`
  );
  assert.ok(mutP95 < 100, `Mutation p95 ${mutP95.toFixed(2)}ms exceeded 100ms`);
  assert.ok(readP95 < 50, `Read p95 ${readP95.toFixed(2)}ms exceeded 50ms`);
});

test('Structural validation, PICK/MOVE batch conflicts, and full audit ledger fields', async () => {
  const invalidRes = await httpJson('POST', '/inventory/receive', {
    transaction_id: 'INVALID-NO-DB-1',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: -5,
    operator_id: 'OP-1'
  });
  assert.equal(invalidRes.status, 400);
  assert.equal(invalidRes.body.error, 'VALIDATION_ERROR');

  const invLedger = await pool.query(
    "SELECT COUNT(*)::int AS cnt FROM inventory_transactions WHERE transaction_id = 'INVALID-NO-DB-1'"
  );
  const invIdem = await pool.query(
    "SELECT COUNT(*)::int AS cnt FROM idempotency_records WHERE transaction_id = 'INVALID-NO-DB-1'"
  );
  assert.equal(invLedger.rows[0].cnt, 0);
  assert.equal(invIdem.rows[0].cnt, 0);

  await httpJson('POST', '/inventory/receive', {
    transaction_id: 'CONFLICT-SEED-A',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 10,
    operator_id: 'OP-1',
    client_ts: '2026-11-10T09:00:00+05:30'
  });
  await httpJson('POST', '/inventory/receive', {
    transaction_id: 'CONFLICT-SEED-B',
    bin: 'B-05',
    product_id: 'CAP-100',
    batch_id: 'BATCH-002',
    quantity: 10,
    operator_id: 'OP-1'
  });

  // Batch mismatch on PICK
  const pickMismatch = await httpJson('POST', '/inventory/pick', {
    transaction_id: 'CONFLICT-PICK-1',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-002',
    quantity: 2,
    order_id: 'SO-200',
    operator_id: 'OP-2'
  });
  assert.equal(pickMismatch.status, 409);
  assert.equal(pickMismatch.body.error, 'BIN_BATCH_CONFLICT');

  // Batch mismatch on MOVE destination
  const moveDstMismatch = await httpJson('POST', '/inventory/move', {
    transaction_id: 'CONFLICT-MOVE-DST-1',
    from_bin: 'A-12',
    to_bin: 'B-05',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 2,
    operator_id: 'OP-3'
  });
  assert.equal(moveDstMismatch.status, 409);
  assert.equal(moveDstMismatch.body.error, 'BIN_BATCH_CONFLICT');

  // Verify full audit ledger fields on GET /transactions/A-12
  const ledger = await httpJson('GET', '/transactions/A-12');
  assert.equal(ledger.status, 200);
  assert.equal(ledger.body.transactions.length, 3);
  for (const row of ledger.body.transactions) {
    for (const key of [
      'transaction_id',
      'operation',
      'status',
      'reason_code',
      'product_id',
      'batch_id',
      'src_bin',
      'dst_bin',
      'quantity',
      'operator_id',
      'order_id',
      'client_ts',
      'ts'
    ]) {
      assert.ok(key in row, `Missing ledger field: ${key}`);
    }
  }
});

test('Body-parser error mapping returns 413 for oversized payloads and 400 for malformed JSON', async () => {
  const oversized = {
    transaction_id: 'BIG-1',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 1,
    operator_id: 'O'.repeat(70 * 1024)
  };
  const bigRes = await httpJson('POST', '/inventory/receive', oversized);
  assert.equal(bigRes.status, 413);
  assert.equal(bigRes.body.error, 'PAYLOAD_TOO_LARGE');

  const malformedRes = await fetch(`${baseUrl}/inventory/receive`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: '{"transaction_id": "BAD-JSON"'
  });
  assert.equal(malformedRes.status, 400);
  const malformedJson = await malformedRes.json();
  assert.equal(malformedJson.error, 'VALIDATION_ERROR');
});
