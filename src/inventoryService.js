'use strict';

const { pool: defaultPool } = require('./db');
const { buildCanonicalPayload, hashCanonicalPayload } = require('./idempotency');
const { MAX_SAFE_INT_BIG, parseDbSafeInt } = require('./validation');

/**
 * Reserve or replay an idempotency key inside an active database transaction.
 * Concurrent requests with the same transaction_id block on the unique index until
 * the first writer commits or rolls back.
 */
async function reserveOrReplayIdempotency(client, validated) {
  const canonicalPayload = buildCanonicalPayload(validated);
  const requestHash = hashCanonicalPayload(canonicalPayload);

  const inserted = await client.query(
    `INSERT INTO idempotency_records
       (transaction_id, operation, request_hash, canonical_payload)
     VALUES ($1, $2, $3, $4::jsonb)
     ON CONFLICT (transaction_id) DO NOTHING
     RETURNING transaction_id`,
    [
      validated.transaction_id,
      validated.operation,
      requestHash,
      JSON.stringify(canonicalPayload)
    ]
  );

  if (inserted.rowCount === 1) {
    return { kind: 'ACQUIRED', requestHash, canonicalPayload };
  }

  const existingResult = await client.query(
    `SELECT operation, request_hash, status_code, response_body
     FROM idempotency_records
     WHERE transaction_id = $1`,
    [validated.transaction_id]
  );

  if (existingResult.rowCount === 0) {
    throw new Error(
      `Idempotency record vanished for transaction_id=${validated.transaction_id}`
    );
  }

  const existing = existingResult.rows[0];
  if (existing.request_hash !== requestHash) {
    return {
      kind: 'CONFLICT',
      statusCode: 409,
      body: {
        error: 'IDEMPOTENCY_KEY_REUSED',
        message:
          'transaction_id was already used with a different semantic payload',
        transaction_id: validated.transaction_id
      }
    };
  }

  return {
    kind: 'REPLAY',
    statusCode: existing.status_code,
    body: existing.response_body
  };
}

async function finalizeIdempotency(client, transactionId, statusCode, body) {
  await client.query(
    `UPDATE idempotency_records
     SET status_code = $2,
         response_body = $3::jsonb,
         completed_at = NOW()
     WHERE transaction_id = $1`,
    [transactionId, statusCode, JSON.stringify(body)]
  );
}

async function insertLedgerRow(client, entry) {
  const res = await client.query(
    `INSERT INTO inventory_transactions (
       transaction_id,
       operation,
       status,
       reason_code,
       product_id,
       batch_id,
       src_bin,
       dst_bin,
       quantity,
       operator_id,
       order_id,
       client_ts
     )
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::timestamptz)
     RETURNING id, recorded_at`,
    [
      entry.transaction_id,
      entry.operation,
      entry.status,
      entry.reason_code ?? null,
      entry.product_id,
      entry.batch_id,
      entry.src_bin ?? null,
      entry.dst_bin ?? null,
      entry.quantity,
      entry.operator_id,
      entry.order_id ?? null,
      entry.client_ts ?? null
    ]
  );

  return {
    ledgerId: res.rows[0].id,
    recordedAt: res.rows[0].recorded_at.toISOString()
  };
}

async function insertOutboxEvent(client, transactionId, payload) {
  await client.query(
    `INSERT INTO outbox_events (transaction_id, event_type, payload)
     VALUES ($1, 'inventory_changed', $2::jsonb)`,
    [transactionId, JSON.stringify(payload)]
  );
}

async function commitRejection(client, validated, { statusCode, reasonCode, message, srcBin, dstBin, extra = {} }) {
  const { recordedAt } = await insertLedgerRow(client, {
    transaction_id: validated.transaction_id,
    operation: validated.operation,
    status: 'REJECTED',
    reason_code: reasonCode,
    product_id: validated.product_id,
    batch_id: validated.batch_id,
    src_bin: srcBin,
    dst_bin: dstBin,
    quantity: validated.quantity,
    operator_id: validated.operator_id,
    order_id: validated.order_id ?? null,
    client_ts: validated.client_ts
  });

  const body = {
    error: reasonCode,
    message,
    transaction_id: validated.transaction_id,
    operation: validated.operation,
    status: 'REJECTED',
    ts: recordedAt,
    ...extra
  };

  await finalizeIdempotency(client, validated.transaction_id, statusCode, body);
  await client.query('COMMIT');
  return { statusCode, body, replayed: false };
}

/**
 * Execute a mutation inside a single PostgreSQL transaction on one checked-out client.
 */
async function withTransaction(pool, work) {
  const client = await pool.connect();
  let inTx = false;
  try {
    await client.query('BEGIN');
    inTx = true;
    const result = await work(client, () => {
      inTx = false;
    });
    return result;
  } catch (err) {
    if (inTx) {
      try {
        await client.query('ROLLBACK');
      } catch (_) {
        // Ignore rollback failure so original error surfaces
      }
    }
    throw err;
  } finally {
    client.release();
  }
}

async function receiveInventory(validated, options = {}) {
  const pool = options.pool || defaultPool;

  return withTransaction(pool, async (client, markEnded) => {
    const reservation = await reserveOrReplayIdempotency(client, validated);
    if (reservation.kind === 'CONFLICT') {
      await client.query('ROLLBACK');
      markEnded();
      return { statusCode: reservation.statusCode, body: reservation.body, replayed: false };
    }
    if (reservation.kind === 'REPLAY') {
      await client.query('ROLLBACK');
      markEnded();
      return { statusCode: reservation.statusCode, body: reservation.body, replayed: true };
    }

    const binRes = await client.query(
      'SELECT id, code FROM bins WHERE code = $1 FOR UPDATE',
      [validated.bin]
    );

    if (binRes.rowCount === 0) {
      const res = await commitRejection(client, validated, {
        statusCode: 404,
        reasonCode: 'BIN_NOT_FOUND',
        message: `Bin '${validated.bin}' does not exist`,
        srcBin: null,
        dstBin: validated.bin
      });
      markEnded();
      return res;
    }

    const binRow = binRes.rows[0];
    const invRes = await client.query(
      'SELECT bin_id, product_id, batch_id, quantity FROM inventory WHERE bin_id = $1 FOR UPDATE',
      [binRow.id]
    );

    let newQuantity;
    let updatedAt;

    if (invRes.rowCount > 0) {
      const existing = invRes.rows[0];
      if (
        existing.product_id !== validated.product_id ||
        existing.batch_id !== validated.batch_id
      ) {
        const res = await commitRejection(client, validated, {
          statusCode: 409,
          reasonCode: 'BIN_BATCH_CONFLICT',
          message: `Bin '${validated.bin}' already contains ${existing.product_id} / ${existing.batch_id}`,
          srcBin: null,
          dstBin: validated.bin,
          extra: {
            existing_product_id: existing.product_id,
            existing_batch_id: existing.batch_id
          }
        });
        markEnded();
        return res;
      }

      const nextQtyBig = BigInt(existing.quantity) + BigInt(validated.quantity);
      if (nextQtyBig > MAX_SAFE_INT_BIG) {
        const res = await commitRejection(client, validated, {
          statusCode: 422,
          reasonCode: 'QUANTITY_OVERFLOW',
          message: 'Resulting bin quantity exceeds maximum safe integer',
          srcBin: null,
          dstBin: validated.bin
        });
        markEnded();
        return res;
      }

      const updated = await client.query(
        `UPDATE inventory
         SET quantity = $1, updated_at = NOW()
         WHERE bin_id = $2
         RETURNING quantity, updated_at`,
        [nextQtyBig.toString(), binRow.id]
      );
      newQuantity = parseDbSafeInt(updated.rows[0].quantity);
      updatedAt = updated.rows[0].updated_at.toISOString();
    } else {
      const insertedInv = await client.query(
        `INSERT INTO inventory (bin_id, product_id, batch_id, quantity)
         VALUES ($1, $2, $3, $4)
         RETURNING quantity, updated_at`,
        [binRow.id, validated.product_id, validated.batch_id, validated.quantity]
      );
      newQuantity = parseDbSafeInt(insertedInv.rows[0].quantity);
      updatedAt = insertedInv.rows[0].updated_at.toISOString();
    }

    const { recordedAt } = await insertLedgerRow(client, {
      transaction_id: validated.transaction_id,
      operation: 'RECEIVE',
      status: 'ACCEPTED',
      reason_code: null,
      product_id: validated.product_id,
      batch_id: validated.batch_id,
      src_bin: null,
      dst_bin: validated.bin,
      quantity: validated.quantity,
      operator_id: validated.operator_id,
      order_id: null,
      client_ts: validated.client_ts
    });

    const body = {
      transaction_id: validated.transaction_id,
      operation: 'RECEIVE',
      status: 'ACCEPTED',
      bin: validated.bin,
      product_id: validated.product_id,
      batch_id: validated.batch_id,
      quantity_changed: validated.quantity,
      new_quantity: newQuantity,
      operator_id: validated.operator_id,
      ts: recordedAt
    };

    const eventPayload = {
      transaction_id: validated.transaction_id,
      operation: 'RECEIVE',
      product_id: validated.product_id,
      batch_id: validated.batch_id,
      quantity: validated.quantity,
      operator_id: validated.operator_id,
      ts: recordedAt,
      bins: [
        {
          bin: validated.bin,
          product_id: validated.product_id,
          batch_id: validated.batch_id,
          quantity: newQuantity,
          empty: false,
          updated_at: updatedAt
        }
      ]
    };

    await insertOutboxEvent(client, validated.transaction_id, eventPayload);
    await finalizeIdempotency(client, validated.transaction_id, 201, body);

    if (typeof options.beforeCommitHook === 'function') {
      await options.beforeCommitHook(client);
    }

    await client.query('COMMIT');
    markEnded();

    return { statusCode: 201, body, replayed: false };
  });
}

async function pickInventory(validated, options = {}) {
  const pool = options.pool || defaultPool;

  return withTransaction(pool, async (client, markEnded) => {
    const reservation = await reserveOrReplayIdempotency(client, validated);
    if (reservation.kind === 'CONFLICT') {
      await client.query('ROLLBACK');
      markEnded();
      return { statusCode: reservation.statusCode, body: reservation.body, replayed: false };
    }
    if (reservation.kind === 'REPLAY') {
      await client.query('ROLLBACK');
      markEnded();
      return { statusCode: reservation.statusCode, body: reservation.body, replayed: true };
    }

    const binRes = await client.query(
      'SELECT id, code FROM bins WHERE code = $1 FOR UPDATE',
      [validated.bin]
    );

    if (binRes.rowCount === 0) {
      const res = await commitRejection(client, validated, {
        statusCode: 404,
        reasonCode: 'BIN_NOT_FOUND',
        message: `Bin '${validated.bin}' does not exist`,
        srcBin: validated.bin,
        dstBin: null
      });
      markEnded();
      return res;
    }

    const binRow = binRes.rows[0];
    const invRes = await client.query(
      'SELECT bin_id, product_id, batch_id, quantity FROM inventory WHERE bin_id = $1 FOR UPDATE',
      [binRow.id]
    );

    if (invRes.rowCount === 0) {
      const res = await commitRejection(client, validated, {
        statusCode: 409,
        reasonCode: 'INSUFFICIENT_STOCK',
        message: `Bin '${validated.bin}' is empty; cannot pick ${validated.quantity}`,
        srcBin: validated.bin,
        dstBin: null,
        extra: { available_quantity: 0, requested_quantity: validated.quantity }
      });
      markEnded();
      return res;
    }

    const existing = invRes.rows[0];
    if (
      existing.product_id !== validated.product_id ||
      existing.batch_id !== validated.batch_id
    ) {
      const res = await commitRejection(client, validated, {
        statusCode: 409,
        reasonCode: 'BIN_BATCH_CONFLICT',
        message: `Bin '${validated.bin}' contains ${existing.product_id} / ${existing.batch_id}, not ${validated.product_id} / ${validated.batch_id}`,
        srcBin: validated.bin,
        dstBin: null,
        extra: {
          existing_product_id: existing.product_id,
          existing_batch_id: existing.batch_id
        }
      });
      markEnded();
      return res;
    }

    const currentQtyBig = BigInt(existing.quantity);
    const reqQtyBig = BigInt(validated.quantity);
    if (currentQtyBig < reqQtyBig) {
      const res = await commitRejection(client, validated, {
        statusCode: 409,
        reasonCode: 'INSUFFICIENT_STOCK',
        message: `Insufficient stock in bin '${validated.bin}': available ${existing.quantity}, requested ${validated.quantity}`,
        srcBin: validated.bin,
        dstBin: null,
        extra: {
          available_quantity: parseDbSafeInt(existing.quantity),
          requested_quantity: validated.quantity
        }
      });
      markEnded();
      return res;
    }

    const remainingBig = currentQtyBig - reqQtyBig;
    let newQuantity = 0;
    let updatedAt = null;
    let empty = true;

    if (remainingBig === 0n) {
      await client.query('DELETE FROM inventory WHERE bin_id = $1', [binRow.id]);
    } else {
      const updated = await client.query(
        `UPDATE inventory
         SET quantity = $1, updated_at = NOW()
         WHERE bin_id = $2
         RETURNING quantity, updated_at`,
        [remainingBig.toString(), binRow.id]
      );
      newQuantity = parseDbSafeInt(updated.rows[0].quantity);
      updatedAt = updated.rows[0].updated_at.toISOString();
      empty = false;
    }

    const { recordedAt } = await insertLedgerRow(client, {
      transaction_id: validated.transaction_id,
      operation: 'PICK',
      status: 'ACCEPTED',
      reason_code: null,
      product_id: validated.product_id,
      batch_id: validated.batch_id,
      src_bin: validated.bin,
      dst_bin: null,
      quantity: validated.quantity,
      operator_id: validated.operator_id,
      order_id: validated.order_id,
      client_ts: validated.client_ts
    });

    const body = {
      transaction_id: validated.transaction_id,
      operation: 'PICK',
      status: 'ACCEPTED',
      bin: validated.bin,
      product_id: validated.product_id,
      batch_id: validated.batch_id,
      quantity_changed: validated.quantity,
      new_quantity: newQuantity,
      operator_id: validated.operator_id,
      order_id: validated.order_id,
      ts: recordedAt
    };

    const eventPayload = {
      transaction_id: validated.transaction_id,
      operation: 'PICK',
      product_id: validated.product_id,
      batch_id: validated.batch_id,
      quantity: validated.quantity,
      operator_id: validated.operator_id,
      order_id: validated.order_id,
      ts: recordedAt,
      bins: [
        {
          bin: validated.bin,
          product_id: empty ? null : validated.product_id,
          batch_id: empty ? null : validated.batch_id,
          quantity: newQuantity,
          empty,
          updated_at: updatedAt
        }
      ]
    };

    await insertOutboxEvent(client, validated.transaction_id, eventPayload);
    await finalizeIdempotency(client, validated.transaction_id, 201, body);

    if (typeof options.beforeCommitHook === 'function') {
      await options.beforeCommitHook(client);
    }

    await client.query('COMMIT');
    markEnded();

    return { statusCode: 201, body, replayed: false };
  });
}

async function moveInventory(validated, options = {}) {
  const pool = options.pool || defaultPool;

  return withTransaction(pool, async (client, markEnded) => {
    const reservation = await reserveOrReplayIdempotency(client, validated);
    if (reservation.kind === 'CONFLICT') {
      await client.query('ROLLBACK');
      markEnded();
      return { statusCode: reservation.statusCode, body: reservation.body, replayed: false };
    }
    if (reservation.kind === 'REPLAY') {
      await client.query('ROLLBACK');
      markEnded();
      return { statusCode: reservation.statusCode, body: reservation.body, replayed: true };
    }

    if (validated.from_bin === validated.to_bin) {
      const res = await commitRejection(client, validated, {
        statusCode: 422,
        reasonCode: 'SAME_BIN_MOVE',
        message: `Source and destination bin cannot be the same ('${validated.from_bin}')`,
        srcBin: validated.from_bin,
        dstBin: validated.to_bin
      });
      markEnded();
      return res;
    }

    // Lock both parent bin rows in ascending id order to prevent opposing-move deadlocks.
    const binsRes = await client.query(
      `SELECT id, code
       FROM bins
       WHERE code = ANY($1::text[])
       ORDER BY id ASC
       FOR UPDATE`,
      [[validated.from_bin, validated.to_bin]]
    );

    const binByCode = new Map(binsRes.rows.map((r) => [r.code, r]));
    const fromBinRow = binByCode.get(validated.from_bin);
    const toBinRow = binByCode.get(validated.to_bin);

    if (!fromBinRow || !toBinRow) {
      const missing = [];
      if (!fromBinRow) missing.push(validated.from_bin);
      if (!toBinRow) missing.push(validated.to_bin);
      const res = await commitRejection(client, validated, {
        statusCode: 404,
        reasonCode: 'BIN_NOT_FOUND',
        message: `Unknown bin(s): ${missing.join(', ')}`,
        srcBin: validated.from_bin,
        dstBin: validated.to_bin,
        extra: { missing_bins: missing }
      });
      markEnded();
      return res;
    }

    const invRes = await client.query(
      `SELECT bin_id, product_id, batch_id, quantity
       FROM inventory
       WHERE bin_id = ANY($1::bigint[])
       ORDER BY bin_id ASC
       FOR UPDATE`,
      [[fromBinRow.id, toBinRow.id]]
    );

    const invByBinId = new Map(invRes.rows.map((r) => [String(r.bin_id), r]));
    const srcInv = invByBinId.get(String(fromBinRow.id));
    const dstInv = invByBinId.get(String(toBinRow.id));

    if (!srcInv) {
      const res = await commitRejection(client, validated, {
        statusCode: 409,
        reasonCode: 'INSUFFICIENT_STOCK',
        message: `Source bin '${validated.from_bin}' is empty`,
        srcBin: validated.from_bin,
        dstBin: validated.to_bin,
        extra: { available_quantity: 0, requested_quantity: validated.quantity }
      });
      markEnded();
      return res;
    }

    if (
      srcInv.product_id !== validated.product_id ||
      srcInv.batch_id !== validated.batch_id
    ) {
      const res = await commitRejection(client, validated, {
        statusCode: 409,
        reasonCode: 'BIN_BATCH_CONFLICT',
        message: `Source bin '${validated.from_bin}' contains ${srcInv.product_id} / ${srcInv.batch_id}`,
        srcBin: validated.from_bin,
        dstBin: validated.to_bin,
        extra: {
          conflict_bin: validated.from_bin,
          existing_product_id: srcInv.product_id,
          existing_batch_id: srcInv.batch_id
        }
      });
      markEnded();
      return res;
    }

    const srcQtyBig = BigInt(srcInv.quantity);
    const reqQtyBig = BigInt(validated.quantity);
    if (srcQtyBig < reqQtyBig) {
      const res = await commitRejection(client, validated, {
        statusCode: 409,
        reasonCode: 'INSUFFICIENT_STOCK',
        message: `Insufficient stock in source bin '${validated.from_bin}': available ${srcInv.quantity}, requested ${validated.quantity}`,
        srcBin: validated.from_bin,
        dstBin: validated.to_bin,
        extra: {
          available_quantity: parseDbSafeInt(srcInv.quantity),
          requested_quantity: validated.quantity
        }
      });
      markEnded();
      return res;
    }

    if (
      dstInv &&
      (dstInv.product_id !== validated.product_id ||
        dstInv.batch_id !== validated.batch_id)
    ) {
      const res = await commitRejection(client, validated, {
        statusCode: 409,
        reasonCode: 'BIN_BATCH_CONFLICT',
        message: `Destination bin '${validated.to_bin}' already contains ${dstInv.product_id} / ${dstInv.batch_id}`,
        srcBin: validated.from_bin,
        dstBin: validated.to_bin,
        extra: {
          conflict_bin: validated.to_bin,
          existing_product_id: dstInv.product_id,
          existing_batch_id: dstInv.batch_id
        }
      });
      markEnded();
      return res;
    }

    const dstNewQtyBig = (dstInv ? BigInt(dstInv.quantity) : 0n) + reqQtyBig;
    if (dstNewQtyBig > MAX_SAFE_INT_BIG) {
      const res = await commitRejection(client, validated, {
        statusCode: 422,
        reasonCode: 'QUANTITY_OVERFLOW',
        message: 'Destination bin quantity exceeds maximum safe integer',
        srcBin: validated.from_bin,
        dstBin: validated.to_bin
      });
      markEnded();
      return res;
    }

    // Debit source bin
    const srcRemainingBig = srcQtyBig - reqQtyBig;
    let srcNewQty = 0;
    let srcUpdatedAt = null;
    let srcEmpty = true;

    if (srcRemainingBig === 0n) {
      await client.query('DELETE FROM inventory WHERE bin_id = $1', [fromBinRow.id]);
    } else {
      const srcUpdated = await client.query(
        `UPDATE inventory
         SET quantity = $1, updated_at = NOW()
         WHERE bin_id = $2
         RETURNING quantity, updated_at`,
        [srcRemainingBig.toString(), fromBinRow.id]
      );
      srcNewQty = parseDbSafeInt(srcUpdated.rows[0].quantity);
      srcUpdatedAt = srcUpdated.rows[0].updated_at.toISOString();
      srcEmpty = false;
    }

    // Credit destination bin
    let dstNewQty;
    let dstUpdatedAt;

    if (dstInv) {
      const dstUpdated = await client.query(
        `UPDATE inventory
         SET quantity = $1, updated_at = NOW()
         WHERE bin_id = $2
         RETURNING quantity, updated_at`,
        [dstNewQtyBig.toString(), toBinRow.id]
      );
      dstNewQty = parseDbSafeInt(dstUpdated.rows[0].quantity);
      dstUpdatedAt = dstUpdated.rows[0].updated_at.toISOString();
    } else {
      const dstInserted = await client.query(
        `INSERT INTO inventory (bin_id, product_id, batch_id, quantity)
         VALUES ($1, $2, $3, $4)
         RETURNING quantity, updated_at`,
        [toBinRow.id, validated.product_id, validated.batch_id, validated.quantity]
      );
      dstNewQty = parseDbSafeInt(dstInserted.rows[0].quantity);
      dstUpdatedAt = dstInserted.rows[0].updated_at.toISOString();
    }

    const { recordedAt } = await insertLedgerRow(client, {
      transaction_id: validated.transaction_id,
      operation: 'MOVE',
      status: 'ACCEPTED',
      reason_code: null,
      product_id: validated.product_id,
      batch_id: validated.batch_id,
      src_bin: validated.from_bin,
      dst_bin: validated.to_bin,
      quantity: validated.quantity,
      operator_id: validated.operator_id,
      order_id: null,
      client_ts: validated.client_ts
    });

    const body = {
      transaction_id: validated.transaction_id,
      operation: 'MOVE',
      status: 'ACCEPTED',
      from_bin: validated.from_bin,
      to_bin: validated.to_bin,
      product_id: validated.product_id,
      batch_id: validated.batch_id,
      quantity_changed: validated.quantity,
      from_bin_quantity: srcNewQty,
      to_bin_quantity: dstNewQty,
      operator_id: validated.operator_id,
      ts: recordedAt
    };

    const eventPayload = {
      transaction_id: validated.transaction_id,
      operation: 'MOVE',
      product_id: validated.product_id,
      batch_id: validated.batch_id,
      quantity: validated.quantity,
      operator_id: validated.operator_id,
      ts: recordedAt,
      bins: [
        {
          bin: validated.from_bin,
          product_id: srcEmpty ? null : validated.product_id,
          batch_id: srcEmpty ? null : validated.batch_id,
          quantity: srcNewQty,
          empty: srcEmpty,
          updated_at: srcUpdatedAt
        },
        {
          bin: validated.to_bin,
          product_id: validated.product_id,
          batch_id: validated.batch_id,
          quantity: dstNewQty,
          empty: false,
          updated_at: dstUpdatedAt
        }
      ]
    };

    await insertOutboxEvent(client, validated.transaction_id, eventPayload);
    await finalizeIdempotency(client, validated.transaction_id, 201, body);

    if (typeof options.beforeCommitHook === 'function') {
      await options.beforeCommitHook(client);
    }

    await client.query('COMMIT');
    markEnded();

    return { statusCode: 201, body, replayed: false };
  });
}

/**
 * Lock-free snapshot read under PostgreSQL MVCC READ COMMITTED.
 */
async function getBinSnapshot(binCode, options = {}) {
  const pool = options.pool || defaultPool;
  const res = await pool.query(
    `SELECT
       b.code AS bin,
       z.code AS zone,
       w.code AS warehouse,
       p.code AS plant,
       i.product_id,
       i.batch_id,
       i.quantity,
       i.updated_at
     FROM bins b
     JOIN zones z ON z.id = b.zone_id
     JOIN warehouses w ON w.id = z.warehouse_id
     JOIN plants p ON p.id = w.plant_id
     LEFT JOIN inventory i ON i.bin_id = b.id
     WHERE b.code = $1`,
    [binCode]
  );

  if (res.rowCount === 0) {
    return null;
  }

  const row = res.rows[0];
  const occupied = row.quantity !== null;
  return {
    bin: row.bin,
    plant: row.plant,
    warehouse: row.warehouse,
    zone: row.zone,
    product_id: occupied ? row.product_id : null,
    batch_id: occupied ? row.batch_id : null,
    quantity: occupied ? parseDbSafeInt(row.quantity) : 0,
    empty: !occupied,
    updated_at: occupied && row.updated_at ? row.updated_at.toISOString() : null
  };
}

/**
 * Lock-free chronological audit ledger query for a bin.
 */
async function getBinTransactions(binCode, options = {}) {
  const pool = options.pool || defaultPool;

  const binRes = await pool.query('SELECT code FROM bins WHERE code = $1', [
    binCode
  ]);
  if (binRes.rowCount === 0) {
    return null;
  }

  const txRes = await pool.query(
    `SELECT
       transaction_id,
       operation,
       status,
       reason_code,
       product_id,
       batch_id,
       src_bin,
       dst_bin,
       quantity,
       operator_id,
       order_id,
       client_ts,
       recorded_at
     FROM inventory_transactions
     WHERE src_bin = $1 OR dst_bin = $1
     ORDER BY id ASC`,
    [binCode]
  );

  return {
    bin: binCode,
    transactions: txRes.rows.map((r) => ({
      transaction_id: r.transaction_id,
      operation: r.operation,
      status: r.status,
      reason_code: r.reason_code,
      product_id: r.product_id,
      batch_id: r.batch_id,
      src_bin: r.src_bin,
      dst_bin: r.dst_bin,
      quantity: parseDbSafeInt(r.quantity),
      operator_id: r.operator_id,
      order_id: r.order_id,
      client_ts: r.client_ts ? r.client_ts.toISOString() : null,
      ts: r.recorded_at.toISOString()
    }))
  };
}

module.exports = {
  receiveInventory,
  pickInventory,
  moveInventory,
  getBinSnapshot,
  getBinTransactions
};
