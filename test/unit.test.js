'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  ValidationError,
  validateMutationPayload,
  parseDbSafeInt,
  parseRfc3339ToUtcIso
} = require('../src/validation');
const {
  buildCanonicalPayload,
  hashCanonicalPayload
} = require('../src/idempotency');

test('validates sample RECEIVE, MOVE, PICK payloads and normalizes client_ts to UTC', () => {
  const receive = validateMutationPayload('RECEIVE', {
    transaction_id: 'TXN-101',
    operation: 'RECEIVE',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 100,
    operator_id: 'OP-23',
    client_ts: '2026-11-10T09:00:00+05:30'
  });
  assert.equal(receive.client_ts, '2026-11-10T03:30:00.000Z');
  assert.equal(receive.quantity, 100);

  const move = validateMutationPayload('MOVE', {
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
  assert.equal(move.from_bin, 'A-12');
  assert.equal(move.to_bin, 'B-05');

  const pick = validateMutationPayload('PICK', {
    transaction_id: 'TXN-103',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 70,
    order_id: 'SO-10045',
    operator_id: 'OP-11'
  });
  assert.equal(pick.order_id, 'SO-10045');
  assert.equal(pick.client_ts, null);
});

test('rejects invalid quantities, unknown fields, and malformed timestamps', () => {
  for (const badQty of [0, -5, 1.5, '10', true, null, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(
      () =>
        validateMutationPayload('RECEIVE', {
          transaction_id: 'T1',
          bin: 'A-12',
          product_id: 'CAP-100',
          batch_id: 'BATCH-001',
          quantity: badQty,
          operator_id: 'OP-1'
        }),
      ValidationError
    );
  }

  assert.throws(
    () =>
      validateMutationPayload('RECEIVE', {
        transaction_id: 'T2',
        bin: 'A-12',
        product_id: 'CAP-100',
        batch_id: 'BATCH-001',
        quantity: 5,
        operator_id: 'OP-1',
        order_id: 'SO-1'
      }),
    ValidationError
  );

  assert.throws(
    () =>
      validateMutationPayload('PICK', {
        transaction_id: 'T3',
        operation: 'RECEIVE',
        bin: 'A-12',
        product_id: 'CAP-100',
        batch_id: 'BATCH-001',
        quantity: 5,
        operator_id: 'OP-1'
      }),
    ValidationError
  );

  assert.throws(() => validateMutationPayload('PICK', ['not-an-object']), ValidationError);
  assert.throws(() => validateMutationPayload('PICK', null), ValidationError);

  const errors = [];
  assert.equal(parseRfc3339ToUtcIso('2026-02-30T10:00:00Z', 'client_ts', errors), null);
  assert.equal(errors.length, 1);

  const errors2 = [];
  assert.equal(parseRfc3339ToUtcIso('2026-11-10', 'client_ts', errors2), null);
  assert.equal(errors2.length, 1);
});

test('idempotency fingerprint ignores client_ts and detects semantic changes', () => {
  const p1 = validateMutationPayload('PICK', {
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

  const p2 = validateMutationPayload('PICK', {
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

  const p3 = validateMutationPayload('PICK', {
    transaction_id: 'TXN-103',
    operation: 'PICK',
    bin: 'A-12',
    product_id: 'CAP-100',
    batch_id: 'BATCH-001',
    quantity: 71,
    order_id: 'SO-10045',
    operator_id: 'OP-11',
    client_ts: '2026-11-10T09:10:04+05:30'
  });

  assert.equal(
    hashCanonicalPayload(buildCanonicalPayload(p1)),
    hashCanonicalPayload(buildCanonicalPayload(p2))
  );
  assert.notEqual(
    hashCanonicalPayload(buildCanonicalPayload(p1)),
    hashCanonicalPayload(buildCanonicalPayload(p3))
  );
});

test('parseDbSafeInt enforces JavaScript safe integer bounds on BIGINT strings', () => {
  assert.equal(parseDbSafeInt('0'), 0);
  assert.equal(parseDbSafeInt('9007199254740991'), Number.MAX_SAFE_INTEGER);
  assert.throws(() => parseDbSafeInt('9007199254740992'), RangeError);
  assert.throws(() => parseDbSafeInt('-1'), RangeError);
  assert.throws(() => parseDbSafeInt('abc'), TypeError);
});
