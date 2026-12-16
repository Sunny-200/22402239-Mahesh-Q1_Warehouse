'use strict';

const crypto = require('node:crypto');

/**
 * Build the semantic canonical payload used for idempotency fingerprinting.
 * Excludes transport metadata such as client_ts so retries remain idempotent.
 */
function buildCanonicalPayload(validated) {
  if (validated.operation === 'RECEIVE') {
    return {
      operation: 'RECEIVE',
      transaction_id: validated.transaction_id,
      bin: validated.bin,
      product_id: validated.product_id,
      batch_id: validated.batch_id,
      quantity: validated.quantity,
      operator_id: validated.operator_id
    };
  }

  if (validated.operation === 'PICK') {
    return {
      operation: 'PICK',
      transaction_id: validated.transaction_id,
      bin: validated.bin,
      product_id: validated.product_id,
      batch_id: validated.batch_id,
      quantity: validated.quantity,
      operator_id: validated.operator_id,
      order_id: validated.order_id ?? null
    };
  }

  return {
    operation: 'MOVE',
    transaction_id: validated.transaction_id,
    from_bin: validated.from_bin,
    to_bin: validated.to_bin,
    product_id: validated.product_id,
    batch_id: validated.batch_id,
    quantity: validated.quantity,
    operator_id: validated.operator_id
  };
}

function hashCanonicalPayload(canonicalPayload) {
  return crypto
    .createHash('sha256')
    .update(JSON.stringify(canonicalPayload))
    .digest('hex');
}

module.exports = {
  buildCanonicalPayload,
  hashCanonicalPayload
};
