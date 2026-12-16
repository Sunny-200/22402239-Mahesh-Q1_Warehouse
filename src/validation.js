'use strict';

const MAX_SAFE_INT_BIG = BigInt(Number.MAX_SAFE_INTEGER);
const RFC3339_REGEX =
  /^(\d{4})-(\d{2})-(\d{2})[Tt](\d{2}):(\d{2}):(\d{2})(\.\d+)?([Zz]|([+-])(\d{2}):(\d{2}))$/;

const ALLOWED_FIELDS = {
  RECEIVE: new Set([
    'transaction_id',
    'operation',
    'bin',
    'product_id',
    'batch_id',
    'quantity',
    'operator_id',
    'client_ts'
  ]),
  PICK: new Set([
    'transaction_id',
    'operation',
    'bin',
    'product_id',
    'batch_id',
    'quantity',
    'operator_id',
    'order_id',
    'client_ts'
  ]),
  MOVE: new Set([
    'transaction_id',
    'operation',
    'from_bin',
    'to_bin',
    'product_id',
    'batch_id',
    'quantity',
    'operator_id',
    'client_ts'
  ])
};

class ValidationError extends Error {
  constructor(message, details = []) {
    super(message);
    this.name = 'ValidationError';
    this.statusCode = 400;
    this.code = 'VALIDATION_ERROR';
    this.details = details;
  }
}

function isPlainObject(value) {
  return (
    typeof value === 'object' &&
    value !== null &&
    !Array.isArray(value) &&
    Object.getPrototypeOf(value) === Object.prototype
  );
}

function validateNonEmptyString(value, field, errors) {
  if (typeof value !== 'string' || value.trim().length === 0) {
    errors.push(`${field} must be a non-empty string`);
    return null;
  }
  return value;
}

function validateQuantity(value, errors) {
  if (
    typeof value !== 'number' ||
    !Number.isSafeInteger(value) ||
    value <= 0
  ) {
    errors.push(
      `quantity must be a safe positive integer between 1 and ${Number.MAX_SAFE_INTEGER}`
    );
    return null;
  }
  return value;
}

/**
 * Parse and validate an RFC 3339 timestamp string, returning a UTC ISO-8601 string.
 */
function parseRfc3339ToUtcIso(value, field, errors) {
  if (typeof value !== 'string') {
    errors.push(`${field} must be an RFC 3339 timestamp string`);
    return null;
  }

  const match = RFC3339_REGEX.exec(value);
  if (!match) {
    errors.push(`${field} must be a valid RFC 3339 timestamp`);
    return null;
  }

  const year = Number(match[1]);
  const month = Number(match[2]);
  const day = Number(match[3]);
  const hour = Number(match[4]);
  const minute = Number(match[5]);
  const second = Number(match[6]);
  const tz = match[8];

  if (month < 1 || month > 12 || day < 1 || day > 31) {
    errors.push(`${field} has an invalid calendar date`);
    return null;
  }
  if (hour > 23 || minute > 59 || second > 59) {
    errors.push(`${field} has an invalid time of day`);
    return null;
  }

  // Verify exact calendar date (e.g., reject Feb 30 or Apr 31)
  const checkDate = new Date(Date.UTC(year, month - 1, day, hour, minute, second));
  if (
    checkDate.getUTCFullYear() !== year ||
    checkDate.getUTCMonth() !== month - 1 ||
    checkDate.getUTCDate() !== day
  ) {
    errors.push(`${field} has a non-existent calendar date`);
    return null;
  }

  if (tz !== 'Z' && tz !== 'z') {
    const offsetHours = Number(match[10]);
    const offsetMinutes = Number(match[11]);
    if (offsetHours > 23 || offsetMinutes > 59) {
      errors.push(`${field} has an invalid timezone offset`);
      return null;
    }
  }

  const parsed = new Date(value);
  if (Number.isNaN(parsed.getTime())) {
    errors.push(`${field} could not be parsed as a timestamp`);
    return null;
  }

  return parsed.toISOString();
}

/**
 * Safely convert a PostgreSQL BIGINT (returned by pg as string or number) into a JS safe integer.
 */
function parseDbSafeInt(value, fieldName = 'quantity') {
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value) || value < 0) {
      throw new RangeError(`${fieldName} is outside safe integer range: ${value}`);
    }
    return value;
  }
  if (typeof value === 'string' && /^-?\d+$/.test(value)) {
    const big = BigInt(value);
    if (big < 0n || big > MAX_SAFE_INT_BIG) {
      throw new RangeError(`${fieldName} exceeds Number.MAX_SAFE_INTEGER: ${value}`);
    }
    return Number(big);
  }
  throw new TypeError(`Invalid integer representation for ${fieldName}: ${value}`);
}

function validateMutationPayload(operation, rawBody) {
  if (!isPlainObject(rawBody)) {
    throw new ValidationError('Request body must be a JSON object', [
      'body must be a JSON object'
    ]);
  }

  const allowed = ALLOWED_FIELDS[operation];
  const errors = [];

  for (const key of Object.keys(rawBody)) {
    if (!allowed.has(key)) {
      errors.push(`Unknown or unsupported field for ${operation}: ${key}`);
    }
  }

  if (rawBody.operation !== undefined && rawBody.operation !== operation) {
    errors.push(`operation must be '${operation}' when provided`);
  }

  const transaction_id = validateNonEmptyString(
    rawBody.transaction_id,
    'transaction_id',
    errors
  );
  const product_id = validateNonEmptyString(
    rawBody.product_id,
    'product_id',
    errors
  );
  const batch_id = validateNonEmptyString(rawBody.batch_id, 'batch_id', errors);
  const operator_id = validateNonEmptyString(
    rawBody.operator_id,
    'operator_id',
    errors
  );
  const quantity = validateQuantity(rawBody.quantity, errors);

  let client_ts = null;
  if (rawBody.client_ts !== undefined) {
    client_ts = parseRfc3339ToUtcIso(rawBody.client_ts, 'client_ts', errors);
  }

  if (operation === 'RECEIVE' || operation === 'PICK') {
    const bin = validateNonEmptyString(rawBody.bin, 'bin', errors);
    let order_id = null;
    if (operation === 'PICK' && rawBody.order_id !== undefined) {
      order_id = validateNonEmptyString(rawBody.order_id, 'order_id', errors);
    }

    if (errors.length > 0) {
      throw new ValidationError('Invalid request payload', errors);
    }

    return operation === 'PICK'
      ? {
          operation,
          transaction_id,
          bin,
          product_id,
          batch_id,
          quantity,
          operator_id,
          order_id,
          client_ts
        }
      : {
          operation,
          transaction_id,
          bin,
          product_id,
          batch_id,
          quantity,
          operator_id,
          client_ts
        };
  }

  const from_bin = validateNonEmptyString(rawBody.from_bin, 'from_bin', errors);
  const to_bin = validateNonEmptyString(rawBody.to_bin, 'to_bin', errors);

  if (errors.length > 0) {
    throw new ValidationError('Invalid request payload', errors);
  }

  return {
    operation,
    transaction_id,
    from_bin,
    to_bin,
    product_id,
    batch_id,
    quantity,
    operator_id,
    client_ts
  };
}

function validateBinParam(binCode) {
  if (typeof binCode !== 'string' || binCode.trim().length === 0) {
    throw new ValidationError('Invalid bin code', [
      'bin path parameter must be a non-empty string'
    ]);
  }
  return binCode;
}

module.exports = {
  MAX_SAFE_INT_BIG,
  ValidationError,
  validateMutationPayload,
  validateBinParam,
  parseDbSafeInt,
  parseRfc3339ToUtcIso
};
