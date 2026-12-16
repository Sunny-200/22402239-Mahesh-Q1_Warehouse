'use strict';

const express = require('express');
const {
  receiveInventory,
  pickInventory,
  moveInventory,
  getBinSnapshot,
  getBinTransactions
} = require('./inventoryService');
const {
  ValidationError,
  validateMutationPayload,
  validateBinParam
} = require('./validation');

function parseLastEventId(rawHeader) {
  if (rawHeader === undefined || rawHeader === null || rawHeader === '') {
    return null;
  }
  const str = String(rawHeader).trim();
  if (!/^\d+$/.test(str)) {
    throw new ValidationError('Invalid Last-Event-ID header', [
      'Last-Event-ID must be a non-negative integer'
    ]);
  }
  const big = BigInt(str);
  if (big > BigInt(Number.MAX_SAFE_INTEGER)) {
    throw new ValidationError('Invalid Last-Event-ID header', [
      'Last-Event-ID exceeds safe integer range'
    ]);
  }
  return Number(big);
}

function createApp({ pool, streamHub }) {
  const app = express();
  app.disable('x-powered-by');

  app.use(express.json({ limit: '64kb', strict: false }));

  app.post('/inventory/receive', async (req, res, next) => {
    try {
      const validated = validateMutationPayload('RECEIVE', req.body);
      const result = await receiveInventory(validated, { pool });
      if (result.statusCode === 201 && !result.replayed && streamHub) {
        void streamHub.triggerRelay();
      }
      if (result.replayed) {
        res.setHeader('X-Idempotent-Replay', 'true');
      }
      return res.status(result.statusCode).json(result.body);
    } catch (err) {
      return next(err);
    }
  });

  app.post('/inventory/pick', async (req, res, next) => {
    try {
      const validated = validateMutationPayload('PICK', req.body);
      const result = await pickInventory(validated, { pool });
      if (result.statusCode === 201 && !result.replayed && streamHub) {
        void streamHub.triggerRelay();
      }
      if (result.replayed) {
        res.setHeader('X-Idempotent-Replay', 'true');
      }
      return res.status(result.statusCode).json(result.body);
    } catch (err) {
      return next(err);
    }
  });

  app.post('/inventory/move', async (req, res, next) => {
    try {
      const validated = validateMutationPayload('MOVE', req.body);
      const result = await moveInventory(validated, { pool });
      if (result.statusCode === 201 && !result.replayed && streamHub) {
        void streamHub.triggerRelay();
      }
      if (result.replayed) {
        res.setHeader('X-Idempotent-Replay', 'true');
      }
      return res.status(result.statusCode).json(result.body);
    } catch (err) {
      return next(err);
    }
  });

  app.get('/inventory/:bin', async (req, res, next) => {
    try {
      const binCode = validateBinParam(req.params.bin);
      const snapshot = await getBinSnapshot(binCode, { pool });
      if (!snapshot) {
        return res.status(404).json({
          error: 'BIN_NOT_FOUND',
          message: `Bin '${binCode}' does not exist`
        });
      }
      return res.status(200).json(snapshot);
    } catch (err) {
      return next(err);
    }
  });

  app.get('/transactions/:bin', async (req, res, next) => {
    try {
      const binCode = validateBinParam(req.params.bin);
      const ledger = await getBinTransactions(binCode, { pool });
      if (!ledger) {
        return res.status(404).json({
          error: 'BIN_NOT_FOUND',
          message: `Bin '${binCode}' does not exist`
        });
      }
      return res.status(200).json(ledger);
    } catch (err) {
      return next(err);
    }
  });

  app.get('/stream/inventory', async (req, res, next) => {
    try {
      const rawLastEventId =
        req.get('Last-Event-ID') ?? req.query.lastEventId;
      const lastEventSeq = parseLastEventId(rawLastEventId);
      await streamHub.subscribe(req, res, lastEventSeq);
    } catch (err) {
      if (!res.headersSent) {
        return next(err);
      }
      res.end();
    }
  });

  app.use((req, res) => {
    res.status(404).json({
      error: 'NOT_FOUND',
      message: `Route ${req.method} ${req.originalUrl} not found`
    });
  });

  app.use((err, req, res, _next) => {
    if (err instanceof ValidationError) {
      return res.status(400).json({
        error: err.code,
        message: err.message,
        details: err.details
      });
    }

    if (
      err.type === 'entity.too.large' ||
      err.status === 413 ||
      err.statusCode === 413
    ) {
      return res.status(413).json({
        error: 'PAYLOAD_TOO_LARGE',
        message: 'Request body exceeds 64kb limit'
      });
    }

    if (
      (err instanceof SyntaxError &&
        (err.status === 400 || err.statusCode === 400) &&
        'body' in err) ||
      err.type === 'entity.parse.failed'
    ) {
      return res.status(400).json({
        error: 'VALIDATION_ERROR',
        message: 'Malformed JSON request body'
      });
    }

    if (
      err.type === 'encoding.unsupported' ||
      err.status === 415 ||
      err.statusCode === 415
    ) {
      return res.status(415).json({
        error: 'UNSUPPORTED_MEDIA_TYPE',
        message: 'Unsupported request content encoding'
      });
    }

    if (err.code === '55P03' || err.code === '57014') {
      return res.status(503).json({
        error: 'DATABASE_TIMEOUT',
        message: 'Database lock or statement timeout; safe to retry with the same transaction_id'
      });
    }

    console.error('Unhandled error:', err);
    return res.status(500).json({
      error: 'INTERNAL_SERVER_ERROR',
      message: 'An unexpected error occurred'
    });
  });

  return app;
}

module.exports = {
  createApp
};
