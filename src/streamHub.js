'use strict';

const config = require('./config');
const { parseDbSafeInt } = require('./validation');

const RELAY_ADVISORY_LOCK_KEY = 948271001;
const MAX_SSE_BUFFER_BYTES = 1024 * 1024;
const MAX_REPLAY_BUFFER_EVENTS = 5000;
const MAX_CONSECUTIVE_BACKPRESSURE_WRITES = 128;

class InventoryStreamHub {
  constructor(pool, options = {}) {
    this.pool = pool;
    this.pollIntervalMs = options.pollIntervalMs ?? config.relayPollIntervalMs;
    this.heartbeatIntervalMs =
      options.heartbeatIntervalMs ?? config.sseHeartbeatIntervalMs;
    this.subscribers = new Set();
    this.lastPublishedSeq = 0;
    this.relayTimer = null;
    this.heartbeatTimer = null;
    this.started = false;
    this.tickInFlight = null;
    this.retriggerRequested = false;
  }

  async start() {
    if (this.started) return;
    this.started = true;

    const maxRes = await this.pool.query(
      'SELECT COALESCE(MAX(stream_seq), 0) AS max_seq FROM outbox_events WHERE stream_seq IS NOT NULL'
    );
    this.lastPublishedSeq = parseDbSafeInt(maxRes.rows[0].max_seq, 'stream_seq');

    this.relayTimer = setInterval(() => {
      this.triggerRelay();
    }, this.pollIntervalMs);
    if (typeof this.relayTimer.unref === 'function') {
      this.relayTimer.unref();
    }

    this.heartbeatTimer = setInterval(() => {
      this.sendHeartbeats();
    }, this.heartbeatIntervalMs);
    if (typeof this.heartbeatTimer.unref === 'function') {
      this.heartbeatTimer.unref();
    }
  }

  async stop() {
    this.started = false;
    if (this.relayTimer) {
      clearInterval(this.relayTimer);
      this.relayTimer = null;
    }
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }

    if (this.tickInFlight) {
      try {
        await this.tickInFlight;
      } catch (_) {
        // Ignore errors during shutdown
      }
    }

    for (const sub of Array.from(this.subscribers)) {
      try {
        sub.res.end();
      } catch (_) {
        // Ignore already-closed responses
      }
      this.subscribers.delete(sub);
    }
  }

  triggerRelay() {
    if (!this.started) return Promise.resolve();
    if (this.tickInFlight) {
      this.retriggerRequested = true;
      return this.tickInFlight;
    }

    this.tickInFlight = this._runRelayAndBroadcastLoop().finally(() => {
      this.tickInFlight = null;
      if (this.retriggerRequested && this.started) {
        this.retriggerRequested = false;
        this.triggerRelay();
      }
    });

    return this.tickInFlight;
  }

  async _runRelayAndBroadcastLoop() {
    try {
      await this.assignStreamSequences();
      await this.broadcastCommittedEvents();
    } catch (err) {
      if (this.started) {
        console.error('Outbox relay/broadcast error:', err.message);
      }
    }
  }

  /**
   * Assign monotonic stream_seq numbers to committed pending outbox rows
   * under a PostgreSQL transaction-scoped advisory lock.
   */
  async assignStreamSequences() {
    const client = await this.pool.connect();
    let inTx = false;
    try {
      await client.query('BEGIN');
      inTx = true;
      await client.query('SELECT pg_advisory_xact_lock($1)', [
        RELAY_ADVISORY_LOCK_KEY
      ]);

      await client.query(`
        WITH next_base AS (
          SELECT COALESCE(MAX(stream_seq), 0) AS max_seq
          FROM outbox_events
          WHERE stream_seq IS NOT NULL
        ),
        pending AS (
          SELECT id, ROW_NUMBER() OVER (ORDER BY id ASC) AS rn
          FROM outbox_events
          WHERE stream_seq IS NULL
          ORDER BY id ASC
          LIMIT 500
        )
        UPDATE outbox_events o
        SET stream_seq = next_base.max_seq + pending.rn,
            dispatched_at = NOW()
        FROM pending, next_base
        WHERE o.id = pending.id
      `);

      await client.query('COMMIT');
      inTx = false;
    } catch (err) {
      if (inTx) {
        try {
          await client.query('ROLLBACK');
        } catch (_) {
          // Ignore rollback failure
        }
      }
      throw err;
    } finally {
      client.release();
    }
  }

  /**
   * Poll committed sequenced outbox rows in stream_seq order and emit to subscribers.
   */
  async broadcastCommittedEvents() {
    while (this.started) {
      const res = await this.pool.query(
        `SELECT stream_seq, transaction_id, event_type, payload, dispatched_at
         FROM outbox_events
         WHERE stream_seq > $1
         ORDER BY stream_seq ASC
         LIMIT 500`,
        [this.lastPublishedSeq]
      );

      if (res.rowCount === 0) {
        break;
      }

      for (const row of res.rows) {
        const seq = parseDbSafeInt(row.stream_seq, 'stream_seq');
        const formatted = this.formatSseEvent(row, seq);
        this.lastPublishedSeq = seq;
        for (const sub of this.subscribers) {
          if (seq > sub.lastSentSeq) {
            this.writeToSubscriber(sub, formatted, seq);
          }
        }
      }
    }
  }

  formatSseEvent(row, seq = parseDbSafeInt(row.stream_seq, 'stream_seq')) {
    const data = {
      stream_seq: seq,
      ...row.payload,
      dispatched_at: row.dispatched_at
        ? row.dispatched_at.toISOString()
        : null
    };
    return `id: ${seq}\nevent: ${row.event_type}\ndata: ${JSON.stringify(data)}\n\n`;
  }

  dropSubscriber(sub) {
    if (sub.closed) return;
    sub.closed = true;
    sub.buffer = [];
    this.subscribers.delete(sub);
    try {
      if (!sub.res.destroyed && !sub.res.writableEnded) {
        sub.res.destroy();
      }
    } catch (_) {
      // Ignore socket close error
    }
  }

  writeToSubscriber(sub, chunk, seq) {
    if (sub.closed || sub.res.writableEnded || sub.res.destroyed) {
      this.dropSubscriber(sub);
      return;
    }
    if (sub.replaying) {
      if (seq !== undefined) {
        if (sub.buffer.length >= MAX_REPLAY_BUFFER_EVENTS) {
          this.dropSubscriber(sub);
          return;
        }
        sub.buffer.push({ chunk, seq });
      }
      return;
    }
    if (sub.res.writableLength > MAX_SSE_BUFFER_BYTES) {
      this.dropSubscriber(sub);
      return;
    }
    try {
      const ok = sub.res.write(chunk);
      if (seq !== undefined) {
        sub.lastSentSeq = seq;
      }
      if (!ok) {
        sub.backpressureCount += 1;
        if (
          sub.backpressureCount > MAX_CONSECUTIVE_BACKPRESSURE_WRITES ||
          sub.res.writableLength > MAX_SSE_BUFFER_BYTES
        ) {
          this.dropSubscriber(sub);
        }
      } else {
        sub.backpressureCount = 0;
      }
    } catch (_) {
      this.dropSubscriber(sub);
    }
  }

  sendHeartbeats() {
    for (const sub of Array.from(this.subscribers)) {
      this.writeToSubscriber(sub, ': heartbeat\n\n');
    }
  }

  async subscribe(req, res, lastEventSeq = null) {
    res.status(200);
    res.setHeader('Content-Type', 'text/event-stream; charset=utf-8');
    res.setHeader('Cache-Control', 'no-cache, no-transform');
    res.setHeader('Connection', 'keep-alive');
    res.setHeader('X-Accel-Buffering', 'no');
    if (typeof res.flushHeaders === 'function') {
      res.flushHeaders();
    }

    const sub = {
      res,
      lastSentSeq: lastEventSeq ?? this.lastPublishedSeq,
      replaying: lastEventSeq !== null,
      buffer: [],
      backpressureCount: 0,
      closed: false
    };

    const cleanup = () => {
      sub.closed = true;
      sub.buffer = [];
      this.subscribers.delete(sub);
    };

    const onDrain = () => {
      sub.backpressureCount = 0;
    };

    req.on('close', cleanup);
    res.on('close', cleanup);
    res.on('drain', onDrain);

    res.write(': connected\n\n');

    // Subscribe immediately; if replaying, live events buffer until replay finishes so order is preserved.
    this.subscribers.add(sub);

    if (lastEventSeq !== null) {
      await this.assignStreamSequences();
      const replayRes = await this.pool.query(
        `SELECT stream_seq, transaction_id, event_type, payload, dispatched_at
         FROM outbox_events
         WHERE stream_seq > $1
         ORDER BY stream_seq ASC`,
        [lastEventSeq]
      );

      for (const row of replayRes.rows) {
        if (sub.closed) break;
        const seq = parseDbSafeInt(row.stream_seq, 'stream_seq');
        if (seq > sub.lastSentSeq) {
          if (sub.res.writableLength > MAX_SSE_BUFFER_BYTES) {
            this.dropSubscriber(sub);
            return;
          }
          try {
            const ok = sub.res.write(this.formatSseEvent(row, seq));
            sub.lastSentSeq = seq;
            if (!ok) {
              sub.backpressureCount += 1;
              if (sub.backpressureCount > MAX_CONSECUTIVE_BACKPRESSURE_WRITES) {
                this.dropSubscriber(sub);
                return;
              }
            }
          } catch (_) {
            cleanup();
            return;
          }
        }
      }

      if (!sub.closed) {
        sub.replaying = false;
        const buffered = sub.buffer;
        sub.buffer = [];
        for (const item of buffered) {
          if (item.seq > sub.lastSentSeq) {
            this.writeToSubscriber(sub, item.chunk, item.seq);
          }
        }
      }
    }
  }
}

module.exports = {
  InventoryStreamHub
};
