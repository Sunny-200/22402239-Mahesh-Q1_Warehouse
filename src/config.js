'use strict';

const fs = require('node:fs');
const path = require('node:path');

/**
 * Load simple KEY=VALUE entries from .env if present without overriding existing env vars.
 */
function loadDotEnv() {
  const envPath = path.resolve(process.cwd(), '.env');
  if (!fs.existsSync(envPath)) {
    return;
  }
  const lines = fs.readFileSync(envPath, 'utf8').split(/\r?\n/);
  for (const rawLine of lines) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) continue;
    const eqIndex = line.indexOf('=');
    if (eqIndex <= 0) continue;
    const key = line.slice(0, eqIndex).trim();
    let value = line.slice(eqIndex + 1).trim();
    if (
      (value.startsWith('"') && value.endsWith('"')) ||
      (value.startsWith("'") && value.endsWith("'"))
    ) {
      value = value.slice(1, -1);
    }
    if (process.env[key] === undefined) {
      process.env[key] = value;
    }
  }
}

loadDotEnv();

function parsePositiveInt(raw, fallback) {
  if (raw === undefined || raw === '') return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : fallback;
}

const config = {
  port: parsePositiveInt(process.env.PORT, 3000),
  databaseUrl:
    process.env.DATABASE_URL ||
    'postgres://warehouse:warehouse@127.0.0.1:5432/warehouse_engine',
  pgPoolMax: parsePositiveInt(process.env.PGPOOL_MAX, 30),
  pgLockTimeoutMs: parsePositiveInt(process.env.PG_LOCK_TIMEOUT_MS, 5000),
  pgStatementTimeoutMs: parsePositiveInt(
    process.env.PG_STATEMENT_TIMEOUT_MS,
    10000
  ),
  relayPollIntervalMs: parsePositiveInt(process.env.RELAY_POLL_INTERVAL_MS, 25),
  sseHeartbeatIntervalMs: parsePositiveInt(
    process.env.SSE_HEARTBEAT_INTERVAL_MS,
    15000
  )
};

module.exports = config;
