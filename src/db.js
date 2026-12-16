'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { Pool } = require('pg');
const config = require('./config');

function createPool(databaseUrl = config.databaseUrl, max = config.pgPoolMax) {
  const createdPool = new Pool({
    connectionString: databaseUrl,
    max,
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 5000,
    lock_timeout: config.pgLockTimeoutMs,
    statement_timeout: config.pgStatementTimeoutMs
  });
  createdPool.on('error', (err) => {
    console.error('Unexpected PostgreSQL pool error on idle client:', err.message);
  });
  return createdPool;
}

const pool = createPool();

/**
 * Apply all SQL files in migrations/ in lexicographical order inside transactions.
 */
async function runMigrations(targetPool = pool) {
  const migrationsDir = path.resolve(__dirname, '..', 'migrations');
  const files = fs
    .readdirSync(migrationsDir)
    .filter((file) => file.endsWith('.sql'))
    .sort();

  const client = await targetPool.connect();
  try {
    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        filename TEXT PRIMARY KEY,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
    `);

    for (const file of files) {
      const existing = await client.query(
        'SELECT 1 FROM schema_migrations WHERE filename = $1',
        [file]
      );
      if (existing.rowCount > 0) {
        continue;
      }

      const sql = fs.readFileSync(path.join(migrationsDir, file), 'utf8');
      await client.query('BEGIN');
      try {
        await client.query(sql);
        await client.query(
          'INSERT INTO schema_migrations (filename) VALUES ($1)',
          [file]
        );
        await client.query('COMMIT');
      } catch (err) {
        await client.query('ROLLBACK');
        throw err;
      }
    }
  } finally {
    client.release();
  }
}

module.exports = {
  pool,
  createPool,
  runMigrations
};
