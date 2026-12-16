'use strict';

const { pool, runMigrations } = require('./db');

async function main() {
  try {
    await runMigrations(pool);
    console.log('Migrations applied successfully.');
  } finally {
    await pool.end();
  }
}

main().catch((err) => {
  console.error('Migration failed:', err);
  process.exitCode = 1;
});
