'use strict';

const http = require('node:http');
const config = require('./config');
const { pool, runMigrations } = require('./db');
const { InventoryStreamHub } = require('./streamHub');
const { createApp } = require('./app');

async function startServer() {
  await runMigrations(pool);

  const streamHub = new InventoryStreamHub(pool);
  await streamHub.start();

  const app = createApp({ pool, streamHub });
  const server = http.createServer(app);

  await new Promise((resolve) => {
    server.listen(config.port, () => {
      console.log(
        `Warehouse Material Flow Engine listening on port ${config.port}`
      );
      resolve();
    });
  });

  let shuttingDown = false;
  async function shutdown(signal) {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`Received ${signal}; shutting down gracefully...`);

    await streamHub.stop();
    if (typeof server.closeIdleConnections === 'function') {
      server.closeIdleConnections();
    }
    await new Promise((resolve) => server.close(resolve));
    await pool.end();
    process.exit(0);
  }

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));

  return { server, app, streamHub, pool };
}

if (require.main === module) {
  startServer().catch((err) => {
    console.error('Failed to start server:', err);
    process.exit(1);
  });
}

module.exports = {
  startServer
};
