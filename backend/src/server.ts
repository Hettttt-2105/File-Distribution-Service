import type { Server } from 'node:http';
import { createApp } from './app';
import { checkDatabaseHealth, closeDatabasePool } from './config/database';
import { env } from './config/env';

const SHUTDOWN_TIMEOUT_MS = 10_000;

async function startServer(): Promise<void> {
  const app = createApp();

  const initialDbHealth = await checkDatabaseHealth();
  if (initialDbHealth.ok) {
    console.info(`[startup] PostgreSQL connection verified (${initialDbHealth.latencyMs}ms)`);
  } else {
    console.warn('[startup] PostgreSQL initial check failed; /health will report 503 until available');
  }

  const server: Server = app.listen(env.port, () => {
    console.info(
      `[startup] Relay backend listening on port ${env.port} (env=${env.nodeEnv})`
    );
  });
  server.requestTimeout = env.uploadTimeoutMs;

  let shuttingDown = false;

  const shutdown = async (signal: NodeJS.Signals | 'FATAL_ERROR'): Promise<void> => {
    if (shuttingDown) {
      return;
    }
    shuttingDown = true;

    console.info(`[shutdown] Received ${signal}. Closing HTTP server and database pool...`);

    const forceExitTimer = setTimeout(() => {
      console.error('[shutdown] Graceful shutdown timed out; forcing exit');
      process.exit(1);
    }, SHUTDOWN_TIMEOUT_MS);
    forceExitTimer.unref();

    try {
      await new Promise<void>((resolve, reject) => {
        server.close((err) => {
          if (err) {
            reject(err);
            return;
          }
          resolve();
        });
      });

      await closeDatabasePool();
      clearTimeout(forceExitTimer);
      console.info('[shutdown] HTTP server and PostgreSQL pool closed cleanly');
      process.exit(signal === 'FATAL_ERROR' ? 1 : 0);
    } catch {
      clearTimeout(forceExitTimer);
      console.error('[shutdown] Error during graceful shutdown');
      process.exit(1);
    }
  };

  process.on('SIGINT', () => {
    void shutdown('SIGINT');
  });

  process.on('SIGTERM', () => {
    void shutdown('SIGTERM');
  });

  process.on('unhandledRejection', (reason: unknown) => {
    console.error('[fatal] Unhandled promise rejection detected', reason);
    void shutdown('FATAL_ERROR');
  });

  process.on('uncaughtException', (error: Error) => {
    console.error('[fatal] Uncaught exception detected', error);
    void shutdown('FATAL_ERROR');
  });
}

void startServer().catch((error: unknown) => {
  console.error('[startup] Fatal error starting Relay backend', error);
  process.exit(1);
});
