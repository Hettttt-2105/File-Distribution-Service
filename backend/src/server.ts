import type { Server } from 'node:http';
import { createApp } from './app';
import { checkDatabaseHealth, closeDatabasePool } from './config/database';
import { env } from './config/env';
import path from 'node:path';
import { PostgresCleanupRepository } from './modules/cleanup/cleanup.repository';
import { CleanupWorker } from './modules/cleanup/cleanup.worker';
import { EngineSupervisor } from './engine/engine-supervisor';
import { PostgresTransferRepository } from './modules/transfers/transfer.repository';
import { TransferService } from './modules/transfers/transfer.service';
import { EngineUploadService } from './modules/transfers/engine-upload.service';
import { EnginePublicationService } from './modules/transfers/engine-publication.service';
import { LocalStorageAdapter as TransferStorageAdapter } from './storage/local-storage.adapter';

const SHUTDOWN_TIMEOUT_MS = 10_000;
const MAX_HTTP_CONNECTIONS = 256;

async function startServer(): Promise<void> {
  const engineSupervisor = new EngineSupervisor({
    enabled: env.relayEngineEnabled,
    executable: env.relayEngineExecutable,
    storageRoot: env.relayEngineStorageRoot,
    maxConcurrentUploads: env.engineMaxConcurrentUploads,
  });
  if (env.relayEngineEnabled) {
    const engineReady = await engineSupervisor.start();
    console.info(`[startup] Relay Engine ${engineReady ? 'authenticated and ready' : 'unavailable; retrying with backoff'}`);
  }
  const transferRepository = new PostgresTransferRepository();
  const applicationStorage = new TransferStorageAdapter(path.resolve(process.cwd(), env.storageRoot));
  const enginePublication = new EnginePublicationService(transferRepository, applicationStorage);
  const app = createApp({ health: {
    checkDatabaseHealth,
    environment: env.nodeEnv,
    engineStatus: () => engineSupervisor.status === 'up' ? 'up' : engineSupervisor.status === 'disabled' ? 'disabled' : 'down',
  }, transfers: {
    service: new TransferService(transferRepository, applicationStorage, { maxUploadBytes: env.maxUploadBytes }),
    maxUploadBytes: env.maxUploadBytes,
    maxEngineUploadBytes: env.maxEngineUploadBytes,
    uploadTimeoutMs: env.uploadTimeoutMs,
    engineUpload: { enabled: env.engineUploadsEnabled,
      service: new EngineUploadService(transferRepository, env.maxEngineUploadBytes),
      publication: enginePublication,
      supervisor: engineSupervisor },
  } });
  const cleanupWorker = new CleanupWorker(
    new PostgresCleanupRepository(),
    applicationStorage,
    {
      intervalMs: env.cleanupIntervalMs,
      incompleteUploadTimeoutMs: env.incompleteUploadTimeoutMs,
      engine: engineSupervisor,
      publication: enginePublication,
    }
  );

  const initialDbHealth = await checkDatabaseHealth();
  if (initialDbHealth.ok) {
    console.info(`[startup] PostgreSQL connection verified (${initialDbHealth.latencyMs}ms)`);
  } else {
    console.warn('[startup] PostgreSQL initial check failed; /health will report 503 until available');
  }

  cleanupWorker.start();
  await cleanupWorker.runOnce();

  const server: Server = app.listen(env.port, () => {
    console.info(
      `[startup] Relay backend listening on port ${env.port} (env=${env.nodeEnv})`
    );
  });
  server.requestTimeout = env.uploadTimeoutMs;
  server.maxConnections = MAX_HTTP_CONNECTIONS;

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
      await cleanupWorker.stop();
      await new Promise<void>((resolve, reject) => {
        server.close((err) => {
          if (err) {
            reject(err);
            return;
          }
          resolve();
        });
      });

      await engineSupervisor.stop();
      await closeDatabasePool();
      clearTimeout(forceExitTimer);
      console.info('[shutdown] HTTP server, engine supervisor, and PostgreSQL pool closed cleanly');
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
