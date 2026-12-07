import { Pool, type PoolConfig } from 'pg';
import { env } from './env';

function buildPoolConfig(): PoolConfig {
  const parsedUrl = new URL(env.databaseUrl);
  const sslMode = parsedUrl.searchParams.get('sslmode');
  const isNeonHost = parsedUrl.hostname.endsWith('.neon.tech');

  const config: PoolConfig = {
    connectionString: env.databaseUrl,
    max: 10,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 10_000,
  };

  if (!sslMode && isNeonHost) {
    config.ssl = { rejectUnauthorized: true };
  }

  return config;
}

export const pool = new Pool(buildPoolConfig());

pool.on('error', () => {
  console.error('[database] Unexpected error on idle PostgreSQL client');
});

export interface DatabaseHealthResult {
  readonly ok: boolean;
  readonly latencyMs: number;
}

export async function checkDatabaseHealth(): Promise<DatabaseHealthResult> {
  const start = Date.now();
  try {
    await pool.query('SELECT 1');
    return {
      ok: true,
      latencyMs: Date.now() - start,
    };
  } catch {
    return {
      ok: false,
      latencyMs: Date.now() - start,
    };
  }
}

let isPoolClosed = false;

export async function closeDatabasePool(): Promise<void> {
  if (isPoolClosed) {
    return;
  }
  isPoolClosed = true;
  await pool.end();
}
