import fs from 'node:fs/promises';
import path from 'node:path';
import type { PoolClient } from 'pg';
import { pool } from '../config/database';

// Deterministic 64-bit PostgreSQL advisory lock key for Relay migrations
const MIGRATION_ADVISORY_LOCK_ID = '726569617901';
const MIGRATION_FILENAME_REGEX = /^(\d{3,})_([a-z0-9]+(?:_[a-z0-9]+)*)\.sql$/;
const DEFAULT_MIGRATIONS_DIR = path.resolve(__dirname, '../../../database/migrations');

export interface MigrationFile {
  readonly version: number;
  readonly name: string;
  readonly filename: string;
  readonly fullPath: string;
  readonly sql: string;
}

export interface AppliedMigrationRecord {
  readonly version: number;
  readonly name: string;
  readonly appliedAt: Date;
}

export interface MigrationStatusEntry {
  readonly version: number;
  readonly name: string;
  readonly filename: string;
  readonly status: 'applied' | 'pending';
  readonly appliedAt: Date | null;
}

export interface MigrationStatusResult {
  readonly trackingTableExists: boolean;
  readonly entries: readonly MigrationStatusEntry[];
  readonly appliedCount: number;
  readonly pendingCount: number;
}

export interface MigrationRunResult {
  readonly executed: readonly MigrationFile[];
  readonly skippedCount: number;
  readonly totalDiscovered: number;
}

function sanitizeDbErrorMessage(err: unknown): string {
  if (err instanceof Error) {
    const maybeCode = (err as Error & { code?: unknown }).code;
    const pgCode = typeof maybeCode === 'string' ? ` (pg_code=${maybeCode})` : '';
    return `${err.message}${pgCode}`;
  }
  return 'Unknown database error';
}

export async function discoverMigrations(
  migrationsDir: string = DEFAULT_MIGRATIONS_DIR
): Promise<readonly MigrationFile[]> {
  let dirEntries;
  try {
    dirEntries = await fs.readdir(migrationsDir, { withFileTypes: true });
  } catch {
    throw new Error(`Unable to read migrations directory: ${migrationsDir}`);
  }

  const migrations: MigrationFile[] = [];
  const seenVersions = new Set<number>();

  for (const entry of dirEntries) {
    if (!entry.isFile()) {
      throw new Error(
        `Unexpected non-file entry in migrations directory: ${entry.name}`
      );
    }

    const match = MIGRATION_FILENAME_REGEX.exec(entry.name);
    if (!match) {
      throw new Error(
        `Malformed migration filename '${entry.name}'. Expected format: <NNN>_<snake_case_name>.sql`
      );
    }

    const versionStr = match[1];
    const migrationName = match[2];
    if (!versionStr || !migrationName) {
      throw new Error(`Malformed migration filename '${entry.name}'`);
    }

    const version = Number.parseInt(versionStr, 10);
    if (!Number.isSafeInteger(version) || version <= 0) {
      throw new Error(`Invalid migration version in filename '${entry.name}'`);
    }

    if (seenVersions.has(version)) {
      throw new Error(
        `Duplicate migration version ${version} detected in '${entry.name}'`
      );
    }
    seenVersions.add(version);

    const fullPath = path.join(migrationsDir, entry.name);
    const sql = await fs.readFile(fullPath, 'utf8');
    if (sql.trim().length === 0) {
      throw new Error(`Migration file '${entry.name}' is empty`);
    }

    migrations.push({
      version,
      name: migrationName,
      filename: entry.name,
      fullPath,
      sql,
    });
  }

  migrations.sort((a, b) => a.version - b.version);
  return migrations;
}

async function doesTrackingTableExist(client: PoolClient): Promise<boolean> {
  const res = await client.query<{ exists: boolean }>(
    "SELECT to_regclass('public.schema_migrations') IS NOT NULL AS exists"
  );
  return Boolean(res.rows[0]?.exists);
}

async function fetchAppliedMigrations(
  client: PoolClient
): Promise<readonly AppliedMigrationRecord[]> {
  const res = await client.query<{
    version: number;
    name: string;
    applied_at: Date;
  }>('SELECT version, name, applied_at FROM schema_migrations ORDER BY version ASC');

  return res.rows.map((row) => ({
    version: row.version,
    name: row.name,
    appliedAt: new Date(row.applied_at),
  }));
}

function validateAppliedConsistency(
  discovered: readonly MigrationFile[],
  applied: readonly AppliedMigrationRecord[]
): Map<number, AppliedMigrationRecord> {
  const discoveredByVersion = new Map<number, MigrationFile>();
  for (const m of discovered) {
    discoveredByVersion.set(m.version, m);
  }

  const appliedByVersion = new Map<number, AppliedMigrationRecord>();
  for (const record of applied) {
    const matchingFile = discoveredByVersion.get(record.version);
    if (!matchingFile) {
      throw new Error(
        `Database has applied migration version ${record.version} ('${record.name}') that is missing locally`
      );
    }
    if (matchingFile.name !== record.name) {
      throw new Error(
        `Migration conflict at version ${record.version}: database recorded '${record.name}', local file is '${matchingFile.name}'`
      );
    }
    appliedByVersion.set(record.version, record);
  }

  return appliedByVersion;
}

export async function getMigrationStatus(
  migrationsDir: string = DEFAULT_MIGRATIONS_DIR
): Promise<MigrationStatusResult> {
  const discovered = await discoverMigrations(migrationsDir);
  const client = await pool.connect();

  try {
    const trackingTableExists = await doesTrackingTableExist(client);
    const applied = trackingTableExists ? await fetchAppliedMigrations(client) : [];
    const appliedMap = validateAppliedConsistency(discovered, applied);

    const entries: MigrationStatusEntry[] = discovered.map((m) => {
      const record = appliedMap.get(m.version);
      return {
        version: m.version,
        name: m.name,
        filename: m.filename,
        status: record ? 'applied' : 'pending',
        appliedAt: record ? record.appliedAt : null,
      };
    });

    const appliedCount = entries.filter((e) => e.status === 'applied').length;
    return {
      trackingTableExists,
      entries,
      appliedCount,
      pendingCount: entries.length - appliedCount,
    };
  } finally {
    client.release();
  }
}

export async function runPendingMigrations(
  migrationsDir: string = DEFAULT_MIGRATIONS_DIR
): Promise<MigrationRunResult> {
  const discovered = await discoverMigrations(migrationsDir);
  const client = await pool.connect();

  let lockAcquired = false;
  let brokenConnection = false;

  try {
    await client.query('SELECT pg_advisory_lock($1::bigint)', [
      MIGRATION_ADVISORY_LOCK_ID,
    ]);
    lockAcquired = true;

    const trackingTableExists = await doesTrackingTableExist(client);
    const applied = trackingTableExists ? await fetchAppliedMigrations(client) : [];
    const appliedMap = validateAppliedConsistency(discovered, applied);

    const pending = discovered.filter((m) => !appliedMap.has(m.version));
    const executed: MigrationFile[] = [];

    for (const migration of pending) {
      try {
        await client.query('BEGIN');
        await client.query(migration.sql);
        await client.query(
          'INSERT INTO schema_migrations (version, name) VALUES ($1, $2)',
          [migration.version, migration.name]
        );
        await client.query('COMMIT');
        executed.push(migration);
      } catch (err) {
        try {
          await client.query('ROLLBACK');
        } catch {
          brokenConnection = true;
        }
        throw new Error(
          `Migration ${migration.filename} failed: ${sanitizeDbErrorMessage(err)}`
        );
      }
    }

    return {
      executed,
      skippedCount: discovered.length - executed.length,
      totalDiscovered: discovered.length,
    };
  } finally {
    if (lockAcquired && !brokenConnection) {
      try {
        await client.query('SELECT pg_advisory_unlock($1::bigint)', [
          MIGRATION_ADVISORY_LOCK_ID,
        ]);
      } catch {
        brokenConnection = true;
        console.error('[migrate] Warning: failed to explicitly release advisory lock');
      }
    }
    client.release(brokenConnection);
  }
}
