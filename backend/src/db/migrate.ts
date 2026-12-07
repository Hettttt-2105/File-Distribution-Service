import { closeDatabasePool } from '../config/database';
import { getMigrationStatus, runPendingMigrations } from './migration-runner';

type MigrateCommand = 'up' | 'status';

function parseCommand(args: readonly string[]): MigrateCommand {
  const raw = args[0]?.trim().toLowerCase() ?? 'up';
  if (raw === 'up' || raw === 'apply') {
    return 'up';
  }
  if (raw === 'status') {
    return 'status';
  }
  throw new Error(`Unknown migration command '${raw}'. Supported commands: up, status`);
}

function formatError(err: unknown): string {
  if (err instanceof Error) {
    return err.message;
  }
  return 'Unknown migration error';
}

async function main(): Promise<void> {
  const command = parseCommand(process.argv.slice(2));

  if (command === 'status') {
    const status = await getMigrationStatus();
    console.info(
      `[migrate] schema_migrations table: ${status.trackingTableExists ? 'present' : 'not created yet'}`
    );
    console.info(
      `[migrate] Summary: ${status.appliedCount} applied, ${status.pendingCount} pending (${status.entries.length} total)`
    );

    for (const entry of status.entries) {
      const appliedInfo = entry.appliedAt ? ` (applied at ${entry.appliedAt.toISOString()})` : '';
      console.info(
        `  - [${entry.status.toUpperCase()}] ${entry.filename} (version=${entry.version})${appliedInfo}`
      );
    }
    return;
  }

  console.info('[migrate] Checking and applying pending PostgreSQL migrations...');
  const result = await runPendingMigrations();

  if (result.executed.length === 0) {
    console.info(
      `[migrate] Database is up to date (${result.totalDiscovered} migration(s) already applied).`
    );
    return;
  }

  for (const migration of result.executed) {
    console.info(`[migrate] Applied ${migration.filename} (version=${migration.version})`);
  }
  console.info(
    `[migrate] Complete: ${result.executed.length} applied, ${result.skippedCount} skipped.`
  );
}

void main()
  .catch((err: unknown) => {
    console.error(`[migrate] Error: ${formatError(err)}`);
    process.exitCode = 1;
  })
  .finally(async () => {
    try {
      await closeDatabasePool();
    } catch {
      console.error('[migrate] Warning: failed to close PostgreSQL pool cleanly');
      process.exitCode = 1;
    }
  });
