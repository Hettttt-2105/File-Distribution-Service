import { describe, expect, it } from 'vitest';
import { discoverMigrations } from '../src/db/migration-runner';

describe('engine-backed transfer lifecycle migration', () => {
  it('registers ENGINE_READY as a private transfer and file state without changing READY constraints', async () => {
    const migrations = await discoverMigrations();
    const migration = migrations.find((entry) => entry.version === 5);
    expect(migration?.filename).toBe('005_engine_ready_transfers.sql');
    expect(migration?.sql).toContain("'ENGINE_READY'");
    expect(migration?.sql).toContain("CHECK (status IN ('UPLOADING', 'VERIFYING', 'ENGINE_READY', 'READY', 'FAILED'))");
    expect(migration?.sql).toContain("CHECK (status IN ('PENDING', 'VERIFYING', 'ENGINE_READY', 'COMPLETED', 'FAILED'))");
    expect(migration?.sql).not.toMatch(/DROP\s+TABLE|DELETE\s+FROM/i);
  });

  it('adds private EXPORTING states and retained engine-release metadata', async () => {
    const migrations = await discoverMigrations();
    const migration = migrations.find((entry) => entry.version === 6);
    expect(migration?.filename).toBe('006_engine_export_publication.sql');
    expect(migration?.sql).toContain("'EXPORTING'");
    expect(migration?.sql).toContain('engine_release_pending BOOLEAN NOT NULL DEFAULT false');
    expect(migration?.sql).not.toMatch(/DROP\s+TABLE|DELETE\s+FROM/i);
  });
});
