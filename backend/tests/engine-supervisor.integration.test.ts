import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import { EngineSupervisor } from '../src/engine/engine-supervisor';

const candidate = process.env.RELAY_ENGINE_EXECUTABLE ?? path.resolve(process.cwd(), '../relay-engine/build/relay-engine.exe');
const executableExists = await fs.access(candidate).then(() => true, () => false);
const supervisors: EngineSupervisor[] = [];
const temporaryDirectories: string[] = [];

afterEach(async () => {
  await Promise.all(supervisors.splice(0).map((supervisor) => supervisor.stop()));
  await Promise.all(temporaryDirectories.splice(0).map((directory) => fs.rm(directory, { recursive: true, force: true })));
});

describe('authenticated C++ engine process lifecycle', () => {
  const integration = executableExists || process.env.RELAY_ENGINE_EXECUTABLE ? it : it.skip;
  integration('authenticates the real child, enforces storage ownership, and releases it on graceful shutdown', async () => {
    if (!executableExists) throw new Error(`RELAY_ENGINE_EXECUTABLE does not exist: ${candidate}`);
    const base = await fs.mkdtemp(path.join(os.tmpdir(), 'relay-engine-supervisor-'));
    temporaryDirectories.push(base);
    const sharedRoot = path.join(base, 'shared');
    const separateRoot = path.join(base, 'separate');
    const first = new EngineSupervisor({ enabled: true, executable: candidate, storageRoot: sharedRoot });
    supervisors.push(first);
    expect(await first.start()).toBe(true);
    expect(first.status).toBe('up');
    const missingStatus = await first.getTransferStatus('123e4567-e89b-12d3-a456-426614174099');
    expect(missingStatus).toEqual({ transferId: '123e4567-e89b-12d3-a456-426614174099', state: 'NOT_FOUND' });
    expect(first.status).toBe('up');
    await expect(fs.stat(path.join(sharedRoot, '.relay-engine.lock'))).resolves.toBeDefined();

    const duplicate = new EngineSupervisor({ enabled: true, executable: candidate, storageRoot: sharedRoot });
    supervisors.push(duplicate);
    expect(await duplicate.start()).toBe(false);
    expect(duplicate.status).toBe('down');
    // A failed start schedules supervised retries. Stop this intentional contender so it cannot
    // race the later restart for ownership of the shared storage root.
    await duplicate.stop();
    expect(duplicate.status).toBe('down');

    const independent = new EngineSupervisor({ enabled: true, executable: candidate, storageRoot: separateRoot });
    supervisors.push(independent);
    expect(await independent.start()).toBe(true);
    await independent.stop();

    await first.stop();
    expect(first.status).toBe('down');
    await expect(fs.stat(path.join(sharedRoot, '.relay-engine.lock'))).resolves.toBeDefined();

    const restarted = new EngineSupervisor({ enabled: true, executable: candidate, storageRoot: sharedRoot });
    supervisors.push(restarted);
    expect(await restarted.start()).toBe(true);
    await restarted.stop();
    expect(restarted.status).toBe('down');
    await fs.rm(base, { recursive: true, force: true });
    temporaryDirectories.splice(temporaryDirectories.indexOf(base), 1);
  }, 30_000);
});
