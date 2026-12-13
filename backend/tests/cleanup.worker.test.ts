import { createHash, randomUUID } from 'node:crypto';
import { mkdir, mkdtemp, readFile, readdir, rm, utimes, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Readable } from 'node:stream';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { CleanupWorker } from '../src/modules/cleanup/cleanup.worker';
import { EnginePublicationService } from '../src/modules/transfers/engine-publication.service';
import type { EngineUploadLease } from '../src/engine/engine-supervisor';
import { PostgresCleanupRepository } from '../src/modules/cleanup/cleanup.repository';
import type {
  CleanupLockResult,
  CleanupRepository,
  CleanupSession,
  CleanupStorageRecord,
  RecoveredTransfer,
} from '../src/modules/cleanup/cleanup.repository';
import { LocalStorageAdapter } from '../src/storage/local-storage.adapter';
import { parseEnvironment } from '../src/config/env';

const roots: string[] = [];
const old = (milliseconds = 2 * 60 * 60 * 1000) => new Date(Date.now() - milliseconds);
const recent = () => new Date();

class MemoryCleanupRepository implements CleanupRepository, CleanupSession {
  readonly records = new Map<string, CleanupStorageRecord>();
  readonly removed = new Set<string>();
  lockBusy = false;
  failDatabase = false;
  failDeleteExpired = false;
  recoverCalls = 0;

  async withCleanupLock<T>(operation: (session: CleanupSession) => Promise<T>): Promise<CleanupLockResult<T>> {
    if (this.lockBusy) return { acquired: false };
    this.lockBusy = true;
    try { return { acquired: true, value: await operation(this) }; }
    finally { this.lockBusy = false; }
  }

  async recoverStaleTransfers(cutoff: Date): Promise<readonly RecoveredTransfer[]> {
    this.recoverCalls += 1;
    this.throwIfDatabaseFailed();
    const recovered: RecoveredTransfer[] = [];
    for (const [id, record] of this.records) {
      if ((record.transferStatus === 'UPLOADING' || record.transferStatus === 'VERIFYING') && record.transferUpdatedAt < cutoff) {
        this.records.set(id, { ...record, transferStatus: 'FAILED', fileStatus: 'FAILED' });
        recovered.push({ transferId: id, storageKeys: record.storageKey ? [record.storageKey] : [] });
      }
    }
    return recovered;
  }

  async listExpiredTransfers(limit: number): Promise<readonly string[]> {
    this.throwIfDatabaseFailed();
    return [...this.records.values()]
      .filter((row) => ['READY', 'ENGINE_READY', 'EXPORTING'].includes(row.transferStatus) && row.expiresAt !== null && row.expiresAt <= new Date())
      .slice(0, limit).map((row) => row.transferId);
  }

  async getExpiredStorageKeys(id: string): Promise<readonly string[]> {
    this.throwIfDatabaseFailed();
    const row = this.records.get(id);
    return row?.storageKey ? [row.storageKey] : [];
  }

  async getExpiredCleanupRecord(id: string) {
    this.throwIfDatabaseFailed();
    const row = this.records.get(id);
    return row ? { transferId: id, fileId: row.fileId, storageKey: row.storageKey,
      engineReleasePending: row.engineReleasePending || ['ENGINE_READY', 'EXPORTING'].includes(row.transferStatus) } : null;
  }

  async deleteExpiredTransfer(id: string): Promise<boolean> {
    this.throwIfDatabaseFailed();
    if (this.failDeleteExpired) throw new Error('simulated expired-row delete failure');
    const row = this.records.get(id);
    if (!row || !['READY', 'ENGINE_READY', 'EXPORTING'].includes(row.transferStatus) || !row.expiresAt || row.expiresAt > new Date() || row.engineReleasePending) return false;
    this.records.delete(id);
    this.removed.add(id);
    return true;
  }

  async listStorageRecords(): Promise<readonly CleanupStorageRecord[]> {
    this.throwIfDatabaseFailed();
    return [...this.records.values()].map((row) => ({ ...row,
      engineReleasePending: row.engineReleasePending || ['ENGINE_READY', 'EXPORTING'].includes(row.transferStatus) }));
  }

  async markReadyTransferUnavailable(id: string, fileId: string | null): Promise<boolean> {
    this.throwIfDatabaseFailed();
    const row = this.records.get(id);
    if (!row || row.transferStatus !== 'READY' || (row.expiresAt && row.expiresAt <= new Date())) return false;
    if (fileId && fileId !== row.fileId) return false;
    this.records.set(id, { ...row, transferStatus: 'FAILED', fileStatus: row.fileStatus ? 'FAILED' : null });
    return true;
  }

  async markRecoveredEnginePublicationReady(record: CleanupStorageRecord): Promise<boolean> {
    this.throwIfDatabaseFailed();
    const row = this.records.get(record.transferId);
    if (!row || !['ENGINE_READY', 'EXPORTING'].includes(row.transferStatus) || row.fileId !== record.fileId ||
        row.storageKey !== record.storageKey || row.sizeBytes !== record.sizeBytes || row.sha256 !== record.sha256 ||
        row.expiresAt && row.expiresAt <= new Date()) return false;
    this.records.set(record.transferId, { ...row, transferStatus: 'READY', fileStatus: 'COMPLETED' });
    return true;
  }

  async beginEnginePublicationRecovery(record: CleanupStorageRecord): Promise<boolean> {
    this.throwIfDatabaseFailed();
    const row = this.records.get(record.transferId);
    if (!row || row.transferStatus !== 'READY' || row.fileStatus !== 'COMPLETED' ||
        row.fileId !== record.fileId || row.storageKey !== record.storageKey || row.sizeBytes !== record.sizeBytes ||
        row.sha256 !== record.sha256 || !row.engineReleasePending || row.expiresAt && row.expiresAt <= new Date()) return false;
    this.records.set(record.transferId, { ...row, transferStatus: 'EXPORTING', fileStatus: 'EXPORTING' });
    return true;
  }

  async clearEngineReleasePending(id: string, fileId: string): Promise<void> {
    this.throwIfDatabaseFailed();
    const row = this.records.get(id);
    if (!row || row.fileId !== fileId) throw new Error('release metadata not found');
    this.records.set(id, { ...row, engineReleasePending: false });
  }

  async markEngineReleasePending(id: string, fileId: string): Promise<void> {
    this.throwIfDatabaseFailed();
    const row = this.records.get(id);
    if (!row || row.fileId !== fileId) throw new Error('release metadata not found');
    this.records.set(id, { ...row, engineReleasePending: true });
  }

  private throwIfDatabaseFailed(): void {
    if (this.failDatabase) throw new Error('simulated database outage');
  }
}

async function makeContext(options: { engine?: ConstructorParameters<typeof CleanupWorker>[2]['engine']; publication?: ConstructorParameters<typeof CleanupWorker>[2]['publication'] } = {}): Promise<{ root: string; storage: LocalStorageAdapter; repository: MemoryCleanupRepository; worker: CleanupWorker }> {
  const root = await mkdtemp(path.join(os.tmpdir(), 'relay-cleanup-test-'));
  roots.push(root);
  const storage = new LocalStorageAdapter(root);
  const repository = new MemoryCleanupRepository();
  const worker = new CleanupWorker(repository, storage, { intervalMs: 60_000, incompleteUploadTimeoutMs: 60_000, ...options });
  return { root, storage, repository, worker };
}

function makeEngine(state: string, payload = Buffer.from('cleanup payload')) {
  const order: string[] = [];
  const lease = {
    status: vi.fn(async (transferId: string) => ({ transferId, state })),
    releaseFinalized: vi.fn(async () => { order.push('engine-release'); return true; }),
    export: vi.fn(async (transferId: string, fileId: string, metadata: (value: { transferId: string; fileId: string; sizeBytes: bigint; chunkSize: number; sha256: string }) => Promise<void>, chunk: (value: Buffer) => Promise<void>) => {
      await metadata({ transferId, fileId, sizeBytes: BigInt(payload.length), chunkSize: Math.max(1, payload.length),
        sha256: createHash('sha256').update(payload).digest('hex') });
      await chunk(payload);
    }),
    release: vi.fn(),
  } as unknown as EngineUploadLease;
  const engine = { acquireUploadLease: vi.fn(() => lease) };
  return { engine, lease, order };
}

async function store(storage: LocalStorageAdapter, key = randomUUID(), bytes = 'cleanup payload'): Promise<string> {
  await storage.writeAndVerify(Readable.from([Buffer.from(bytes)]), {
    storageKey: key,
    maxBytes: 1000,
    onWritten: async () => undefined,
  });
  return key;
}

function addRecord(
  repository: MemoryCleanupRepository,
  key: string | null,
  status: string,
  updatedAt = recent(),
  expiresAt: Date | null = null,
  fileStatus: string | null = status === 'READY' ? 'COMPLETED' : 'PENDING',
  sizeBytes: number | null = 15
): string {
  const transferId = randomUUID();
  repository.records.set(transferId, {
    transferId,
    transferStatus: status,
    transferUpdatedAt: updatedAt,
    expiresAt,
    fileId: key ? randomUUID() : null,
    fileStatus,
    storageKey: key,
    sizeBytes: key ? sizeBytes : null,
    sha256: key ? createHash('sha256').update('cleanup payload').digest('hex') : null,
    originalName: key ? 'cleanup.bin' : null,
    mimeType: key ? 'application/octet-stream' : null,
    engineReleasePending: status === 'ENGINE_READY' || status === 'EXPORTING',
  });
  return transferId;
}

beforeEach(() => {
  vi.spyOn(console, 'info').mockImplementation(() => undefined);
  vi.spyOn(console, 'error').mockImplementation(() => undefined);
});

afterEach(async () => {
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
  vi.restoreAllMocks();
});

describe('cleanup and recovery worker', () => {
  it('protects the reserved application storage key for an ENGINE_READY private engine artifact', async () => {
    const { root, storage, repository, worker } = await makeContext();
    const key = await store(storage);
    const id = addRecord(repository, key, 'ENGINE_READY', old(), null, 'ENGINE_READY');
    const summary = await worker.runOnce();
    expect(repository.records.get(id)?.transferStatus).toBe('ENGINE_READY');
    expect(summary.failed).toBe(0);
    await expect(readdir(path.join(root, 'final'))).resolves.toContain(key);
  });

  it('protects an EXPORTING file key for ambiguous publication reconciliation', async () => {
    const { root, worker, repository, storage } = await makeContext();
    const key = await store(storage);
    const id = addRecord(repository, key, 'EXPORTING', old(), null, 'EXPORTING');
    await worker.runOnce();
    expect(repository.records.get(id)?.transferStatus).toBe('EXPORTING');
    await expect(readdir(path.join(root, 'final'))).resolves.toContain(key);
  });

  it('reconciles a valid application file left behind by an interrupted EXPORTING database transition', async () => {
    const { root, storage, repository } = await makeContext();
    const key = await store(storage);
    const id = addRecord(repository, key, 'EXPORTING', recent(), new Date(Date.now() + 60_000), 'EXPORTING');
    const { engine, lease } = makeEngine('NOT_FOUND');
    const worker = new CleanupWorker(repository, storage, { intervalMs: 60_000, incompleteUploadTimeoutMs: 60_000,
      engine, publication: { exportArtifact: vi.fn() } });

    const summary = await worker.runOnce();

    expect(repository.records.get(id)).toMatchObject({ transferStatus: 'READY', fileStatus: 'COMPLETED', engineReleasePending: false });
    expect(await storage.verifyFile(key, 15, createHash('sha256').update('cleanup payload').digest('hex'))).toBe('available');
    expect(lease.releaseFinalized).not.toHaveBeenCalled();
    expect(summary.recovered).toBe(1);
    expect(root).toBeTruthy();
  });

  it('re-exports a finalized ENGINE_READY artifact and only marks it READY after verification', async () => {
    const { storage, repository } = await makeContext();
    const key = randomUUID();
    const id = addRecord(repository, key, 'ENGINE_READY', recent(), new Date(Date.now() + 60_000), 'ENGINE_READY');
    const payload = Buffer.from('recovered engine bytes');
    const row = repository.records.get(id)!;
    repository.records.set(id, { ...row, sizeBytes: payload.length,
      sha256: createHash('sha256').update(payload).digest('hex') });
    const { engine, lease } = makeEngine('FINALIZED', payload);
    const publication = new EnginePublicationService({} as never, storage);
    const worker = new CleanupWorker(repository, storage, { intervalMs: 60_000, incompleteUploadTimeoutMs: 60_000,
      engine, publication });

    await worker.runOnce();

    expect(repository.records.get(id)).toMatchObject({ transferStatus: 'READY', fileStatus: 'COMPLETED', engineReleasePending: false });
    expect(lease.export).toHaveBeenCalledOnce();
    expect(lease.releaseFinalized).toHaveBeenCalledOnce();
    expect(await storage.verifyFile(key, payload.length, createHash('sha256').update(payload).digest('hex'))).toBe('available');
  });

  it('repairs a tampered READY application file from the retained finalized engine artifact before releasing it', async () => {
    const { root, storage, repository } = await makeContext();
    const key = randomUUID();
    await store(storage, key, 'tampered content');
    const id = addRecord(repository, key, 'READY', recent(), new Date(Date.now() + 60_000), 'COMPLETED');
    repository.records.set(id, { ...repository.records.get(id)!, engineReleasePending: true });
    const { engine, lease } = makeEngine('FINALIZED');
    const publication = new EnginePublicationService({} as never, storage);
    const worker = new CleanupWorker(repository, storage, { intervalMs: 60_000, incompleteUploadTimeoutMs: 60_000,
      engine, publication });

    const summary = await worker.runOnce();

    expect(repository.records.get(id)).toMatchObject({ transferStatus: 'READY', fileStatus: 'COMPLETED', engineReleasePending: false });
    await expect(readFile(path.join(root, 'final', key), 'utf8')).resolves.toBe('cleanup payload');
    expect(lease.export).toHaveBeenCalledOnce();
    expect(lease.releaseFinalized).toHaveBeenCalledOnce();
    expect(summary.recovered).toBe(1);
  });

  it('keeps private recovery metadata unchanged when both engine and verified app copy are missing', async () => {
    const { storage, repository } = await makeContext();
    const key = randomUUID();
    const id = addRecord(repository, key, 'EXPORTING', recent(), new Date(Date.now() + 60_000), 'EXPORTING');
    const { engine } = makeEngine('NOT_FOUND');
    const worker = new CleanupWorker(repository, storage, { intervalMs: 60_000, incompleteUploadTimeoutMs: 60_000,
      engine, publication: { exportArtifact: vi.fn() } });

    const summary = await worker.runOnce();

    expect(repository.records.get(id)?.transferStatus).toBe('EXPORTING');
    expect(repository.records.get(id)?.engineReleasePending).toBe(true);
    expect(summary.failed).toBeGreaterThan(0);
  });

  it('does not delete an expired published copy when the engine is unavailable', async () => {
    const { root, storage, repository } = await makeContext();
    const key = await store(storage);
    const id = addRecord(repository, key, 'READY', recent(), old(1_000), 'COMPLETED');
    const row = repository.records.get(id)!;
    repository.records.set(id, { ...row, engineReleasePending: true });
    const engine = { acquireUploadLease: vi.fn(() => { throw new Error('engine unavailable'); }) };
    const summary = await new CleanupWorker(repository, storage, { intervalMs: 60_000, incompleteUploadTimeoutMs: 60_000, engine }).runOnce();
    expect(repository.records.has(id)).toBe(true);
    await expect(readFile(path.join(root, 'final', key))).resolves.toBeTruthy();
    expect(summary.skipped).toBeGreaterThan(0);
  });

  it('does not release an expired engine artifact when application-file deletion fails', async () => {
    const { root, storage, repository } = await makeContext();
    const key = await store(storage);
    const id = addRecord(repository, key, 'READY', recent(), old(1_000), 'COMPLETED');
    const row = repository.records.get(id)!;
    repository.records.set(id, { ...row, engineReleasePending: true });
    const { engine, lease } = makeEngine('FINALIZED');
    vi.spyOn(storage, 'delete').mockRejectedValue(new Error('simulated filesystem failure'));
    const summary = await new CleanupWorker(repository, storage, { intervalMs: 60_000, incompleteUploadTimeoutMs: 60_000, engine }).runOnce();
    expect(lease.releaseFinalized).not.toHaveBeenCalled();
    expect(repository.records.has(id)).toBe(true);
    await expect(readFile(path.join(root, 'final', key))).resolves.toBeTruthy();
    expect(summary.failed).toBeGreaterThan(0);
  });

  it('removes an expired engine-only transfer after authenticated idempotent release', async () => {
    const { repository, storage } = await makeContext();
    const id = addRecord(repository, randomUUID(), 'ENGINE_READY', old(), old(), 'ENGINE_READY');
    repository.records.set(id, { ...repository.records.get(id)!, engineReleasePending: false });
    const { engine, lease } = makeEngine('FINALIZED');
    const summary = await new CleanupWorker(repository, storage, { intervalMs: 60_000, incompleteUploadTimeoutMs: 60_000, engine }).runOnce();
    expect(lease.releaseFinalized).toHaveBeenCalledOnce();
    expect(repository.records.has(id)).toBe(false);
    expect(summary.deleted).toBeGreaterThan(0);
  });

  it('keeps expired metadata after database deletion failure and removes it on a later idempotent pass', async () => {
    const { root, storage, repository } = await makeContext();
    const key = await store(storage);
    const id = addRecord(repository, key, 'READY', recent(), old(1_000), 'COMPLETED');
    repository.records.set(id, { ...repository.records.get(id)!, engineReleasePending: true });
    const { engine, lease } = makeEngine('FINALIZED');
    const worker = new CleanupWorker(repository, storage, { intervalMs: 60_000, incompleteUploadTimeoutMs: 60_000, engine });
    repository.failDeleteExpired = true;

    expect((await worker.runOnce()).failed).toBeGreaterThan(0);
    expect(repository.records.get(id)?.engineReleasePending).toBe(false);
    await expect(readdir(path.join(root, 'final'))).resolves.toEqual([]);
    expect(lease.releaseFinalized).toHaveBeenCalledOnce();

    repository.failDeleteExpired = false;
    (lease.status as ReturnType<typeof vi.fn>).mockResolvedValue({ transferId: id, state: 'NOT_FOUND' });
    expect((await worker.runOnce()).deleted).toBeGreaterThan(0);
    expect(repository.records.has(id)).toBe(false);
  });

  it('continues expired cleanup for unrelated transfers after one engine status request fails', async () => {
    const { root, storage, repository } = await makeContext();
    const firstKey = await store(storage);
    const secondKey = await store(storage);
    const firstId = addRecord(repository, firstKey, 'READY', recent(), old(1_000), 'COMPLETED');
    const secondId = addRecord(repository, secondKey, 'READY', recent(), old(1_000), 'COMPLETED');
    repository.records.set(firstId, { ...repository.records.get(firstId)!, engineReleasePending: true });
    repository.records.set(secondId, { ...repository.records.get(secondId)!, engineReleasePending: true });
    const { engine, lease } = makeEngine('FINALIZED');
    (lease.status as ReturnType<typeof vi.fn>).mockImplementation(async (transferId: string) => {
      if (transferId === firstId) throw new Error('temporary engine connection failure');
      return { transferId, state: 'FINALIZED' };
    });
    const summary = await new CleanupWorker(repository, storage, { intervalMs: 60_000, incompleteUploadTimeoutMs: 60_000, engine }).runOnce();
    expect(repository.records.has(firstId)).toBe(true);
    expect(repository.records.has(secondId)).toBe(false);
    expect(summary.failed).toBeGreaterThan(0);
    await expect(readdir(path.join(root, 'final'))).resolves.toEqual([firstKey]);
  });

  it.skipIf(process.platform === 'win32')('does not follow a symlink while deleting a storage artifact', async () => {
    const { root, storage } = await makeContext();
    const outside = path.join(root, 'outside');
    const key = randomUUID();
    await writeFile(outside, 'preserve outside target');
    await (await import('node:fs/promises')).symlink(outside, path.join(root, 'final', key));
    await expect(storage.delete(key)).rejects.toThrow();
    await expect(readFile(outside, 'utf8')).resolves.toBe('preserve outside target');
  });

  it('does not reconcile an EXPORTING row while another operation holds engine admission', async () => {
    const { root, storage, repository } = await makeContext();
    const key = await store(storage);
    const id = addRecord(repository, key, 'EXPORTING', old(), new Date(Date.now() + 60_000), 'EXPORTING');
    const engine = { acquireUploadLease: vi.fn(() => { throw new Error('engine operation in progress'); }) };
    const publication = { exportArtifact: vi.fn() };
    const summary = await new CleanupWorker(repository, storage, { intervalMs: 60_000, incompleteUploadTimeoutMs: 60_000,
      engine, publication }).runOnce();
    expect(repository.records.get(id)?.transferStatus).toBe('EXPORTING');
    expect(publication.exportArtifact).not.toHaveBeenCalled();
    await expect(readFile(path.join(root, 'final', key))).resolves.toBeTruthy();
    expect(summary.failed).toBe(0);
  });

  it('deletes expired published storage before release and retains metadata when release fails, then retries idempotently', async () => {
    const { root, storage, repository } = await makeContext();
    const key = await store(storage);
    const id = addRecord(repository, key, 'READY', recent(), old(1_000), 'COMPLETED');
    const row = repository.records.get(id)!;
    repository.records.set(id, { ...row, engineReleasePending: true });
    const { engine, lease, order } = makeEngine('FINALIZED');
    const originalDelete = storage.delete.bind(storage);
    vi.spyOn(storage, 'delete').mockImplementation(async (storageKey) => {
      order.push('application-delete');
      await originalDelete(storageKey);
    });
    lease.releaseFinalized = vi.fn(async () => { order.push('engine-release'); throw new Error('engine unavailable'); });
    const worker = new CleanupWorker(repository, storage, { intervalMs: 60_000, incompleteUploadTimeoutMs: 60_000, engine });

    const first = await worker.runOnce();
    expect(first.failed).toBeGreaterThan(0);
    expect(repository.records.has(id)).toBe(true);
    expect(order.indexOf('application-delete')).toBeLessThan(order.indexOf('engine-release'));
    await expect(readdir(path.join(root, 'final'))).resolves.toEqual([]);

    (lease.status as ReturnType<typeof vi.fn>).mockResolvedValue({ transferId: id, state: 'NOT_FOUND' });
    const second = await worker.runOnce();
    expect(second.deleted).toBeGreaterThan(0);
    expect(repository.records.has(id)).toBe(false);
  });

  it.each(['UPLOADING', 'VERIFYING'])('recovers stale %s rows before removing their storage files', async (status) => {
    const { root, storage, repository, worker } = await makeContext();
    const key = await store(storage);
    const id = addRecord(repository, key, status, old());
    const summary = await worker.runOnce();
    expect(repository.records.get(id)?.transferStatus).toBe('FAILED');
    await expect(readdir(path.join(root, 'final'))).resolves.toEqual([]);
    expect(summary.recovered).toBeGreaterThanOrEqual(1);
  });

  it('does not remove a recent active upload, even when its artifact timestamp is old', async () => {
    const { root, storage, repository, worker } = await makeContext();
    const key = await store(storage);
    const id = addRecord(repository, key, 'UPLOADING', recent());
    const file = path.join(root, 'final', key);
    const past = old();
    await utimes(file, past, past);
    await worker.runOnce();
    expect(repository.records.get(id)?.transferStatus).toBe('UPLOADING');
    await expect(readFile(file)).resolves.toBeTruthy();
  });

  it('marks a READY transfer with a missing file failed without crashing', async () => {
    const { repository, worker } = await makeContext();
    const id = addRecord(repository, randomUUID(), 'READY', recent(), new Date(Date.now() + 60_000));
    const summary = await worker.runOnce();
    expect(repository.records.get(id)?.transferStatus).toBe('FAILED');
    expect(summary.recovered).toBe(1);
  });

  it('removes old orphan temporary and final files but leaves recent orphans for a later pass', async () => {
    const { root, storage, worker } = await makeContext();
    const tmp = randomUUID();
    const final = randomUUID();
    const recentKey = randomUUID();
    await mkdir(path.join(root, 'tmp'), { recursive: true });
    await mkdir(path.join(root, 'final'), { recursive: true });
    await writeFile(path.join(root, 'tmp', `${tmp}.part`), 'stale temp');
    await writeFile(path.join(root, 'final', final), 'stale final');
    await writeFile(path.join(root, 'tmp', `${recentKey}.part`), 'new temp');
    const past = old();
    await utimes(path.join(root, 'tmp', `${tmp}.part`), past, past);
    await utimes(path.join(root, 'final', final), past, past);
    await worker.runOnce();
    await expect(readdir(path.join(root, 'tmp'))).resolves.toEqual([`${recentKey}.part`]);
    await expect(readdir(path.join(root, 'final'))).resolves.toEqual([]);
    expect(await storage.listArtifacts()).toMatchObject({ ignoredEntries: 0 });
  });

  it('deletes an expired transfer only after its files and metadata are consistently removed', async () => {
    const { root, storage, repository, worker } = await makeContext();
    const key = await store(storage);
    const id = addRecord(repository, key, 'READY', recent(), old(1_000), 'COMPLETED');
    const summary = await worker.runOnce();
    expect(repository.records.has(id)).toBe(false);
    expect(repository.removed.has(id)).toBe(true);
    await expect(readdir(path.join(root, 'final'))).resolves.toEqual([]);
    expect(summary.deleted).toBeGreaterThanOrEqual(2);
  });

  it('preserves non-expired READY transfers and their files', async () => {
    const { root, storage, repository, worker } = await makeContext();
    const key = await store(storage);
    const id = addRecord(repository, key, 'READY', recent(), new Date(Date.now() + 60_000), 'COMPLETED');
    await worker.runOnce();
    expect(repository.records.get(id)?.transferStatus).toBe('READY');
    await expect(readFile(path.join(root, 'final', key))).resolves.toBeTruthy();
  });

  it('is idempotent across repeated runs', async () => {
    const { root, storage, repository, worker } = await makeContext();
    const orphan = randomUUID();
    await mkdir(path.join(root, 'final'), { recursive: true });
    const orphanPath = path.join(root, 'final', orphan);
    await writeFile(orphanPath, 'orphan');
    const past = old();
    await utimes(orphanPath, past, past);
    const first = await worker.runOnce();
    const second = await worker.runOnce();
    expect(first.deleted).toBeGreaterThanOrEqual(1);
    expect(second.failed).toBe(0);
    expect(repository.recoverCalls).toBe(2);
    await expect(readdir(path.join(root, 'final'))).resolves.toEqual([]);
  });

  it('leaves files intact when database state cannot be read', async () => {
    const { root, storage, repository, worker } = await makeContext();
    const orphan = randomUUID();
    await store(storage, orphan);
    const orphanPath = path.join(root, 'final', orphan);
    const past = old();
    await utimes(orphanPath, past, past);
    repository.failDatabase = true;
    const summary = await worker.runOnce();
    await expect(readFile(orphanPath)).resolves.toBeTruthy();
    expect(summary.failed).toBe(1);
  });

  it('retains failed deletions for retry', async () => {
    const { root, storage, repository, worker } = await makeContext();
    const key = await store(storage);
    addRecord(repository, key, 'FAILED', old(), null, 'FAILED');
    vi.spyOn(storage, 'delete').mockRejectedValue(new Error('simulated EACCES'));
    const summary = await worker.runOnce();
    expect(summary.failed).toBeGreaterThan(0);
    await expect(readFile(path.join(root, 'final', key))).resolves.toBeTruthy();
  });

  it('rejects traversal keys without touching files outside the Relay root', async () => {
    const { root, storage, repository, worker } = await makeContext();
    const outside = path.join(path.dirname(root), `${path.basename(root)}-outside`);
    await writeFile(outside, 'keep');
    addRecord(repository, '../outside', 'FAILED', old(), null, 'FAILED');
    const summary = await worker.runOnce();
    await expect(readFile(outside, 'utf8')).resolves.toBe('keep');
    expect(summary.failed).toBeGreaterThan(0);
    await rm(outside, { force: true });
    expect(storage).toBeDefined();
  });

  it('skips work while another instance holds the advisory-lock boundary', async () => {
    const { root, storage, repository, worker } = await makeContext();
    repository.lockBusy = true;
    const summary = await worker.runOnce();
    expect(summary.skipped).toBe(1);
    expect(summary.deleted).toBe(0);
    expect(root).toBeTruthy();
  });

  it('shares one in-process run instead of overlapping scheduled work', async () => {
    const { repository, worker } = await makeContext();
    let finish!: () => void;
    const gate = new Promise<void>((resolve) => { finish = resolve; });
    const original = repository.recoverStaleTransfers.bind(repository);
    vi.spyOn(repository, 'recoverStaleTransfers').mockImplementation(async (cutoff) => {
      await gate;
      return original(cutoff);
    });
    const first = worker.runOnce();
    const second = worker.runOnce();
    expect(first).toBe(second);
    finish();
    await first;
    expect(repository.recoverCalls).toBe(1);
  });

  it('uses a PostgreSQL advisory lock and releases it when a pass completes', async () => {
    const client = {
      query: vi.fn()
        .mockResolvedValueOnce({ rows: [{ locked: true }] })
        .mockResolvedValueOnce({ rows: [{ pg_advisory_unlock: true }] }),
      release: vi.fn(),
    };
    const database = { connect: vi.fn().mockResolvedValue(client) };
    const repository = new PostgresCleanupRepository(database as never);
    const result = await repository.withCleanupLock(async () => 'completed');
    expect(result).toEqual({ acquired: true, value: 'completed' });
    expect(client.query).toHaveBeenCalledTimes(2);
    expect(String(client.query.mock.calls[0]?.[0])).toContain('pg_try_advisory_lock');
    expect(String(client.query.mock.calls[1]?.[0])).toContain('pg_advisory_unlock');
    expect(client.release).toHaveBeenCalledWith(false);
  });

  it('validates the cleanup timeout is longer than the upload request timeout', () => {
    const base = { DATABASE_URL: 'postgresql://user:pass@localhost:5432/relay' };
    expect(parseEnvironment(base).incompleteUploadTimeoutMs).toBe(86_400_000);
    expect(() => parseEnvironment({
      ...base,
      UPLOAD_TIMEOUT_MS: '60000',
      INCOMPLETE_UPLOAD_TIMEOUT_MS: '60000',
    })).toThrow('must be longer than UPLOAD_TIMEOUT_MS');
  });
});
