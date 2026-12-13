import { createHash } from 'node:crypto';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import request from 'supertest';
import { afterEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app';
import { EngineSupervisor } from '../src/engine/engine-supervisor';
import { EngineUploadService } from '../src/modules/transfers/engine-upload.service';
import type { CompletedTransfer, CompletedTransferInput, PendingTransferInput, TransferRepository } from '../src/modules/transfers/transfer.repository';
import { TransferService } from '../src/modules/transfers/transfer.service';
import { LocalStorageAdapter } from '../src/storage/local-storage.adapter';

const executable = process.env.RELAY_ENGINE_EXECUTABLE ?? path.resolve(process.cwd(), '../relay-engine/build/relay-engine.exe');
const hasExecutable = await fs.access(executable).then(() => true, () => false);
const roots: string[] = [];
const supervisors: EngineSupervisor[] = [];
const stoppedSupervisors = new WeakSet<EngineSupervisor>();

async function stopSupervisor(supervisor: EngineSupervisor): Promise<void> {
  if (stoppedSupervisors.has(supervisor)) return;
  await supervisor.stop();
  stoppedSupervisors.add(supervisor);
}

class IntegrationRepository implements TransferRepository {
  readonly rows = new Map<string, { file: PendingTransferInput; status: string; size: number; sha256?: string }>();
  async createPending(input: PendingTransferInput): Promise<void> { this.rows.set(input.transferId, { file: input, status: 'UPLOADING', size: 0 }); }
  async touchActive(): Promise<void> {}
  async markVerifying(id: string, _file: string, size: number): Promise<void> { const row = this.rows.get(id); if (row) { row.status = 'VERIFYING'; row.size = size; } }
  async markCompleted(_input: CompletedTransferInput): Promise<CompletedTransfer> { throw new Error('Node storage completion is not used by engine upload tests'); }
  async markEngineReady(input: CompletedTransferInput): Promise<void> { const row = this.rows.get(input.transferId); if (row) { row.status = 'ENGINE_READY'; row.size = input.sizeBytes; row.sha256 = input.sha256; } }
  async markFailed(id: string): Promise<void> { const row = this.rows.get(id); if (row) row.status = 'FAILED'; }
}

afterEach(async () => {
  const shutdownResults = await Promise.allSettled(supervisors.splice(0).map(stopSupervisor));
  const removalResults = await Promise.allSettled(roots.splice(0).map((root) => fs.rm(root, { recursive: true, force: true })));
  const failures = [...shutdownResults, ...removalResults]
    .filter((result): result is PromiseRejectedResult => result.status === 'rejected')
    .map((result) => result.reason);
  if (failures.length) throw new AggregateError(failures, 'engine integration test cleanup failed');
});

describe('real C++ engine-backed upload', () => {
  const integration = hasExecutable || process.env.RELAY_ENGINE_EXECUTABLE ? it : it.skip;
  integration('streams chunks to private staging, confirms whole-file hash, and keeps DB state non-public', async () => {
    if (!hasExecutable) throw new Error(`RELAY_ENGINE_EXECUTABLE does not exist: ${executable}`);
    const base = await fs.mkdtemp(path.join(os.tmpdir(), 'relay-engine-upload-'));
    roots.push(base);
    const engineRoot = path.join(base, 'engine');
    const nodeRoot = path.join(base, 'application-storage');
    const supervisor = new EngineSupervisor({ enabled: true, executable, storageRoot: engineRoot });
    supervisors.push(supervisor);
    expect(await supervisor.start()).toBe(true);
    const repository = new IntegrationRepository();
    const app = createApp({ transfers: {
      service: new TransferService(repository, new LocalStorageAdapter(nodeRoot), { maxUploadBytes: 2_000_000 }),
      maxUploadBytes: 2_000_000,
      engineUpload: { enabled: true, supervisor, service: new EngineUploadService(repository, 2_000_000) },
    } });
    const bytes = Buffer.alloc(700_001);
    for (let index = 0; index < bytes.length; index++) bytes[index] = (index * 17) & 0xff;
    const digest = createHash('sha256').update(bytes).digest('hex');
    const response = await request(app).post('/api/transfers/upload/engine')
      .set('X-File-Size', String(bytes.length)).set('X-File-SHA256', digest)
      .attach('file', bytes, 'engine-payload.bin').expect(202);
    const result = response.body.data as { transferId: string; fileId: string; state: string; published: boolean; sizeBytes: number; sha256: string };
    expect(result).toMatchObject({ state: 'ENGINE_READY', published: false, sizeBytes: bytes.length, sha256: digest });
    expect(JSON.stringify(response.body)).not.toContain(engineRoot);
    expect([...repository.rows.values()][0]?.status).toBe('ENGINE_READY');
    const finalStatus = await supervisor.getTransferStatus(result.transferId);
    expect(finalStatus).toMatchObject({ state: 'FINALIZED', acceptedChunks: 2n, expectedFileSize: BigInt(bytes.length),
      chunkSize: 512 * 1024, totalChunks: 2n });
    if (finalStatus.state !== 'NOT_FOUND') expect(finalStatus.lastActivityUnixMs).toBeGreaterThan(0n);
    await stopSupervisor(supervisor);
    expect(supervisor.status).toBe('down');
    const staged = await fs.readFile(path.join(engineRoot, 'staging', result.transferId, `${result.fileId}.part`));
    expect(staged.equals(bytes)).toBe(true);
    await expect(fs.readdir(path.join(nodeRoot, 'final'))).rejects.toMatchObject({ code: 'ENOENT' });
  }, 30_000);

  integration('aborts a digest-mismatched upload and never persists ENGINE_READY', async () => {
    if (!hasExecutable) throw new Error(`RELAY_ENGINE_EXECUTABLE does not exist: ${executable}`);
    const base = await fs.mkdtemp(path.join(os.tmpdir(), 'relay-engine-upload-failure-'));
    roots.push(base);
    const supervisor = new EngineSupervisor({ enabled: true, executable, storageRoot: path.join(base, 'engine') });
    supervisors.push(supervisor);
    expect(await supervisor.start()).toBe(true);
    const repository = new IntegrationRepository();
    const app = createApp({ transfers: {
      service: new TransferService(repository, new LocalStorageAdapter(path.join(base, 'app')), { maxUploadBytes: 1024 }),
      maxUploadBytes: 1024,
      engineUpload: { enabled: true, supervisor, service: new EngineUploadService(repository, 1024) },
    } });
    const bytes = Buffer.from('mismatch');
    const response = await request(app).post('/api/transfers/upload/engine')
      .set('X-File-Size', String(bytes.length)).set('X-File-SHA256', '0'.repeat(64))
      .attach('file', bytes, 'mismatch.txt').expect(422);
    expect(response.body.errors[0].code).toBe('UPLOAD_DIGEST_MISMATCH');
    const row = [...repository.rows.values()][0];
    expect(row?.status).toBe('FAILED');
    expect(await supervisor.getTransferStatus(row!.file.transferId)).toEqual({ transferId: row!.file.transferId, state: 'NOT_FOUND' });
  }, 30_000);
});
