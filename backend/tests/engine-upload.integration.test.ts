import { createHash, randomBytes, randomUUID } from 'node:crypto';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import request from 'supertest';
import { afterEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app';
import { EngineSupervisor } from '../src/engine/engine-supervisor';
import { EngineUploadService } from '../src/modules/transfers/engine-upload.service';
import { EnginePublicationService } from '../src/modules/transfers/engine-publication.service';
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
  async createPending(input: PendingTransferInput): Promise<void> {
    if (this.rows.has(input.transferId)) throw new Error('duplicate transfer');
    this.rows.set(input.transferId, { file: input, status: 'UPLOADING', size: input.sizeBytes ?? 0, sha256: input.sha256 });
  }
  async getResumableUpload(transferId: string, fileId: string, tokenHash: string) {
    const row = this.rows.get(transferId);
    if (!row || row.file.fileId !== fileId || row.file.managementTokenHash !== tokenHash ||
        !['UPLOADING', 'VERIFYING', 'ENGINE_READY', 'EXPORTING', 'READY'].includes(row.status) || !row.sha256 || row.size <= 0) return null;
    return { transferId, fileId, originalName: row.file.originalName, storageKey: row.file.storageKey,
      mimeType: row.file.mimeType, sizeBytes: row.size, sha256: row.sha256, transferStatus: row.status,
      fileStatus: row.status === 'UPLOADING' ? 'PENDING' : row.status, expiresAt: new Date(Date.now() + 86_400_000).toISOString(),
      createdAt: new Date().toISOString() };
  }
  async touchActive(): Promise<void> {}
  async markVerifying(id: string, _file: string, size: number): Promise<void> { const row = this.rows.get(id); if (row) { row.status = 'VERIFYING'; row.size = size; } }
  async markCompleted(_input: CompletedTransferInput): Promise<CompletedTransfer> { throw new Error('Node storage completion is not used by engine upload tests'); }
  async markEngineReady(input: CompletedTransferInput): Promise<void> { const row = this.rows.get(input.transferId); if (row) { row.status = 'ENGINE_READY'; row.size = input.sizeBytes; row.sha256 = input.sha256; } }
  async beginEnginePublication(id: string, fileId: string) {
    const row = this.rows.get(id); if (!row || row.file.fileId !== fileId || row.status !== 'ENGINE_READY') throw new Error('not ENGINE_READY');
    row.status = 'EXPORTING';
    return { ...row.file, sizeBytes: row.size, sha256: row.sha256! };
  }
  async revertEnginePublication(id: string): Promise<void> { const row = this.rows.get(id); if (row) row.status = 'ENGINE_READY'; }
  async markEnginePublished(input: CompletedTransferInput): Promise<CompletedTransfer> {
    const row = this.rows.get(input.transferId); if (row) row.status = 'READY';
    return { transferId: input.transferId, fileId: input.fileId, storageKey: input.storageKey,
      originalName: input.originalName, mimeType: input.mimeType, sizeBytes: input.sizeBytes, sha256: input.sha256,
      createdAt: new Date().toISOString(), expiresAt: new Date(Date.now() + 86_400_000).toISOString() };
  }
  async markEngineReleased(): Promise<void> {}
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
    const appStorage = new LocalStorageAdapter(nodeRoot);
    const app = createApp({ transfers: {
      service: new TransferService(repository, appStorage, { maxUploadBytes: 700_001 }),
      maxUploadBytes: 700_001,
      engineUpload: { enabled: true, supervisor, service: new EngineUploadService(repository, 700_001),
        publication: new EnginePublicationService(repository, appStorage) },
    } });
    const bytes = Buffer.alloc(700_001);
    for (let index = 0; index < bytes.length; index++) bytes[index] = (index * 17) & 0xff;
    const digest = createHash('sha256').update(bytes).digest('hex');
    const response = await request(app).post('/api/transfers/upload/engine')
      .set('X-File-Size', String(bytes.length)).set('X-File-SHA256', digest)
      .attach('file', bytes, 'engine-payload.bin').expect(201);
    const result = response.body.data as { transferId: string; fileId: string; state: string; published: boolean; sizeBytes: number; sha256: string };
    expect(result).toMatchObject({ state: 'READY', published: true, sizeBytes: bytes.length, sha256: digest });
    expect(JSON.stringify(response.body)).not.toContain(engineRoot);
    expect([...repository.rows.values()][0]?.status).toBe('READY');
    expect(await supervisor.getTransferStatus(result.transferId)).toEqual({ transferId: result.transferId, state: 'NOT_FOUND' });
    const storageKey = [...repository.rows.values()][0]!.file.storageKey;
    const finalFiles = await fs.readdir(path.join(nodeRoot, 'final'));
    expect(finalFiles).toEqual([storageKey]);
    expect((await fs.readFile(path.join(nodeRoot, 'final', storageKey))).equals(bytes)).toBe(true);
    await stopSupervisor(supervisor);
    expect(supervisor.status).toBe('down');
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
      engineUpload: { enabled: true, supervisor, service: new EngineUploadService(repository, 1024),
        publication: new EnginePublicationService(repository, new LocalStorageAdapter(path.join(base, 'app'))) },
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

  integration('resumes durable chunk prefixes and admits two independent uploads concurrently', async () => {
    if (!hasExecutable) throw new Error(`RELAY_ENGINE_EXECUTABLE does not exist: ${executable}`);
    const base = await fs.mkdtemp(path.join(os.tmpdir(), 'relay-engine-resumable-'));
    roots.push(base);
    const supervisor = new EngineSupervisor({ enabled: true, executable, storageRoot: path.join(base, 'engine'), maxConcurrentUploads: 2 });
    supervisors.push(supervisor);
    expect(await supervisor.start()).toBe(true);
    const repository = new IntegrationRepository();
    const appStorage = new LocalStorageAdapter(path.join(base, 'app'));
    const app = createApp({ transfers: {
      service: new TransferService(repository, appStorage, { maxUploadBytes: 1_000_000 }), maxUploadBytes: 1_000_000,
      engineUpload: { enabled: true, supervisor, service: new EngineUploadService(repository, 1_000_000),
        publication: new EnginePublicationService(repository, appStorage) },
    } });
    const uploadOne = async (text: string) => {
      const bytes = Buffer.from(text); const transferId = randomUUID(); const fileId = randomUUID();
      const managementToken = randomBytes(32).toString('base64url');
      const sha256 = createHash('sha256').update(bytes).digest('hex');
      const metadata = { transferId, fileId, managementToken, originalName: `${text}.txt`, mimeType: 'text/plain',
        sizeBytes: bytes.length, sha256 };
      await request(app).post('/api/transfers/upload/engine/resumable').send(metadata).expect(201);
      const auth = { Authorization: `Bearer ${managementToken}` };
      const before = await request(app).get(`/api/transfers/upload/engine/${transferId}/${fileId}/status`).set(auth).expect(200);
      expect(before.body.data.acceptedChunks).toBe(0);
      const chunkHash = createHash('sha256').update(bytes).digest('hex');
      const sendChunk = () => request(app).put(`/api/transfers/upload/engine/${transferId}/${fileId}/chunks/0`)
        .set(auth).set('X-Chunk-SHA256', chunkHash).set('Content-Type', 'application/octet-stream')
        .set('Content-Length', String(bytes.length)).send(bytes);
      const firstAck = await sendChunk(); expect(firstAck.status, JSON.stringify(firstAck.body)).toBe(200);
      expect(firstAck.body.data.acceptedChunks).toBe(1);
      // A browser reload repeats initiation with its saved capability. The engine ACKs the existing RECEIVING state.
      await request(app).post('/api/transfers/upload/engine/resumable').send(metadata).expect(201);
      // Repeating a chunk after losing its ACK is an idempotent retry.
      expect((await sendChunk()).body.data.acceptedChunks).toBe(1);
      const ready = await request(app).post(`/api/transfers/upload/engine/${transferId}/${fileId}/finalize`).set(auth).expect(201);
      expect(ready.body.data).toMatchObject({ transferId, fileId, state: 'READY', published: true, sizeBytes: bytes.length, sha256 });
      const after = await request(app).get(`/api/transfers/upload/engine/${transferId}/${fileId}/status`).set(auth).expect(200);
      expect(after.body.data.state).toBe('READY');
      const row = repository.rows.get(transferId)!;
      expect((await fs.readFile(path.join(base, 'app', 'final', row.file.storageKey))).equals(bytes)).toBe(true);
    };
    await Promise.all([uploadOne('first independent transfer'), uploadOne('second independent transfer')]);

    const transferId = randomUUID(); const fileId = randomUUID();
    const managementToken = randomBytes(32).toString('base64url');
    const auth = { Authorization: `Bearer ${managementToken}` };
    const pending = Buffer.from('status while upload capacity is occupied');
    await request(app).post('/api/transfers/upload/engine/resumable').send({ transferId, fileId, managementToken,
      originalName: 'status-capacity.txt', mimeType: 'text/plain', sizeBytes: pending.length,
      sha256: createHash('sha256').update(pending).digest('hex') }).expect(201);
    const occupiedSlots = [supervisor.acquireUploadLease(), supervisor.acquireUploadLease()];
    try {
      const status = await request(app).get(`/api/transfers/upload/engine/${transferId}/${fileId}/status`).set(auth).expect(200);
      expect(status.body.data).toMatchObject({ state: 'CREATED', acceptedChunks: 0, totalChunks: 1 });
    } finally { for (const slot of occupiedSlots) slot.release(); }
    await request(app).delete(`/api/transfers/upload/engine/${transferId}/${fileId}`).set(auth).expect(200);
  }, 45_000);

  integration('recovers acknowledged resumable chunks after an engine process restart', async () => {
    if (!hasExecutable) throw new Error(`RELAY_ENGINE_EXECUTABLE does not exist: ${executable}`);
    const base = await fs.mkdtemp(path.join(os.tmpdir(), 'relay-engine-restart-resume-'));
    roots.push(base);
    const engineRoot = path.join(base, 'engine');
    const appStorage = new LocalStorageAdapter(path.join(base, 'app'));
    const repository = new IntegrationRepository();
    const uploadService = new EngineUploadService(repository, 1_000_000);
    const createTestApp = (supervisor: EngineSupervisor) => createApp({ transfers: {
      service: new TransferService(repository, appStorage, { maxUploadBytes: 1_000_000 }), maxUploadBytes: 1_000_000,
      engineUpload: { enabled: true, supervisor, service: uploadService,
        publication: new EnginePublicationService(repository, appStorage) },
    } });

    const firstSupervisor = new EngineSupervisor({ enabled: true, executable, storageRoot: engineRoot, maxConcurrentUploads: 2 });
    supervisors.push(firstSupervisor);
    expect(await firstSupervisor.start()).toBe(true);
    const firstApp = createTestApp(firstSupervisor);
    const bytes = Buffer.alloc(512 * 1024 + 91);
    for (let offset = 0; offset < bytes.length; offset++) bytes[offset] = (offset * 29 + 7) & 0xff;
    const sha256 = createHash('sha256').update(bytes).digest('hex');
    const transferId = randomUUID(); const fileId = randomUUID();
    const managementToken = randomBytes(32).toString('base64url');
    const auth = { Authorization: `Bearer ${managementToken}` };
    await request(firstApp).post('/api/transfers/upload/engine/resumable').send({ transferId, fileId, managementToken,
      originalName: 'restart-resume.bin', mimeType: 'application/octet-stream', sizeBytes: bytes.length, sha256 }).expect(201);
    const firstChunk = bytes.subarray(0, 512 * 1024);
    await request(firstApp).put(`/api/transfers/upload/engine/${transferId}/${fileId}/chunks/0`).set(auth)
      .set('X-Chunk-SHA256', createHash('sha256').update(firstChunk).digest('hex'))
      .set('Content-Type', 'application/octet-stream').set('Content-Length', String(firstChunk.length)).send(firstChunk).expect(200);

    await stopSupervisor(firstSupervisor);
    expect(firstSupervisor.status).toBe('down');

    const restarted = new EngineSupervisor({ enabled: true, executable, storageRoot: engineRoot, maxConcurrentUploads: 2 });
    supervisors.push(restarted);
    expect(await restarted.start()).toBe(true);
    const restartedApp = createTestApp(restarted);
    const recovered = await request(restartedApp).get(`/api/transfers/upload/engine/${transferId}/${fileId}/status`)
      .set(auth).expect(200);
    expect(recovered.body.data).toMatchObject({ state: 'RECEIVING', acceptedChunks: 1, totalChunks: 2 });

    const lastChunk = bytes.subarray(512 * 1024);
    await request(restartedApp).put(`/api/transfers/upload/engine/${transferId}/${fileId}/chunks/1`).set(auth)
      .set('X-Chunk-SHA256', createHash('sha256').update(lastChunk).digest('hex'))
      .set('Content-Type', 'application/octet-stream').set('Content-Length', String(lastChunk.length)).send(lastChunk).expect(200);
    const completed = await request(restartedApp).post(`/api/transfers/upload/engine/${transferId}/${fileId}/finalize`)
      .set(auth).expect(201);
    expect(completed.body.data).toMatchObject({ state: 'READY', published: true, sizeBytes: bytes.length, sha256 });
    const record = repository.rows.get(transferId)!;
    await expect(fs.readFile(path.join(base, 'app', 'final', record.file.storageKey))).resolves.toEqual(bytes);
  }, 45_000);
});
