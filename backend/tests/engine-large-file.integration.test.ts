import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { Readable } from 'node:stream';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import request from 'supertest';
import { afterEach, describe, expect, it } from 'vitest';
import { createApp } from '../src/app';
import { EngineSupervisor } from '../src/engine/engine-supervisor';
import { MAX_ENGINE_UPLOAD_BYTES } from '../src/config/env';
import { EngineUploadService } from '../src/modules/transfers/engine-upload.service';
import { EnginePublicationService } from '../src/modules/transfers/engine-publication.service';
import type { CompletedTransfer, CompletedTransferInput, EnginePublicationRecord, PendingTransferInput, TransferRepository } from '../src/modules/transfers/transfer.repository';
import type { PublicShareFile, ShareLinkRecord, ShareLinkRepository } from '../src/modules/transfers/share-link.repository';
import { ShareLinkService } from '../src/modules/transfers/share-link.service';
import { hashOpaqueToken } from '../src/modules/transfers/token';
import { TransferService } from '../src/modules/transfers/transfer.service';
import { LocalStorageAdapter } from '../src/storage/local-storage.adapter';

const executable = process.env.RELAY_ENGINE_EXECUTABLE ?? path.resolve(process.cwd(), '../relay-engine/build-46g-release/relay-engine.exe');
const hasExecutable = await fs.access(executable).then(() => true, () => false);
const requestedSizes = (process.env.RELAY_LARGE_FILE_TEST_SIZES_MIB ?? '').split(',').map((part) => Number(part.trim()) * 1024 * 1024)
  .filter((size) => Number.isSafeInteger(size) && size > 0 && size <= MAX_ENGINE_UPLOAD_BYTES);
const testSizes = hasExecutable ? requestedSizes : [];
const roots: string[] = [];
const supervisors: EngineSupervisor[] = [];
const stoppedSupervisors = new WeakSet<EngineSupervisor>();

async function stopSupervisor(supervisor: EngineSupervisor): Promise<void> {
  if (stoppedSupervisors.has(supervisor)) return;
  await supervisor.stop(); stoppedSupervisors.add(supervisor);
}

interface TransferRow { file: PendingTransferInput; status: string; size: number; sha256: string; createdAt: string; expiresAt: string; }

class LargeFileRepository implements TransferRepository {
  readonly rows = new Map<string, TransferRow>();
  async createPending(input: PendingTransferInput): Promise<void> {
    this.rows.set(input.transferId, { file: input, status: 'UPLOADING', size: input.sizeBytes ?? 0,
      sha256: input.sha256 ?? '', createdAt: new Date().toISOString(), expiresAt: new Date(Date.now() + 7 * 86400_000).toISOString() });
  }
  async getResumableUpload(transferId: string, fileId: string, tokenHash: string) {
    const row = this.rows.get(transferId);
    if (!row || row.file.fileId !== fileId || row.file.managementTokenHash !== tokenHash || !row.size || !row.sha256) return null;
    return { transferId, fileId, originalName: row.file.originalName, storageKey: row.file.storageKey,
      mimeType: row.file.mimeType, sizeBytes: row.size, sha256: row.sha256, transferStatus: row.status,
      fileStatus: row.status === 'UPLOADING' ? 'PENDING' : row.status,
      expiresAt: row.expiresAt, createdAt: row.createdAt };
  }
  async touchActive(): Promise<void> {}
  async markVerifying(id: string, _fileId: string, size: number): Promise<void> { const row = this.rows.get(id); if (row) { row.status = 'VERIFYING'; row.size = size; } }
  async markCompleted(input: CompletedTransferInput): Promise<CompletedTransfer> { throw new Error(`Node path not used: ${input.transferId}`); }
  async markEngineReady(input: CompletedTransferInput): Promise<void> {
    const row = this.rows.get(input.transferId); if (row) { row.status = 'ENGINE_READY'; row.size = input.sizeBytes; row.sha256 = input.sha256; }
  }
  async beginEnginePublication(transferId: string, fileId: string): Promise<EnginePublicationRecord> {
    const row = this.rows.get(transferId);
    if (!row || row.file.fileId !== fileId || row.status !== 'ENGINE_READY') throw new Error('publication state mismatch');
    row.status = 'EXPORTING'; return { ...row.file, sizeBytes: row.size, sha256: row.sha256 };
  }
  async revertEnginePublication(transferId: string): Promise<void> { const row = this.rows.get(transferId); if (row) row.status = 'ENGINE_READY'; }
  async markEnginePublished(input: EnginePublicationRecord): Promise<CompletedTransfer> {
    const row = this.rows.get(input.transferId); if (!row) throw new Error('transfer missing'); row.status = 'READY';
    return { transferId: input.transferId, fileId: input.fileId, storageKey: input.storageKey, originalName: input.originalName,
      mimeType: input.mimeType, sizeBytes: input.sizeBytes, sha256: input.sha256, createdAt: row.createdAt, expiresAt: row.expiresAt };
  }
  async markEngineReleased(): Promise<void> {}
  async markFailed(id: string): Promise<void> { const row = this.rows.get(id); if (row) row.status = 'FAILED'; }
}

class LargeFileShareRepository implements ShareLinkRepository {
  readonly links = new Map<string, ShareLinkRecord & { tokenHash: string }>();
  constructor(private readonly transfers: LargeFileRepository) {}
  async getManagementTokenHash(transferId: string): Promise<string | null> {
    return this.transfers.rows.get(transferId)?.file.managementTokenHash ?? null;
  }
  async createShareLink(transferId: string, tokenHash: string): Promise<ShareLinkRecord> {
    const transfer = this.transfers.rows.get(transferId);
    if (!transfer || transfer.status !== 'READY') throw new Error('not ready');
    const record = { id: randomUUID(), transferId, createdAt: new Date().toISOString(), expiresAt: transfer.expiresAt,
      revokedAt: null, status: 'active' as const, tokenHash };
    this.links.set(record.id, record); return record;
  }
  async listShareLinks(transferId: string): Promise<readonly ShareLinkRecord[]> {
    return [...this.links.values()].filter((link) => link.transferId === transferId).map(({ tokenHash: _hash, ...link }) => link);
  }
  async revokeShareLink(transferId: string, shareLinkId: string): Promise<ShareLinkRecord | null> {
    const row = this.links.get(shareLinkId); if (!row || row.transferId !== transferId) return null;
    const revoked = { ...row, revokedAt: row.revokedAt ?? new Date().toISOString(), status: 'revoked' as const };
    this.links.set(shareLinkId, revoked); const { tokenHash: _hash, ...publicRecord } = revoked; return publicRecord;
  }
  async findPublicShare(tokenHash: string): Promise<PublicShareFile | null> {
    const link = [...this.links.values()].find((candidate) => candidate.tokenHash === tokenHash && !candidate.revokedAt);
    const row = link && this.transfers.rows.get(link.transferId);
    if (!link || !row || row.status !== 'READY' || Date.parse(link.expiresAt) <= Date.now()) return null;
    return { shareLinkId: link.id, fileId: row.file.fileId, storageKey: row.file.storageKey,
      originalName: row.file.originalName, mimeType: row.file.mimeType, sizeBytes: row.size,
      sha256: row.sha256, expiresAt: link.expiresAt };
  }
}

async function createDeterministicFile(filePath: string, sizeBytes: number): Promise<string> {
  const block = Buffer.alloc(1024 * 1024);
  for (let i = 0; i < block.length; i++) block[i] = (i * 31 + 7) & 0xff;
  const hash = createHash('sha256');
  const file = await fs.open(filePath, 'wx');
  try {
    for (let offset = 0; offset < sizeBytes; offset += block.length) {
      const bytes = block.subarray(0, Math.min(block.length, sizeBytes - offset));
      let written = 0;
      while (written < bytes.length) {
        const result = await file.write(bytes, written, bytes.length - written, offset + written);
        if (result.bytesWritten <= 0) throw new Error('short write creating deterministic large-file fixture');
        written += result.bytesWritten;
      }
      hash.update(bytes);
    }
  } finally { await file.close(); }
  return hash.digest('hex');
}

async function hashFile(filePath: string): Promise<string> {
  const hash = createHash('sha256');
  for await (const chunk of createReadStream(filePath)) hash.update(chunk as Buffer);
  return hash.digest('hex');
}

afterEach(async () => {
  await Promise.all(supervisors.splice(0).map(stopSupervisor));
  await Promise.all(roots.splice(0).map((root) => fs.rm(root, { recursive: true, force: true })));
});

describe('large engine file end-to-end lifecycle (opt in with RELAY_LARGE_FILE_TEST_SIZES_MIB)', () => {
  if (testSizes.length === 0) {
    it.skip('requires a real engine executable and explicit large-file sizes', () => undefined);
  }
  for (const sizeBytes of testSizes) {
    it(`uploads, verifies, publishes, range-downloads and hashes ${sizeBytes} bytes`, async () => {
      const root = await fs.mkdtemp(path.join(os.tmpdir(), 'relay-large-file-')); roots.push(root);
      const startedAt = performance.now();
      const sourcePath = path.join(root, 'generated.bin');
      const expectedSha256 = await createDeterministicFile(sourcePath, sizeBytes);
      const engineRoot = path.join(root, 'engine');
      const appStorage = new LocalStorageAdapter(path.join(root, 'app'));
      const supervisor = new EngineSupervisor({ enabled: true, executable, storageRoot: engineRoot }); supervisors.push(supervisor);
      expect(await supervisor.start()).toBe(true);
      const transfers = new LargeFileRepository();
      const shares = new LargeFileShareRepository(transfers);
      const shareToken = randomBytes(32).toString('base64url');
      const app = createApp({ transfers: {
        service: new TransferService(transfers, appStorage, { maxUploadBytes: 100 * 1024 * 1024 }),
        maxUploadBytes: 100 * 1024 * 1024,
        maxEngineUploadBytes: MAX_ENGINE_UPLOAD_BYTES,
        engineUpload: { enabled: true, supervisor, service: new EngineUploadService(transfers, MAX_ENGINE_UPLOAD_BYTES),
          publication: new EnginePublicationService(transfers, appStorage) },
      }, shares: { repository: shares, service: new ShareLinkService(shares, 'http://localhost:5173', () => shareToken), storage: appStorage } });

      const uploaded = await request(app).post('/api/transfers/upload/engine')
        .set('X-File-Size', String(sizeBytes)).set('X-File-SHA256', expectedSha256)
        .attach('file', sourcePath, 'generated.bin').timeout({ response: 900_000, deadline: 900_000 }).expect(201);
      const result = uploaded.body.data as { transferId: string; fileId: string; sizeBytes: number; sha256: string; managementToken: string };
      expect(result).toMatchObject({ sizeBytes, sha256: expectedSha256 });
      expect(transfers.rows.get(result.transferId)?.status).toBe('READY');
      const key = transfers.rows.get(result.transferId)!.file.storageKey;
      const publishedPath = path.join(root, 'app', 'final', key);
      expect((await fs.stat(publishedPath)).size).toBe(sizeBytes);
      expect(await hashFile(publishedPath)).toBe(expectedSha256);
      expect(await fs.readdir(path.join(root, 'app', 'final'))).toEqual([key]);

      const createdLink = await request(app).post(`/api/transfers/${result.transferId}/share-links`)
        .set('Authorization', `Bearer ${result.managementToken}`).expect(201);
      expect(createdLink.body.data.expiresAt).toBe(transfers.rows.get(result.transferId)?.expiresAt);
      const range = await request(app).get(`/api/share/${shareToken}`).set('Range', 'bytes=0-31').expect(206);
      expect(Buffer.from(range.body)).toEqual(Buffer.from(Array.from({ length: 32 }, (_, i) => (i * 31 + 7) & 0xff)));
      await request(app).head(`/api/share/${shareToken}`).expect(200).expect('content-length', String(sizeBytes));
      const elapsedMs = performance.now() - startedAt;
      process.stdout.write(`${JSON.stringify({ largeFileLifecycle: true, bytes: sizeBytes, elapsedMs: Math.round(elapsedMs),
        aggregateMiBPerSecond: Number((sizeBytes / 1024 / 1024 / (elapsedMs / 1000)).toFixed(2)),
        nodeRssMiBAtEnd: Number((process.memoryUsage.rss() / 1024 / 1024).toFixed(1)),
        engineProcessCpuAndRss: 'not measured' })}\n`);
    }, 900_000);
  }

  const recoveryIt = testSizes.length > 0 ? it : it.skip;
  recoveryIt('restores and resumes a 2 GiB checkpoint, then cancels without holding a whole file in memory', async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'relay-large-resume-')); roots.push(root);
    const storageRoot = path.join(root, 'engine');
    const repository = new LargeFileRepository();
    const service = new EngineUploadService(repository, MAX_ENGINE_UPLOAD_BYTES);
    const first = new EngineSupervisor({ enabled: true, executable, storageRoot }); supervisors.push(first);
    expect(await first.start()).toBe(true);
    const transferId = randomUUID(); const fileId = randomUUID();
    const token = randomBytes(32).toString('base64url');
    const firstChunk = Buffer.alloc(512 * 1024, 0x3a);
    const firstLease = first.acquireUploadLease();
    try {
      const initialized = await service.initiateResumable({ transferId, fileId, managementToken: token,
        originalName: 'two-gib-resume.bin', mimeType: 'application/octet-stream',
        declaredSize: MAX_ENGINE_UPLOAD_BYTES, sha256: 'a'.repeat(64) }, firstLease);
      expect(initialized.totalChunks).toBe(4096);
      await service.uploadResumableChunk(transferId, fileId, token, 0,
        createHash('sha256').update(firstChunk).digest('hex'), Readable.from([firstChunk]), firstLease);
    } finally { firstLease.release(); }

    const firstIndex = supervisors.indexOf(first); if (firstIndex >= 0) supervisors.splice(firstIndex, 1);
    await stopSupervisor(first);
    const restarted = new EngineSupervisor({ enabled: true, executable, storageRoot }); supervisors.push(restarted);
    expect(await restarted.start()).toBe(true);
    const lease = restarted.acquireUploadLease();
    try {
      const recovered = await service.getResumableStatus(transferId, fileId, token, (id) => lease.status(id));
      expect(recovered.status).toMatchObject({ state: 'RECEIVING', acceptedChunks: 1n, totalChunks: 4096n });
      const secondChunk = Buffer.alloc(512 * 1024, 0x7b);
      await service.uploadResumableChunk(transferId, fileId, token, 1,
        createHash('sha256').update(secondChunk).digest('hex'), Readable.from([secondChunk]), lease);
      expect((await lease.status(transferId)).acceptedChunks).toBe(2n);
      await service.cancelResumable(transferId, fileId, token, lease);
      expect(await lease.status(transferId)).toEqual({ transferId, state: 'NOT_FOUND' });
    } finally { lease.release(); }
  }, 60_000);
});
