import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { PassThrough, Readable } from 'node:stream';
import { describe, expect, it, vi } from 'vitest';
import { EngineUploadService } from '../src/modules/transfers/engine-upload.service';
import type { EngineUploadLease } from '../src/engine/engine-supervisor';
import { EngineClientError, type EngineChunkInput, type EngineTransferStatus } from '../src/engine/engine-protocol';
import type { PendingTransferInput, TransferRepository } from '../src/modules/transfers/transfer.repository';
import { hashOpaqueToken } from '../src/modules/transfers/token';

class ResumeRepository implements TransferRepository {
  row: PendingTransferInput & { status: string } | undefined;
  async createPending(input: PendingTransferInput): Promise<void> { this.row = { ...input, status: 'UPLOADING' }; }
  async getResumableUpload(transferId: string, fileId: string, tokenHash: string) {
    const row = this.row;
    if (!row || row.transferId !== transferId || row.fileId !== fileId || row.managementTokenHash !== tokenHash ||
        !['UPLOADING', 'VERIFYING', 'ENGINE_READY'].includes(row.status) || !row.sizeBytes || !row.sha256) return null;
    return { transferId, fileId, originalName: row.originalName, storageKey: row.storageKey, mimeType: row.mimeType,
      sizeBytes: row.sizeBytes, sha256: row.sha256, transferStatus: row.status,
      fileStatus: row.status === 'UPLOADING' ? 'PENDING' : row.status, expiresAt: null, createdAt: new Date(0).toISOString() };
  }
  async touchActive(): Promise<void> {}
  async markVerifying(): Promise<void> { if (this.row) this.row.status = 'VERIFYING'; }
  async markCompleted(): Promise<never> { throw new Error('not used'); }
  async markEngineReady(): Promise<void> { if (this.row) this.row.status = 'ENGINE_READY'; }
  async beginEnginePublication(): Promise<never> { throw new Error('not used'); }
  async revertEnginePublication(): Promise<void> {}
  async markEnginePublished(): Promise<never> { throw new Error('not used'); }
  async markEngineReleased(): Promise<void> {}
  async markFailed(): Promise<void> { if (this.row) this.row.status = 'FAILED'; }
}

function fakeLease(): EngineUploadLease {
  let status: EngineTransferStatus = { transferId: '', state: 'NOT_FOUND' };
  const chunks = new Map<number, { hash: string; size: number }>();
  const lease: EngineUploadLease = {
    async begin(input) {
      status = { transferId: input.transferId, state: 'CREATED', expectedFileSize: input.fileSize,
        chunkSize: input.chunkSize, totalChunks: input.totalChunks, acceptedChunks: 0n, lastActivityUnixMs: 1n };
    },
    async chunk(input: EngineChunkInput) {
      const previous = chunks.get(Number(input.index));
      if (previous && (previous.hash !== input.sha256 || previous.size !== input.bytes.length)) throw new Error('conflicting duplicate');
      if (!previous) chunks.set(Number(input.index), { hash: input.sha256, size: input.bytes.length });
      status = { ...status, state: BigInt(chunks.size) === status.totalChunks ? 'READY_TO_FINALIZE' : 'RECEIVING', acceptedChunks: BigInt(chunks.size) } as EngineTransferStatus;
      return { transferId: input.transferId, fileId: input.fileId, index: input.index };
    },
    async finalize() { status = { ...status, state: 'FINALIZED' } as EngineTransferStatus; },
    async abort() { status = { transferId: status.transferId, state: 'NOT_FOUND' }; return true; },
    async status() { return status; },
    async export() {}, async releaseFinalized() { status = { transferId: status.transferId, state: 'NOT_FOUND' }; return true; }, release() {},
  };
  return lease;
}

describe('resumable engine upload service', () => {
  it('reconciles an ambiguous BEGIN through status, accepts matching engine state, and never repeats BEGIN', async () => {
    const repository = new ResumeRepository(); const service = new EngineUploadService(repository, 1024 * 1024); const lease = fakeLease();
    const transferId = randomUUID(); const fileId = randomUUID(); const token = randomBytes(32).toString('base64url');
    const digest = 'b'.repeat(64);
    const begin = vi.spyOn(lease, 'begin')
      .mockRejectedValueOnce(new EngineClientError('REQUEST_TIMEOUT', 'engine request deadline expired', undefined,
        { elapsedMs: 30_000, timeoutMs: 30_000, socketConnected: false }))
      .mockResolvedValueOnce(undefined);
    const status = vi.spyOn(lease, 'status').mockResolvedValue({ transferId, state: 'CREATED', expectedFileSize: 5n,
      chunkSize: 512 * 1024, totalChunks: 1n, acceptedChunks: 0n, lastActivityUnixMs: 1n });
    const log = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    try {
      await expect(service.initiateResumable({ transferId, fileId, managementToken: token, originalName: 'a.bin',
        mimeType: 'application/octet-stream', declaredSize: 5, sha256: digest }, lease))
        .resolves.toEqual({ transferId, fileId, totalChunks: 1, chunkSize: 512 * 1024 });
      expect(begin).toHaveBeenCalledTimes(2);
      expect(status).toHaveBeenCalledOnce();
      expect(log).toHaveBeenCalledWith('[engine] resumable BEGIN reconciliation', expect.objectContaining({
        operation: 'BEGIN', phase: 'STATUS_RECONCILIATION', transferId, reconciliation: 'FOUND',
        beginError: expect.objectContaining({ code: 'REQUEST_TIMEOUT', timeoutMs: 30_000, socketConnected: false }),
        duplicateBeginSent: true, duplicateBeginWasStatusGated: true,
      }));
    } finally { log.mockRestore(); }
  });

  it('fails closed for NOT_FOUND or mismatched BEGIN reconciliation without blind retry', async () => {
    for (const reconciliation of [
      { transferId: '', state: 'NOT_FOUND' } as EngineTransferStatus,
      { transferId: '', state: 'CREATED', expectedFileSize: 6n, chunkSize: 512 * 1024, totalChunks: 1n,
        acceptedChunks: 0n, lastActivityUnixMs: 1n } as EngineTransferStatus,
    ]) {
      const repository = new ResumeRepository(); const service = new EngineUploadService(repository, 1024 * 1024); const lease = fakeLease();
      const transferId = randomUUID(); const fileId = randomUUID(); const token = randomBytes(32).toString('base64url');
      const begin = vi.spyOn(lease, 'begin').mockRejectedValue(new EngineClientError('CONNECTION_CLOSED', 'connection closed', undefined,
        { elapsedMs: 10, timeoutMs: 30_000, socketConnected: false }));
      vi.spyOn(lease, 'status').mockResolvedValue({ ...reconciliation, transferId } as EngineTransferStatus);
      await expect(service.initiateResumable({ transferId, fileId, managementToken: token, originalName: 'a.bin',
        mimeType: 'application/octet-stream', declaredSize: 5, sha256: 'c'.repeat(64) }, lease))
        .rejects.toMatchObject({ code: 'ENGINE_OUTCOME_INDETERMINATE' });
      expect(begin).toHaveBeenCalledOnce();
    }
  });

  it('does not accept matching size geometry after an engine metadata conflict', async () => {
    const repository = new ResumeRepository(); const service = new EngineUploadService(repository, 1024 * 1024); const lease = fakeLease();
    const transferId = randomUUID(); const fileId = randomUUID(); const token = randomBytes(32).toString('base64url');
    const begin = vi.spyOn(lease, 'begin').mockRejectedValue(new EngineClientError('ENGINE_REPORTED_FAILURE', 'engine conflict', 8));
    vi.spyOn(lease, 'status').mockResolvedValue({ transferId, state: 'CREATED', expectedFileSize: 5n,
      chunkSize: 512 * 1024, totalChunks: 1n, acceptedChunks: 0n, lastActivityUnixMs: 1n });
    const log = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    try {
      await expect(service.initiateResumable({ transferId, fileId, managementToken: token, originalName: 'a.bin',
        mimeType: 'application/octet-stream', declaredSize: 5, sha256: 'e'.repeat(64) }, lease))
        .rejects.toMatchObject({ code: 'ENGINE_OUTCOME_INDETERMINATE' });
      expect(begin).toHaveBeenCalledTimes(2);
      expect(log).toHaveBeenCalledWith('[engine] resumable BEGIN reconciliation', expect.objectContaining({
        reconciliation: 'METADATA_CONFLICT', metadataValidationError: expect.objectContaining({ engineCode: 8 }),
      }));
    } finally { log.mockRestore(); }
  });

  it('retains both BEGIN and status failures in structured diagnostics without exposing them to the API result', async () => {
    const repository = new ResumeRepository(); const service = new EngineUploadService(repository, 1024 * 1024); const lease = fakeLease();
    const transferId = randomUUID(); const fileId = randomUUID(); const token = randomBytes(32).toString('base64url');
    vi.spyOn(lease, 'begin').mockRejectedValue(new EngineClientError('REQUEST_TIMEOUT', 'deadline', undefined,
      { elapsedMs: 30_000, timeoutMs: 30_000, socketConnected: false }));
    vi.spyOn(lease, 'status').mockRejectedValue(new EngineClientError('CONNECTION_CLOSED', 'status disconnected', undefined,
      { elapsedMs: 20, timeoutMs: 2_000, socketConnected: false }));
    const log = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    try {
      await expect(service.initiateResumable({ transferId, fileId, managementToken: token, originalName: 'a.bin',
        mimeType: 'application/octet-stream', declaredSize: 5, sha256: 'd'.repeat(64) }, lease))
        .rejects.toMatchObject({ code: 'ENGINE_OUTCOME_INDETERMINATE', message: expect.not.stringContaining('deadline') });
      expect(log).toHaveBeenCalledWith('[engine] resumable BEGIN reconciliation', expect.objectContaining({
        operation: 'BEGIN', transferId, reconciliation: 'FAILED',
        beginError: expect.objectContaining({ code: 'REQUEST_TIMEOUT' }),
        reconciliationError: expect.objectContaining({ code: 'CONNECTION_CLOSED', timeoutMs: 2_000 }),
      }));
    } finally { log.mockRestore(); }
  });

  it('retains FINALIZE and status-reconciliation failures and does not blindly repeat finalization', async () => {
    const bytes = Buffer.from('finalize safely'); const repository = new ResumeRepository();
    const service = new EngineUploadService(repository, 1024 * 1024); const lease = fakeLease();
    const transferId = randomUUID(); const fileId = randomUUID(); const token = randomBytes(32).toString('base64url');
    await service.initiateResumable({ transferId, fileId, managementToken: token, originalName: 'a.bin',
      mimeType: 'application/octet-stream', declaredSize: bytes.length, sha256: createHash('sha256').update(bytes).digest('hex') }, lease);
    await service.uploadResumableChunk(transferId, fileId, token, 0, createHash('sha256').update(bytes).digest('hex'), Readable.from([bytes]), lease);
    const finalize = vi.spyOn(lease, 'finalize').mockRejectedValue(new EngineClientError('REQUEST_TIMEOUT', 'finalize deadline', undefined,
      { elapsedMs: 30_000, timeoutMs: 30_000, socketConnected: false }));
    const status = vi.spyOn(lease, 'status')
      .mockResolvedValueOnce({ transferId, state: 'READY_TO_FINALIZE', expectedFileSize: BigInt(bytes.length),
        chunkSize: 512 * 1024, totalChunks: 1n, acceptedChunks: 1n, lastActivityUnixMs: 1n })
      .mockRejectedValueOnce(new EngineClientError('CONNECTION_CLOSED', 'control status closed', undefined,
        { elapsedMs: 25, timeoutMs: 30_000, socketConnected: false }));
    const log = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    try {
      await expect(service.finalizeResumable(transferId, fileId, token, lease)).rejects.toMatchObject({ code: 'ENGINE_OUTCOME_INDETERMINATE' });
      expect(finalize).toHaveBeenCalledOnce();
      expect(status).toHaveBeenCalledTimes(2);
      expect(log).toHaveBeenCalledWith('[engine] resumable operation failed', expect.objectContaining({
        operation: 'FINALIZE', phase: 'STATUS_RECONCILIATION', transferId,
        error: expect.objectContaining({ code: 'REQUEST_TIMEOUT' }),
        reconciliationError: expect.objectContaining({ code: 'CONNECTION_CLOSED' }), safeToRetry: false,
      }));
    } finally { log.mockRestore(); }
  });

  it('accepts the configured 2 GiB boundary with safe chunk arithmetic and rejects one byte over before staging', async () => {
    const maxBytes = 2 * 1024 * 1024 * 1024;
    const repository = new ResumeRepository();
    const service = new EngineUploadService(repository, maxBytes);
    const lease = fakeLease();
    const begin = vi.spyOn(lease, 'begin');
    const transferId = randomUUID(); const fileId = randomUUID(); const token = randomBytes(32).toString('base64url');
    const sha256 = 'a'.repeat(64);
    const result = await service.initiateResumable({ transferId, fileId, managementToken: token,
      originalName: 'large.bin', mimeType: 'application/octet-stream', declaredSize: maxBytes, sha256 }, lease);
    expect(result).toEqual({ transferId, fileId, chunkSize: 512 * 1024, totalChunks: 4096 });
    expect(begin).toHaveBeenCalledOnce();
    expect(begin.mock.calls[0]?.[0].fileSize).toBe(BigInt(maxBytes));

    const rejectedRepository = new ResumeRepository();
    const rejectedService = new EngineUploadService(rejectedRepository, maxBytes);
    const rejectedLease = fakeLease();
    const rejectedBegin = vi.spyOn(rejectedLease, 'begin');
    await expect(rejectedService.initiateResumable({ transferId: randomUUID(), fileId: randomUUID(),
      managementToken: randomBytes(32).toString('base64url'), originalName: 'too-large.bin',
      mimeType: 'application/octet-stream', declaredSize: maxBytes + 1, sha256 }, rejectedLease))
      .rejects.toMatchObject({ code: 'INVALID_UPLOAD_METADATA' });
    expect(rejectedRepository.row).toBeUndefined();
    expect(rejectedBegin).not.toHaveBeenCalled();
  });

  it('uses authoritative durable prefix and accepts an exact retry after an ambiguous ACK', async () => {
    const bytes = Buffer.from('hello relay');
    const repository = new ResumeRepository(); const service = new EngineUploadService(repository, 1024 * 1024); const lease = fakeLease();
    const transferId = randomUUID(); const fileId = randomUUID(); const token = randomBytes(32).toString('base64url');
    const sha256 = createHash('sha256').update(bytes).digest('hex');
    await service.initiateResumable({ transferId, fileId, managementToken: token, originalName: 'hello.txt',
      mimeType: 'text/plain', declaredSize: bytes.length, sha256 }, lease);
    expect((await service.getResumableStatus(transferId, fileId, token, (id) => lease.status(id))).status.acceptedChunks).toBe(0n);
    const digest = createHash('sha256').update(bytes).digest('hex');
    expect(await service.uploadResumableChunk(transferId, fileId, token, 0, digest, Readable.from([bytes]), lease))
      .toEqual({ acceptedChunks: 1, totalChunks: 1 });
    // The identical request is the browser's safe retry when its ACK was lost.
    expect(await service.uploadResumableChunk(transferId, fileId, token, 0, digest, Readable.from([bytes]), lease))
      .toEqual({ acceptedChunks: 1, totalChunks: 1 });
    await expect(service.getResumableStatus(transferId, fileId, randomBytes(32).toString('base64url'), (id) => lease.status(id)))
      .rejects.toMatchObject({ code: 'UPLOAD_NOT_FOUND' });
    await service.finalizeResumable(transferId, fileId, token, lease);
    expect(repository.row?.managementTokenHash).toBe(hashOpaqueToken(token));
    expect((await service.getResumableStatus(transferId, fileId, token, (id) => lease.status(id))).status.state).toBe('PUBLISHING');
  });

  it('rejects missing prefixes and malformed per-chunk digests before engine writes', async () => {
    const bytes = Buffer.alloc(512 * 1024 + 1, 0x61);
    const repository = new ResumeRepository(); const service = new EngineUploadService(repository, 1024 * 1024); const lease = fakeLease();
    const transferId = randomUUID(); const fileId = randomUUID(); const token = randomBytes(32).toString('base64url');
    await service.initiateResumable({ transferId, fileId, managementToken: token, originalName: 'hello.txt',
      mimeType: 'text/plain', declaredSize: bytes.length, sha256: createHash('sha256').update(bytes).digest('hex') }, lease);
    const last = Buffer.from([0x61]);
    await expect(service.uploadResumableChunk(transferId, fileId, token, 1, createHash('sha256').update(last).digest('hex'), Readable.from([last]), lease))
      .rejects.toMatchObject({ code: 'CHUNK_OUT_OF_ORDER' });
    await expect(service.uploadResumableChunk(transferId, fileId, token, 0, 'invalid', Readable.from([bytes]), lease))
      .rejects.toMatchObject({ code: 'INVALID_CHUNK_METADATA' });
    expect((await service.getResumableStatus(transferId, fileId, token, (id) => lease.status(id))).status.acceptedChunks).toBe(0n);
  });

  it('rejects conflicting duplicate bytes even when the retry digest is valid for the changed body', async () => {
    const original = Buffer.from('hello relay'); const changed = Buffer.from('hello Relay');
    const repository = new ResumeRepository(); const service = new EngineUploadService(repository, 1024 * 1024); const lease = fakeLease();
    const transferId = randomUUID(); const fileId = randomUUID(); const token = randomBytes(32).toString('base64url');
    await service.initiateResumable({ transferId, fileId, managementToken: token, originalName: 'hello.txt', mimeType: 'text/plain',
      declaredSize: original.length, sha256: createHash('sha256').update(original).digest('hex') }, lease);
    await service.uploadResumableChunk(transferId, fileId, token, 0, createHash('sha256').update(original).digest('hex'), Readable.from([original]), lease);
    await expect(service.uploadResumableChunk(transferId, fileId, token, 0, createHash('sha256').update(changed).digest('hex'),
      Readable.from([changed]), lease)).rejects.toThrow('conflicting duplicate');
    expect((await service.getResumableStatus(transferId, fileId, token, (id) => lease.status(id))).status.acceptedChunks).toBe(1n);
  });

  it('rejects overlapping operations on one transfer and confirms cancellation of active staging', async () => {
    const bytes = Buffer.from('hello relay'); const repository = new ResumeRepository();
    const service = new EngineUploadService(repository, 1024 * 1024); const lease = fakeLease();
    const transferId = randomUUID(); const fileId = randomUUID(); const token = randomBytes(32).toString('base64url');
    await service.initiateResumable({ transferId, fileId, managementToken: token, originalName: 'hello.txt', mimeType: 'text/plain',
      declaredSize: bytes.length, sha256: createHash('sha256').update(bytes).digest('hex') }, lease);
    const waitingBody = new PassThrough();
    const active = service.uploadResumableChunk(transferId, fileId, token, 0,
      createHash('sha256').update(bytes).digest('hex'), waitingBody, lease);
    await expect(service.uploadResumableChunk(transferId, fileId, token, 0,
      createHash('sha256').update(bytes).digest('hex'), Readable.from([bytes]), lease))
      .rejects.toMatchObject({ code: 'TRANSFER_OPERATION_BUSY' });
    waitingBody.end();
    await expect(active).rejects.toMatchObject({ code: 'CHUNK_SIZE_MISMATCH' });
    await service.cancelResumable(transferId, fileId, token, lease);
    expect(repository.row?.status).toBe('FAILED');
    await expect(service.cancelResumable(transferId, fileId, token, lease)).rejects.toMatchObject({ code: 'UPLOAD_NOT_FOUND' });
  });
});
