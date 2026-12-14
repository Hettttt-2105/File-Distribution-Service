import { createHash, randomUUID } from 'node:crypto';
import { mkdtemp, readdir, readFile, rm, stat } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Readable } from 'node:stream';
import request from 'supertest';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createApp } from '../src/app';
import { LocalStorageAdapter } from '../src/storage/local-storage.adapter';
import type { PendingTransferInput, CompletedTransferInput, CompletedTransfer, TransferRepository } from '../src/modules/transfers/transfer.repository';
import { TransferService } from '../src/modules/transfers/transfer.service';
import { EngineUploadService } from '../src/modules/transfers/engine-upload.service';
import { EnginePublicationService } from '../src/modules/transfers/engine-publication.service';
import type { EngineSupervisor, EngineUploadLease } from '../src/engine/engine-supervisor';
import { EngineClientError } from '../src/engine/engine-protocol';

const roots: string[] = [];

async function temporaryRoot(): Promise<string> {
  const root = await mkdtemp(path.join(os.tmpdir(), 'relay-upload-test-'));
  roots.push(root);
  return root;
}

class MemoryTransferRepository implements TransferRepository {
  readonly rows = new Map<string, { file: PendingTransferInput; status: string; sizeBytes: number; sha256?: string }>();
  readonly touchStatuses: string[] = [];
  failCreate = false;

  async createPending(input: PendingTransferInput): Promise<void> {
    if (this.failCreate) throw new Error('database insert failed');
    this.rows.set(input.transferId, { file: input, status: 'UPLOADING', sizeBytes: input.sizeBytes ?? 0, sha256: input.sha256 });
  }

  async getResumableUpload(transferId: string, fileId: string, tokenHash: string) {
    const row = this.rows.get(transferId);
    if (!row || row.file.fileId !== fileId || row.file.managementTokenHash !== tokenHash || row.status !== 'UPLOADING' || !row.sha256 || row.sizeBytes <= 0) return null;
    return { transferId, fileId, originalName: row.file.originalName, storageKey: row.file.storageKey,
      mimeType: row.file.mimeType, sizeBytes: row.sizeBytes, sha256: row.sha256 };
  }

  async touchActive(transferId: string): Promise<void> {
    const row = this.rows.get(transferId);
    if (!row || (row.status !== 'UPLOADING' && row.status !== 'VERIFYING')) {
      throw new Error('Transfer is no longer active');
    }
    this.touchStatuses.push(row.status);
  }

  async markVerifying(transferId: string, _fileId: string, sizeBytes: number): Promise<void> {
    const row = this.rows.get(transferId);
    if (row) Object.assign(row, { status: 'VERIFYING', sizeBytes });
  }

  async markCompleted(input: CompletedTransferInput): Promise<CompletedTransfer> {
    const row = this.rows.get(input.transferId);
    if (row) Object.assign(row, { status: 'READY', sizeBytes: input.sizeBytes, sha256: input.sha256 });
    return {
      transferId: input.transferId,
      fileId: input.fileId,
      storageKey: input.storageKey,
      originalName: input.originalName,
      mimeType: input.mimeType,
      sizeBytes: input.sizeBytes,
      sha256: input.sha256,
      createdAt: new Date().toISOString(),
      expiresAt: new Date(Date.now() + 7 * 24 * 60 * 60 * 1000).toISOString(),
    };
  }

  async markEngineReady(input: CompletedTransferInput): Promise<void> {
    const row = this.rows.get(input.transferId);
    if (row) Object.assign(row, { status: 'ENGINE_READY', sizeBytes: input.sizeBytes, sha256: input.sha256 });
  }

  async beginEnginePublication(transferId: string, fileId: string) {
    const row = this.rows.get(transferId); if (!row || row.file.fileId !== fileId || row.status !== 'ENGINE_READY') throw new Error('not ENGINE_READY');
    row.status = 'EXPORTING';
    return { ...row.file, sizeBytes: row.sizeBytes, sha256: row.sha256! };
  }
  async revertEnginePublication(transferId: string): Promise<void> { const row = this.rows.get(transferId); if (row) row.status = 'ENGINE_READY'; }
  async markEnginePublished(input: CompletedTransferInput): Promise<CompletedTransfer> {
    const row = this.rows.get(input.transferId); if (row) row.status = 'READY';
    return this.markCompleted(input);
  }
  async markEngineReleased(): Promise<void> {}

  async markFailed(transferId: string, _fileId: string, _failureCode: string): Promise<void> {
    const row = this.rows.get(transferId);
    if (row) row.status = 'FAILED';
  }
}

async function createUploadTestContext(maxUploadBytes = 100, heartbeatIntervalMs = 30_000): Promise<{
  app: ReturnType<typeof createApp>;
  root: string;
  repository: MemoryTransferRepository;
  storage: LocalStorageAdapter;
}> {
  const root = await temporaryRoot();
  const repository = new MemoryTransferRepository();
  const storage = new LocalStorageAdapter(root);
  const service = new TransferService(repository, storage, { maxUploadBytes, heartbeatIntervalMs });
  return {
    app: createApp({
      health: {
        checkDatabaseHealth: async () => ({ ok: true, latencyMs: 1 }),
        environment: 'test',
      },
      transfers: { service, maxUploadBytes },
    }),
    root,
    repository,
    storage,
  };
}

afterEach(async () => {
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
  vi.restoreAllMocks();
});

describe('single-file upload flow', () => {
  async function makeEngineReadyFixture(bytes = Buffer.from('published file')) {
    const context = await createUploadTestContext();
    const input: PendingTransferInput = { transferId: randomUUID(), fileId: randomUUID(), originalName: 'fixture.bin',
      storageKey: randomUUID(), mimeType: 'application/octet-stream', managementTokenHash: 'hash' };
    const sha256 = createHash('sha256').update(bytes).digest('hex');
    await context.repository.createPending(input);
    await context.repository.markVerifying(input.transferId, input.fileId, bytes.length);
    await context.repository.markEngineReady({ ...input, sizeBytes: bytes.length, sha256 });
    const lease: EngineUploadLease = {
      begin: async () => undefined, chunk: async () => { throw new Error('unused'); }, finalize: async () => undefined,
      abort: async () => true, status: async (transferId) => ({ transferId, state: 'NOT_FOUND' }), release: () => undefined,
      export: async (transferId, fileId, metadata, writeChunk) => {
        await metadata({ transferId, fileId, sizeBytes: BigInt(bytes.length), chunkSize: bytes.length, sha256 });
        await writeChunk(bytes);
      },
      releaseFinalized: async () => true,
    };
    return { ...context, input, bytes, sha256, lease };
  }

  it('publishes a verified export atomically into application storage', async () => {
    const context = await createUploadTestContext();
    const bytes = Buffer.from('durable engine export');
    const digest = createHash('sha256').update(bytes).digest('hex');
    const key = randomUUID();
    await context.storage.publishExport(key, bytes.length, digest, async (write) => {
      await write(bytes.subarray(0, 5));
      await write(bytes.subarray(5));
    });
    expect(await readFile(path.join(context.root, 'final', key))).toEqual(bytes);
    expect((await context.storage.listArtifacts()).artifacts).toEqual([{ storageKey: key, kind: 'final', modifiedAt: expect.any(Date) }]);
  });

  it('removes an incomplete export temporary file after digest verification fails', async () => {
    const context = await createUploadTestContext();
    const key = randomUUID(); const bytes = Buffer.from('tampered');
    await expect(context.storage.publishExport(key, bytes.length, '0'.repeat(64), async (write) => write(bytes)))
      .rejects.toMatchObject({ code: 'ENGINE_EXPORT_INTEGRITY_FAILED' });
    expect((await context.storage.listArtifacts()).artifacts).toEqual([]);
  });

  it('never overwrites an existing application final file during export publication', async () => {
    const context = await createUploadTestContext();
    const key = randomUUID(); const original = Buffer.from('unrelated final');
    await context.storage.writeAndVerify(Readable.from([original]), { storageKey: key, maxBytes: 100, onWritten: async () => undefined });
    const replacement = Buffer.from('replacement');
    await expect(context.storage.publishExport(key, replacement.length, createHash('sha256').update(replacement).digest('hex'),
      async (write) => write(replacement))).rejects.toThrow();
    expect(await readFile(path.join(context.root, 'final', key))).toEqual(original);
  });

  it('preserves the installed file and EXPORTING metadata when the READY database result is ambiguous', async () => {
    const fixture = await makeEngineReadyFixture();
    vi.spyOn(fixture.repository, 'markEnginePublished').mockRejectedValue(new Error('lost database response'));
    const publication = new EnginePublicationService(fixture.repository, fixture.storage);
    await expect(publication.publish(fixture.input.transferId, fixture.input.fileId, fixture.lease))
      .rejects.toMatchObject({ code: 'PUBLICATION_STATE_INDETERMINATE' });
    expect(fixture.repository.rows.get(fixture.input.transferId)?.status).toBe('EXPORTING');
    expect(await readFile(path.join(fixture.root, 'final', fixture.input.storageKey))).toEqual(fixture.bytes);
  });

  it('keeps a READY application file usable when engine artifact release fails', async () => {
    const fixture = await makeEngineReadyFixture();
    fixture.lease.releaseFinalized = async () => { throw new Error('engine release unavailable'); };
    const completed = await new EnginePublicationService(fixture.repository, fixture.storage)
      .publish(fixture.input.transferId, fixture.input.fileId, fixture.lease);
    expect(completed.transferId).toBe(fixture.input.transferId);
    expect(fixture.repository.rows.get(fixture.input.transferId)?.status).toBe('READY');
    expect(await readFile(path.join(fixture.root, 'final', fixture.input.storageKey))).toEqual(fixture.bytes);
  });

  it('keeps the engine upload route disabled without changing the Node upload route', async () => {
    const context = await createUploadTestContext();
    const response = await request(context.app).post('/api/transfers/upload/engine')
      .set('X-File-Size', '4').set('X-File-SHA256', createHash('sha256').update('data').digest('hex'))
      .attach('file', Buffer.from('data'), 'data.txt').expect(503);
    expect(response.body.errors[0].code).toBe('ENGINE_UNAVAILABLE');
    expect([...context.repository.rows.values()]).toHaveLength(0);
  });

  it('streams one engine chunk and persists a private ENGINE_READY state after final confirmation', async () => {
    const context = await createUploadTestContext();
    const calls: string[] = [];
    const lease: EngineUploadLease = {
      begin: async () => { calls.push('begin'); },
      chunk: async (chunk) => { calls.push(`chunk:${chunk.index}`); return { transferId: chunk.transferId, fileId: chunk.fileId, index: chunk.index }; },
      finalize: async () => { calls.push('finalize'); },
      abort: async () => true,
      status: async (transferId) => ({ transferId, state: 'FINALIZED', expectedFileSize: 4n, chunkSize: 512 * 1024,
        totalChunks: 1n, acceptedChunks: 1n, lastActivityUnixMs: 1n }),
      release: () => undefined,
      export: async (transferId, fileId, metadata, chunk) => {
        const bytes = Buffer.from('data');
        await metadata({ transferId, fileId,
          sizeBytes: 4n, chunkSize: 4, sha256: createHash('sha256').update(bytes).digest('hex') });
        await chunk(bytes);
      },
      releaseFinalized: async () => true,
    };
    const supervisor = { acquireUploadLease: () => lease } as unknown as EngineSupervisor;
    const engineService = new EngineUploadService(context.repository, 100);
    const app = createApp({ transfers: { service: new TransferService(context.repository, context.storage, { maxUploadBytes: 100 }),
      maxUploadBytes: 100, engineUpload: { enabled: true, service: engineService,
        publication: new EnginePublicationService(context.repository, context.storage), supervisor } } });
    const bytes = Buffer.from('data');
    const response = await request(app).post('/api/transfers/upload/engine')
      .set('X-File-Size', String(bytes.length)).set('X-File-SHA256', createHash('sha256').update(bytes).digest('hex'))
      .attach('file', bytes, 'engine.txt').expect(201);
    expect(calls).toEqual(['begin', 'chunk:0', 'finalize']);
    expect(response.body.data).toMatchObject({ state: 'READY', published: true, sizeBytes: 4, managementToken: expect.any(String) });
    expect(response.body.data).not.toHaveProperty('storageKey');
    expect([...context.repository.rows.values()][0]?.status).toBe('READY');
  });

  it('rejects engine uploads whose content digest differs and confirms abort before marking failed', async () => {
    const context = await createUploadTestContext();
    let aborted = 0;
    const lease: EngineUploadLease = {
      begin: async () => undefined, chunk: async (chunk) => ({ transferId: chunk.transferId, fileId: chunk.fileId, index: chunk.index }),
      finalize: async () => { throw new Error('must not finalize mismatched content'); },
      abort: async () => { aborted++; return true; },
      status: async (transferId) => ({ transferId, state: 'RECEIVING', expectedFileSize: 4n, chunkSize: 512 * 1024,
        totalChunks: 1n, acceptedChunks: 1n, lastActivityUnixMs: 1n }), release: () => undefined,
      export: async () => { throw new Error('not reached'); }, releaseFinalized: async () => true,
    };
    const app = createApp({ transfers: { service: new TransferService(context.repository, context.storage, { maxUploadBytes: 100 }),
      maxUploadBytes: 100, engineUpload: { enabled: true, service: new EngineUploadService(context.repository, 100),
        supervisor: { acquireUploadLease: () => lease } as unknown as EngineSupervisor } } });
    await request(app).post('/api/transfers/upload/engine').set('X-File-Size', '4').set('X-File-SHA256', '0'.repeat(64))
      .attach('file', Buffer.from('data'), 'bad.txt').expect(422);
    expect(aborted).toBe(1);
    expect([...context.repository.rows.values()][0]?.status).toBe('FAILED');
  });

  it('maps engine staging capacity errors to a controlled retryable service response', async () => {
    const context = await createUploadTestContext();
    const lease: EngineUploadLease = {
      begin: async () => { throw new EngineClientError('ENGINE_REPORTED_FAILURE', 'private engine message', 9); },
      chunk: async () => { throw new Error('not reached'); }, finalize: async () => undefined,
      abort: async () => true, status: async (transferId) => ({ transferId, state: 'NOT_FOUND' }), release: () => undefined,
      export: async () => { throw new Error('not reached'); }, releaseFinalized: async () => true,
    };
    const app = createApp({ transfers: { service: new TransferService(context.repository, context.storage, { maxUploadBytes: 100 }),
      maxUploadBytes: 100, engineUpload: { enabled: true, service: new EngineUploadService(context.repository, 100),
        supervisor: { acquireUploadLease: () => lease } as unknown as EngineSupervisor } } });
    const bytes = Buffer.from('capacity');
    const response = await request(app).post('/api/transfers/upload/engine')
      .set('X-File-Size', String(bytes.length)).set('X-File-SHA256', createHash('sha256').update(bytes).digest('hex'))
      .attach('file', bytes, 'capacity.txt').expect(503);
    expect(response.body.errors[0].code).toBe('ENGINE_CAPACITY_EXHAUSTED');
    expect([...context.repository.rows.values()][0]?.status).toBe('FAILED');
    expect(JSON.stringify(response.body)).not.toContain('private engine message');
  });

  it('uploads a file and records a completed transfer', async () => {
    const context = await createUploadTestContext();
    const response = await request(context.app)
      .post('/api/transfers/upload')
      .attach('file', Buffer.from('relay payload'), 'sample.txt')
      .expect(201);

    expect(response.body).toMatchObject({
      success: true,
      message: 'File uploaded and verified',
      data: { originalName: 'sample.txt', sizeBytes: 13 },
    });
    expect([...context.repository.rows.values()][0]?.status).toBe('READY');
  });

  it('refreshes transfer activity while streaming and verifying a long upload', async () => {
    const context = await createUploadTestContext(100, 0);
    await request(context.app)
      .post('/api/transfers/upload')
      .attach('file', Buffer.from('heartbeat payload'), 'heartbeat.txt')
      .expect(201);
    expect(context.repository.touchStatuses).toContain('UPLOADING');
    expect(context.repository.touchStatuses).toContain('VERIFYING');
    expect([...context.repository.rows.values()][0]?.status).toBe('READY');
  });

  it('accepts a zero-byte file and stores the empty SHA-256 digest', async () => {
    const context = await createUploadTestContext();
    const response = await request(context.app)
      .post('/api/transfers/upload')
      .attach('file', Buffer.alloc(0), 'empty.txt')
      .expect(201);

    expect(response.body.data.sizeBytes).toBe(0);
    expect(response.body.data.sha256).toBe(createHash('sha256').update(Buffer.alloc(0)).digest('hex'));
  });

  it('rejects oversized uploads and removes incomplete storage files', async () => {
    const context = await createUploadTestContext(4);
    await request(context.app)
      .post('/api/transfers/upload')
      .attach('file', Buffer.from('five!'), 'large.txt')
      .expect(413);

    expect([...context.repository.rows.values()][0]?.status).toBe('FAILED');
    await expect(readdir(path.join(context.root, 'tmp'))).resolves.toEqual([]);
    await expect(readdir(path.join(context.root, 'final'))).rejects.toMatchObject({ code: 'ENOENT' });
  });

  it('accepts a Node-only upload exactly at its configured byte limit', async () => {
    const context = await createUploadTestContext(5);
    const payload = Buffer.from('12345');
    const response = await request(context.app).post('/api/transfers/upload')
      .attach('file', payload, 'limit.bin').expect(201);
    expect(response.body.data.sizeBytes).toBe(5);
    expect([...context.repository.rows.values()][0]?.status).toBe('READY');
  });

  it('rejects a request with no file', async () => {
    const context = await createUploadTestContext();
    const boundary = 'relay-empty-form';
    const response = await request(context.app)
      .post('/api/transfers/upload')
      .set('Content-Type', `multipart/form-data; boundary=${boundary}`)
      .send(`--${boundary}--\r\n`)
      .expect(400);
    expect(response.body.errors[0].code).toBe('MISSING_FILE');
    expect(context.repository.rows.size).toBe(0);
  });

  it('rejects filenames containing path components', async () => {
    const context = await createUploadTestContext();
    const boundary = 'relay-path-test';
    const multipartBody = [
      `--${boundary}`,
      'Content-Disposition: form-data; name="file"; filename="../outside.txt"',
      'Content-Type: application/octet-stream',
      '',
      'x',
      `--${boundary}--`,
      '',
    ].join('\r\n');
    const response = await request(context.app)
      .post('/api/transfers/upload')
      .set('Content-Type', `multipart/form-data; boundary=${boundary}`)
      .send(multipartBody)
      .expect(400);
    expect(response.body.errors[0].code).toBe('INVALID_FILENAME');
    expect(context.repository.rows.size).toBe(0);
  });

  it('calculates the SHA-256 digest while streaming and returns the verified value', async () => {
    const context = await createUploadTestContext();
    const payload = Buffer.from('independent digest check');
    const response = await request(context.app)
      .post('/api/transfers/upload')
      .attach('file', payload, 'digest.bin')
      .expect(201);
    const expected = createHash('sha256').update(payload).digest('hex');
    expect(response.body.data.sha256).toBe(expected);
    expect([...context.repository.rows.values()][0]?.sha256).toBe(expected);
  });

  it('writes exactly the received file size to local storage and metadata', async () => {
    const context = await createUploadTestContext();
    const payload = Buffer.from('size-check');
    await request(context.app)
      .post('/api/transfers/upload')
      .attach('file', payload, 'size.bin')
      .expect(201);
    const row = [...context.repository.rows.values()][0];
    expect(row).toBeDefined();
    const stored = await stat(path.join(context.root, 'final', row!.file.storageKey));
    expect(stored.size).toBe(payload.byteLength);
    expect(row?.sizeBytes).toBe(payload.byteLength);
  });

  it('cleans a partial file after the incoming stream fails', async () => {
    const root = await temporaryRoot();
    const storage = new LocalStorageAdapter(root);
    const storageKey = randomUUID();
    const input = Readable.from((async function* () {
      yield Buffer.from('partial bytes');
      await new Promise((resolve) => setTimeout(resolve, 20));
      throw new Error('simulated connection interruption');
    })());
    const write = storage.writeAndVerify(input, {
      storageKey,
      maxBytes: 100,
      onWritten: async () => undefined,
    });
    await expect(write).rejects.toThrow('simulated connection interruption');
    await expect(readdir(path.join(root, 'tmp'))).resolves.toEqual([]);
  });

  it('does not write a file when pending metadata insertion fails', async () => {
    const context = await createUploadTestContext();
    context.repository.failCreate = true;
    const write = vi.spyOn(context.storage, 'writeAndVerify');
    const response = await request(context.app)
      .post('/api/transfers/upload')
      .attach('file', Buffer.from('payload'), 'db-failure.txt')
      .expect(500);
    expect(response.body.message).toBe('An unexpected internal error occurred');
    expect(write).not.toHaveBeenCalled();
    await expect(readdir(path.join(context.root, 'tmp'))).rejects.toMatchObject({ code: 'ENOENT' });
  });

  it('never includes the absolute storage root in an upload response', async () => {
    const context = await createUploadTestContext();
    const response = await request(context.app)
      .post('/api/transfers/upload')
      .attach('file', Buffer.from('secret path stays local'), 'private-name.txt')
      .expect(201);
    expect(JSON.stringify(response.body)).not.toContain(context.root);
    expect(response.body.data).not.toHaveProperty('storageKey');
  });
});
