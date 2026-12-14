import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Readable } from 'node:stream';
import request from 'supertest';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createApp } from '../src/app';
import type { PublicShareFile, ShareLinkRecord, ShareLinkRepository } from '../src/modules/transfers/share-link.repository';
import { ShareLinkService } from '../src/modules/transfers/share-link.service';
import { generateOpaqueToken } from '../src/modules/transfers/token';
import { LocalStorageAdapter } from '../src/storage/local-storage.adapter';
import { AppError } from '../src/utils/app-error';

const TOKEN = randomBytes(32).toString('base64url');
const MANAGEMENT = randomBytes(32).toString('base64url');
const TRANSFER_ID = 'e8bf29e3-765a-40c0-97cc-4b0b90082218';
const LINK_ID = 'b87a79f4-8c06-4314-9722-cd7bfb16b476';
const PAYLOAD = Buffer.from('Relay range download bytes');
const HASH = createHash('sha256').update(PAYLOAD).digest('hex');
const STORAGE_KEY = randomUUID();

function binaryParser(response: NodeJS.ReadableStream, callback: (error: Error | null, body?: Buffer) => void): void {
  const chunks: Buffer[] = [];
  response.on('data', (chunk: Buffer | string) => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
  response.on('end', () => callback(null, Buffer.concat(chunks)));
  response.on('error', (error: Error) => callback(error));
}

class MemoryShareRepository implements ShareLinkRepository {
  readonly tokenHashes = new Map<string, string>();
  readonly links = new Map<string, ShareLinkRecord>();
  readonly rawToHash = new Map<string, string>();
  managementHash: string | null;
  share: PublicShareFile | null = null;
  transferReady = true;
  transferExpired = false;
  transferExpiresAt = new Date(Date.now() + 10 * 24 * 60 * 60 * 1000);
  private createTail: Promise<void> = Promise.resolve();

  constructor() {
    this.managementHash = createHash('sha256').update(MANAGEMENT).digest('hex');
    this.share = {
      shareLinkId: LINK_ID, fileId: 'file', storageKey: STORAGE_KEY, originalName: 'hello.txt',
      mimeType: 'text/plain', sizeBytes: PAYLOAD.length, sha256: HASH,
      expiresAt: new Date(Date.now() + 60_000).toISOString(),
    };
  }

  async getManagementTokenHash(id: string) { return id === TRANSFER_ID ? this.managementHash : null; }
  async createShareLink(transferId: string, tokenHash: string): Promise<ShareLinkRecord> {
    const previous = this.createTail;
    let release!: () => void;
    this.createTail = new Promise<void>((resolve) => { release = resolve; });
    await previous;
    try {
      if (!this.transferReady || this.transferExpired || this.transferExpiresAt.getTime() <= Date.now()) {
        throw new AppError('Transfer is unavailable for sharing', 409, 'TRANSFER_NOT_SHAREABLE');
      }
      const now = Date.now();
      for (const [id, link] of this.links) {
        if (link.transferId === transferId && link.revokedAt === null && Date.parse(link.expiresAt) <= now) {
          this.links.set(id, { ...link, revokedAt: new Date(now).toISOString(), status: 'expired' });
        }
      }
      const active = [...this.links.values()].some((link) => link.transferId === transferId && link.revokedAt === null && Date.parse(link.expiresAt) > now);
      if (active) throw new AppError('This transfer already has an active share link', 409, 'ACTIVE_SHARE_EXISTS');
      const createdAt = new Date(now).toISOString();
      const expiresAt = new Date(Math.min(now + 7 * 24 * 60 * 60 * 1000, this.transferExpiresAt.getTime())).toISOString();
      const row = { id: this.links.size === 0 ? LINK_ID : randomUUID(), transferId, createdAt, expiresAt, revokedAt: null, status: 'active' as const };
      this.links.set(row.id, row);
      this.tokenHashes.set(tokenHash, row.id);
      return row;
    } finally {
      release();
    }
  }
  async listShareLinks(transferId: string) { return [...this.links.values()].filter((row) => row.transferId === transferId); }
  async revokeShareLink(transferId: string, id: string) {
    const row = this.links.get(id);
    if (!row || row.transferId !== transferId) return null;
    const revoked = { ...row, revokedAt: row.revokedAt ?? new Date().toISOString(), status: 'revoked' as const };
    this.links.set(id, revoked);
    return revoked;
  }
  async findPublicShare(tokenHash: string) {
    const id = this.tokenHashes.get(tokenHash);
    const row = id ? this.links.get(id) : undefined;
    if (!row || row.revokedAt || row.status !== 'active' || Date.parse(row.expiresAt) <= Date.now() ||
      !this.transferReady || this.transferExpired || this.transferExpiresAt.getTime() <= Date.now() || !this.share ||
      Date.parse(this.share.expiresAt) <= Date.now()) return null;
    return { ...this.share, expiresAt: new Date(Math.min(Date.parse(row.expiresAt), this.transferExpiresAt.getTime())).toISOString() };
  }
}

const roots: string[] = [];
async function context(tokenFactory: () => string = () => TOKEN) {
  const root = await mkdtemp(path.join(os.tmpdir(), 'relay-share-test-'));
  roots.push(root);
  const storage = new LocalStorageAdapter(root);
  await storage.writeAndVerify(Readable.from([PAYLOAD]), { storageKey: STORAGE_KEY, maxBytes: 1000, onWritten: async () => undefined });
  const repository = new MemoryShareRepository();
  const service = new ShareLinkService(repository, 'http://localhost:5173', tokenFactory);
  const app = createApp({
    health: { checkDatabaseHealth: async () => ({ ok: true, latencyMs: 1 }), environment: 'test' },
    shares: { service, storage, repository },
  });
  return { app, repository, storage, root };
}

afterEach(async () => {
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
  vi.restoreAllMocks();
});

describe('secure share links and downloads', () => {
  it('generates canonical URL-safe tokens with at least 256 bits of random data', () => {
    const first = generateOpaqueToken();
    const second = generateOpaqueToken();
    expect(first).toMatch(/^[A-Za-z0-9_-]{43}$/);
    expect(Buffer.from(first, 'base64url')).toHaveLength(32);
    expect(second).not.toBe(first);
  });

  it('creates a high-entropy URL token while persisting only its SHA-256 hash', async () => {
    const { app, repository } = await context();
    const response = await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`).set('Authorization', `Bearer ${MANAGEMENT}`).expect(201);
    const raw = TOKEN;
    const digest = createHash('sha256').update(raw).digest('hex');
    expect(response.body.data.url).toBe(`http://localhost:5173/share/${raw}`);
    expect(repository.tokenHashes.has(digest)).toBe(true);
    expect([...repository.tokenHashes.keys()]).not.toContain(raw);
    expect(response.body.data).not.toHaveProperty('tokenHash');
    expect(Buffer.from(raw, 'base64url')).toHaveLength(32);
  });

  it('blocks a second link while the existing link is active', async () => {
    const tokens = [TOKEN, randomBytes(32).toString('base64url')];
    const { app } = await context(() => tokens.shift()!);
    await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`).set('Authorization', `Bearer ${MANAGEMENT}`).expect(201);
    const conflict = await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`).set('Authorization', `Bearer ${MANAGEMENT}`).expect(409);
    expect(conflict.body.errors[0].code).toBe('ACTIVE_SHARE_EXISTS');
  });

  it('allows a replacement after an unrevoked link expires and keeps the old link unavailable', async () => {
    const replacementToken = randomBytes(32).toString('base64url');
    const tokens = [TOKEN, replacementToken];
    const { app, repository } = await context(() => tokens.shift()!);
    await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`).set('Authorization', `Bearer ${MANAGEMENT}`).expect(201);
    const expired = repository.links.get(LINK_ID)!;
    repository.links.set(LINK_ID, { ...expired, expiresAt: new Date(Date.now() - 1000).toISOString() });
    const response = await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`)
      .set('Authorization', `Bearer ${MANAGEMENT}`).expect(201);
    expect(response.body.data.url).toContain(replacementToken);
    await request(app).get(`/api/share/${TOKEN}`).expect(404);
    expect(repository.links.get(LINK_ID)?.status).toBe('expired');
  });

  it('allows a replacement after revocation while the revoked link stays unavailable', async () => {
    const replacementToken = randomBytes(32).toString('base64url');
    const tokens = [TOKEN, replacementToken];
    const { app, repository } = await context(() => tokens.shift()!);
    const first = await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`)
      .set('Authorization', `Bearer ${MANAGEMENT}`).expect(201);
    await request(app).delete(`/api/transfers/${TRANSFER_ID}/share-links/${first.body.data.id}`)
      .set('Authorization', `Bearer ${MANAGEMENT}`).expect(200);
    const replacement = await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`)
      .set('Authorization', `Bearer ${MANAGEMENT}`).expect(201);
    expect(replacement.body.data.url).toContain(replacementToken);
    await request(app).get(`/api/share/${TOKEN}`).expect(404);
    expect(repository.links.size).toBe(2);
  });

  it('caps replacement expiry at the transfer expiry', async () => {
    const { app, repository } = await context();
    repository.transferExpiresAt = new Date(Date.now() + 60_000);
    const response = await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`)
      .set('Authorization', `Bearer ${MANAGEMENT}`).expect(201);
    expect(Date.parse(response.body.data.expiresAt)).toBeLessThanOrEqual(repository.transferExpiresAt.getTime());
  });

  it('serializes concurrent creates so only one active link is inserted', async () => {
    const tokens = [randomBytes(32).toString('base64url'), randomBytes(32).toString('base64url')];
    const { app, repository } = await context(() => tokens.shift()!);
    const create = () => request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`)
      .set('Authorization', `Bearer ${MANAGEMENT}`);
    const [first, second] = await Promise.all([create(), create()]);
    expect([first.status, second.status].sort()).toEqual([201, 409]);
    expect([...repository.links.values()].filter((link) => link.status === 'active')).toHaveLength(1);
  });

  it('requires the bearer management capability and does not accept query credentials', async () => {
    const { app } = await context();
    await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links?managementToken=${MANAGEMENT}`).expect(401);
    await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`).set('Authorization', 'Bearer invalid').expect(401);
    await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`).set('Authorization', `Bearer ${'C'.repeat(43)}`).expect(404);
  });

  it('lists without token/hash and revokes safely, including repeated revocation', async () => {
    const { app } = await context();
    await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`).set('Authorization', `Bearer ${MANAGEMENT}`).expect(201);
    const listing = await request(app).get(`/api/transfers/${TRANSFER_ID}/share-links`).set('Authorization', `Bearer ${MANAGEMENT}`).expect(200);
    expect(JSON.stringify(listing.body)).not.toContain(TOKEN);
    expect(JSON.stringify(listing.body)).not.toContain(createHash('sha256').update(TOKEN).digest('hex'));
    const revoke = () => request(app).delete(`/api/transfers/${TRANSFER_ID}/share-links/${LINK_ID}`).set('Authorization', `Bearer ${MANAGEMENT}`);
    expect((await revoke().expect(200)).body.data.status).toBe('revoked');
    await revoke().expect(200);
    await request(app).get(`/api/share/${TOKEN}`).expect(404);
  });

  it('streams full, bounded, open-ended and suffix downloads with correct headers', async () => {
    const { app } = await context();
    await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`).set('Authorization', `Bearer ${MANAGEMENT}`).expect(201);
    const full = await request(app).get(`/api/share/${TOKEN}`).buffer(true).parse(binaryParser).expect(200);
    expect(full.body).toEqual(PAYLOAD);
    expect(full.headers['accept-ranges']).toBe('bytes');
    expect(full.headers['content-disposition']).toContain('attachment; filename="hello.txt"');
    const bounded = await request(app).get(`/api/share/${TOKEN}`).set('Range', 'bytes=1-4').buffer(true).parse(binaryParser).expect(206);
    expect(bounded.body).toEqual(PAYLOAD.subarray(1, 5));
    expect(bounded.headers['content-range']).toBe(`bytes 1-4/${PAYLOAD.length}`);
    expect((await request(app).get(`/api/share/${TOKEN}`).set('Range', 'bytes=3-').buffer(true).parse(binaryParser).expect(206)).body).toEqual(PAYLOAD.subarray(3));
    expect((await request(app).get(`/api/share/${TOKEN}`).set('Range', 'bytes=-5').buffer(true).parse(binaryParser).expect(206)).body).toEqual(PAYLOAD.subarray(-5));
  });

  it('rejects unsatisfiable ranges, ignores multiple ranges with a full response, and supports HEAD', async () => {
    const { app } = await context();
    await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`).set('Authorization', `Bearer ${MANAGEMENT}`).expect(201);
    const invalid = await request(app).get(`/api/share/${TOKEN}`).set('Range', `bytes=${PAYLOAD.length}-`).expect(416);
    expect(invalid.headers['content-range']).toBe(`bytes */${PAYLOAD.length}`);
    expect((await request(app).get(`/api/share/${TOKEN}`).set('Range', 'bytes=0-1,3-4').buffer(true).parse(binaryParser).expect(200)).body).toEqual(PAYLOAD);
    const head = await request(app).head(`/api/share/${TOKEN}`).expect(200);
    expect(head.headers['content-length']).toBe(String(PAYLOAD.length));
  });

  it('returns generic unavailable errors for invalid, expired, revoked, expired transfer, and not-ready transfer', async () => {
    const { app, repository } = await context();
    await request(app).get(`/api/share/${'!'.repeat(43)}`).expect(400);
    await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`).set('Authorization', `Bearer ${MANAGEMENT}`).expect(201);
    repository.share = { ...repository.share!, expiresAt: new Date(Date.now() - 1000).toISOString() };
    await request(app).get(`/api/share/${TOKEN}`).expect(404);
    repository.share = { ...repository.share!, expiresAt: new Date(Date.now() + 60_000).toISOString() };
    repository.transferExpired = true;
    await request(app).get(`/api/share/${TOKEN}`).expect(404);
    repository.transferExpired = false;
    repository.transferReady = false;
    await request(app).get(`/api/share/${TOKEN}`).expect(404);
  });

  it('hides storage paths for missing files and traversal keys', async () => {
    const { app, repository } = await context();
    await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`).set('Authorization', `Bearer ${MANAGEMENT}`).expect(201);
    repository.share = { ...repository.share!, storageKey: randomUUID() };
    const missing = await request(app).get(`/api/share/${TOKEN}/info`).expect(404);
    expect(JSON.stringify(missing.body)).not.toContain('relay-share-test');
    repository.share = { ...repository.share!, storageKey: '../outside.txt' };
    const traversal = await request(app).get(`/api/share/${TOKEN}/info`).expect(404);
    expect(JSON.stringify(traversal.body)).not.toContain('outside.txt');
    expect(JSON.stringify(traversal.body)).not.toContain('relay-share-test');
  });

  it('supports zero-byte files and HEAD without a body', async () => {
    const { app, repository, storage } = await context();
    const emptyKey = randomUUID();
    await storage.writeAndVerify(Readable.from([]), { storageKey: emptyKey, maxBytes: 1000, onWritten: async () => undefined });
    repository.share = { ...repository.share!, storageKey: emptyKey, sizeBytes: 0, sha256: createHash('sha256').update(Buffer.alloc(0)).digest('hex') };
    await request(app).post(`/api/transfers/${TRANSFER_ID}/share-links`).set('Authorization', `Bearer ${MANAGEMENT}`).expect(201);
    const get = await request(app).get(`/api/share/${TOKEN}`).buffer(true).parse(binaryParser).expect(200);
    expect(get.body).toEqual(Buffer.alloc(0));
    expect(get.headers['content-length']).toBe('0');
    const head = await request(app).head(`/api/share/${TOKEN}`).expect(200);
    expect(head.headers['content-length']).toBe('0');
  });
});
