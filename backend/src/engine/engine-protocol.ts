import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import net, { type Socket } from 'node:net';

const HEADER_SIZE = 14;
const VERSION = 2;
const AUTH_DEADLINE_MS = 2_000;
const IO_DEADLINE_MS = 2_000;
export const ENGINE_TRANSFER_IO_DEADLINE_MS = 30_000;
const TRANSFER_IO_DEADLINE_MS = ENGINE_TRANSFER_IO_DEADLINE_MS;
const MAX_BUFFERED_FRAME_BYTES = 2 * (1_048_576 + HEADER_SIZE);
const CONTEXT = Buffer.from('relay-loopback-tcp', 'utf8');

export type EngineTransferStatus =
  | { readonly transferId: string; readonly state: 'NOT_FOUND' }
  | { readonly transferId: string; readonly state: 'CREATED' | 'RECEIVING' | 'READY_TO_FINALIZE' | 'FINALIZED' | 'FAILED';
      readonly expectedFileSize: bigint; readonly chunkSize: number; readonly totalChunks: bigint;
      readonly acceptedChunks: bigint; readonly lastActivityUnixMs: bigint };
export interface EngineBeginInput { readonly transferId: string; readonly fileId: string; readonly fileSize: bigint; readonly chunkSize: number; readonly totalChunks: bigint; readonly sha256: string; }
export interface EngineChunkInput { readonly transferId: string; readonly fileId: string; readonly index: bigint; readonly offset: bigint; readonly bytes: Buffer; readonly sha256: string; }
export interface EngineChunkReceipt { readonly transferId: string; readonly fileId: string; readonly index: bigint; }

export type EngineClientErrorCode = 'ENGINE_UNAVAILABLE' | 'AUTHENTICATION_FAILED' | 'REQUEST_TIMEOUT' |
  'CONNECTION_CLOSED' | 'PROTOCOL_ERROR' | 'ENGINE_REPORTED_FAILURE' | 'REQUEST_IN_PROGRESS';

export interface EngineClientErrorDiagnostics {
  readonly elapsedMs: number;
  readonly timeoutMs: number;
  readonly socketConnected: boolean;
}

export class EngineClientError extends Error {
  constructor(readonly code: EngineClientErrorCode, message: string, readonly engineCode?: number,
    readonly diagnostics?: EngineClientErrorDiagnostics) { super(message); this.name = 'EngineClientError'; }
}

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

class ByteReader {
  private buffered = Buffer.alloc(0);
  private ended = false;
  private failure: Error | undefined;
  private waiters: Array<() => void> = [];

  constructor(private readonly socket: Socket) {
    socket.on('data', (chunk: Buffer) => {
      if (chunk.length > MAX_BUFFERED_FRAME_BYTES || this.buffered.length + chunk.length > MAX_BUFFERED_FRAME_BYTES) {
        this.failure = new Error('engine frame exceeds receive buffer limit');
        socket.destroy();
        this.notify();
        return;
      }
      this.buffered = Buffer.concat([this.buffered, chunk]);
      this.notify();
    });
    socket.on('end', () => { this.ended = true; this.notify(); });
    socket.on('close', () => { this.ended = true; this.notify(); });
    socket.on('error', (error) => { this.failure = error; this.notify(); });
  }

  private notify(): void { for (const wake of this.waiters.splice(0)) wake(); }
  pause(): void { this.socket.pause(); }
  resume(): void { this.socket.resume(); }

  async readExactly(size: number, deadline: number): Promise<Buffer> {
    while (this.buffered.length < size) {
      if (this.failure) throw this.failure;
      if (this.ended) throw new Error('engine disconnected during frame receive');
      const remaining = deadline - Date.now();
      if (remaining <= 0) throw new Error('engine I/O deadline expired');
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('engine I/O deadline expired')), remaining);
        this.waiters.push(() => { clearTimeout(timer); resolve(); });
      });
    }
    const result = this.buffered.subarray(0, size);
    this.buffered = this.buffered.subarray(size);
    return result;
  }
}

function frame(opcode: number, requestId: number, payload: Uint8Array = Buffer.alloc(0)): Buffer {
  const header = Buffer.alloc(HEADER_SIZE);
  header.write('RLY1', 0, 'ascii');
  header[4] = VERSION;
  header[5] = opcode;
  header.writeUInt32BE(requestId >>> 0, 6);
  header.writeUInt32BE(payload.length, 10);
  return Buffer.concat([header, Buffer.from(payload)]);
}

function makeProof(secret: Buffer, domain: string, clientNonce: Buffer, serverNonce: Buffer): Buffer {
  const contextLength = Buffer.alloc(2);
  contextLength.writeUInt16BE(CONTEXT.length);
  const transcript = Buffer.concat([
    Buffer.from(domain, 'utf8'), Buffer.from([0, VERSION]), clientNonce, serverNonce,
    contextLength, CONTEXT,
  ]);
  return createHmac('sha256', secret).update(transcript).digest();
}

async function write(socket: Socket, bytes: Buffer, deadline: number): Promise<void> {
  if (Date.now() >= deadline) throw new Error('engine I/O deadline expired');
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('engine I/O deadline expired')), Math.max(1, deadline - Date.now()));
    socket.write(bytes, (error) => { clearTimeout(timer); if (error) reject(error); else resolve(); });
  });
}

export class EngineProtocolClient {
  private readonly clientNonces = new Set<string>();
  private readonly serverNonces = new Set<string>();

  constructor(private readonly statusIoDeadlineMs = IO_DEADLINE_MS) {}

  async connectAndAuthenticate(port: number, secret: Buffer): Promise<AuthenticatedEngineConnection> {
    if (secret.length !== 32) throw new Error('engine startup secret must contain 32 bytes');
    const socket = net.createConnection({ host: '127.0.0.1', port });
    socket.setNoDelay(true);
    const reader = new ByteReader(socket);
    try {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('engine connection deadline expired')), IO_DEADLINE_MS);
        socket.once('connect', () => { clearTimeout(timer); resolve(); });
        socket.once('error', (error) => { clearTimeout(timer); reject(error); });
      });
      const clientNonce = randomBytes(32);
      if (this.clientNonces.size >= 65_536) throw new Error('client authentication replay cache is full');
      const clientKey = createHash('sha256').update(clientNonce).digest('hex');
      if (this.clientNonces.has(clientKey)) throw new Error('client nonce repeated');
      this.clientNonces.add(clientKey);
      const id = randomBytes(4).readUInt32BE(0);
      const deadline = Date.now() + AUTH_DEADLINE_MS;
      await write(socket, frame(0x05, id, clientNonce), deadline);
      const challenge = await readFrame(reader, deadline);
      if (challenge.version !== VERSION || challenge.opcode !== 0x06 || challenge.requestId !== id || challenge.payload.length !== 64)
        throw new Error('malformed engine authentication challenge');
      const serverNonce = challenge.payload.subarray(0, 32);
      if (this.serverNonces.size >= 65_536) throw new Error('server authentication replay cache is full');
      const serverKey = createHash('sha256').update(serverNonce).digest('hex');
      if (this.serverNonces.has(serverKey)) throw new Error('server nonce replay detected');
      this.serverNonces.add(serverKey);
      const receivedServerProof = challenge.payload.subarray(32);
      const expectedServerProof = makeProof(secret, 'relay/engine-auth/server/v2', clientNonce, serverNonce);
      if (!timingSafeEqual(receivedServerProof, expectedServerProof)) throw new Error('engine authentication failed');
      await write(socket, frame(0x07, id, makeProof(secret, 'relay/node-auth/client/v2', clientNonce, serverNonce)), deadline);
      const authOk = await readFrame(reader, deadline);
      if (authOk.version !== VERSION || authOk.opcode !== 0x08 || authOk.requestId !== id || authOk.payload.length !== 32 ||
          !timingSafeEqual(authOk.payload, makeProof(secret, 'relay/engine-auth/complete/v2', clientNonce, serverNonce)))
        throw new Error('engine did not confirm mutual authentication');
      const connection = new AuthenticatedEngineConnection(socket, reader, this.statusIoDeadlineMs);
      await connection.ping();
      return connection;
    } catch (error) {
      socket.destroy();
      if (error instanceof EngineClientError) throw error;
      const message = error instanceof Error ? error.message : '';
      const code: EngineClientErrorCode = /replay|malformed|out.of.order/i.test(message) ? 'PROTOCOL_ERROR' :
        /authentication|proof/i.test(message) ? 'AUTHENTICATION_FAILED' :
        /deadline/i.test(message) ? 'REQUEST_TIMEOUT' :
        /disconnect|closed|socket|reset|pipe/i.test(message) ? 'CONNECTION_CLOSED' : 'PROTOCOL_ERROR';
      throw new EngineClientError(code, code === 'AUTHENTICATION_FAILED' ? 'engine mutual authentication failed' :
        code === 'REQUEST_TIMEOUT' ? 'engine authentication deadline expired' :
        code === 'CONNECTION_CLOSED' ? 'engine connection closed during authentication' :
        /replay/i.test(message) ? 'engine authentication replay rejected' :
        'engine authentication protocol failed (malformed or out-of-order response)');
    }
  }
}

async function readFrame(reader: ByteReader, deadline: number): Promise<{version: number; opcode: number; requestId: number; payload: Buffer}> {
  const header = await reader.readExactly(HEADER_SIZE, deadline);
  if (header.toString('ascii', 0, 4) !== 'RLY1') throw new Error('invalid engine frame magic');
  const length = header.readUInt32BE(10);
  if (length > 1_048_576) throw new Error('engine frame payload exceeds limit');
  return { version: header[4]!, opcode: header[5]!, requestId: header.readUInt32BE(6),
    payload: await reader.readExactly(length, deadline) };
}

export class AuthenticatedEngineConnection {
  private requestId = 1;
  private busy = false;
  constructor(private readonly socket: Socket, private readonly reader: ByteReader,
    private readonly statusIoDeadlineMs = IO_DEADLINE_MS) {}

  async ping(): Promise<void> { await this.withExclusive(() => this.exchange(0x01, 0x02), IO_DEADLINE_MS); }

  async shutdown(): Promise<void> {
    await this.withExclusive(async () => {
      await this.exchange(0x04, 0x04);
      this.socket.end();
    }, IO_DEADLINE_MS);
  }

  async getTransferStatus(transferId: string): Promise<EngineTransferStatus> {
    if (!UUID_PATTERN.test(transferId)) throw new EngineClientError('PROTOCOL_ERROR', 'transfer ID must be a UUID');
    const normalizedId = transferId.toLowerCase();
    return this.withExclusive(async () => {
      const payload = Buffer.alloc(38);
      payload.writeUInt16BE(36, 0);
      Buffer.from(normalizedId, 'ascii').copy(payload, 2);
      const response = await this.exchange(0x19, undefined, payload, this.statusIoDeadlineMs);
      if (response.opcode === 0x16) {
        decodeTransferError(response.payload);
        throw new EngineClientError('ENGINE_REPORTED_FAILURE', 'engine rejected the transfer status request');
      }
      if (response.opcode !== 0x1a) throw new EngineClientError('PROTOCOL_ERROR', 'unexpected engine response opcode');
      return decodeTransferStatus(response.payload, normalizedId);
    }, this.statusIoDeadlineMs);
  }

  async beginTransfer(input: EngineBeginInput): Promise<void> {
    validateTransferIdentity(input.transferId, input.fileId);
    if (input.fileSize <= 0n || input.chunkSize <= 0 || input.totalChunks <= 0n ||
        (input.fileSize - 1n) / BigInt(input.chunkSize) + 1n !== input.totalChunks || !/^[a-f0-9]{64}$/i.test(input.sha256))
      throw new EngineClientError('PROTOCOL_ERROR', 'invalid BEGIN_TRANSFER metadata');
    const payload = Buffer.concat([stringField(input.transferId), stringField(input.fileId), u64(input.fileSize),
      u32(input.chunkSize), u64(input.totalChunks), Buffer.from([1]), stringField(input.sha256.toLowerCase())]);
    await this.withExclusive(async () => {
      const response = await this.exchange(0x10, undefined, payload, TRANSFER_IO_DEADLINE_MS);
      if (response.opcode === 0x16) throw engineFailure(response.payload);
      if (response.opcode !== 0x11) throw new EngineClientError('PROTOCOL_ERROR', 'unexpected BEGIN_TRANSFER response');
      const reader = new PayloadReader(response.payload);
      const transferId = reader.string(36).toLowerCase(); const fileId = reader.string(36).toLowerCase();
      const chunkSize = reader.u32(); const totalChunks = reader.u64(); const state = reader.u8();
      if (transferId !== input.transferId.toLowerCase() || fileId !== input.fileId.toLowerCase() ||
          chunkSize !== input.chunkSize || totalChunks !== input.totalChunks || ![1, 2, 3, 4].includes(state) || !reader.done())
        throw new EngineClientError('PROTOCOL_ERROR', 'BEGIN_TRANSFER acknowledgement does not match request');
    }, TRANSFER_IO_DEADLINE_MS);
  }

  async sendChunk(input: EngineChunkInput): Promise<EngineChunkReceipt> {
    validateTransferIdentity(input.transferId, input.fileId);
    if (input.bytes.length === 0 || input.bytes.length > 524_288 || !/^[a-f0-9]{64}$/i.test(input.sha256))
      throw new EngineClientError('PROTOCOL_ERROR', 'invalid CHUNK_DATA metadata');
    const payload = Buffer.concat([stringField(input.transferId), stringField(input.fileId), u64(input.index), u64(input.offset),
      u32(input.bytes.length), stringField(input.sha256.toLowerCase()), input.bytes]);
    return this.withExclusive(async () => {
      const response = await this.exchange(0x12, undefined, payload, TRANSFER_IO_DEADLINE_MS);
      if (response.opcode === 0x16) throw engineFailure(response.payload);
      if (response.opcode !== 0x13) throw new EngineClientError('PROTOCOL_ERROR', 'unexpected CHUNK_DATA response');
      const reader = new PayloadReader(response.payload);
      const transferId = reader.string(36); const fileId = reader.string(36); const index = reader.u64();
      const accepted = reader.u8(); const errorCode = reader.u16();
      if (!reader.done() || transferId.toLowerCase() !== input.transferId.toLowerCase() ||
          fileId.toLowerCase() !== input.fileId.toLowerCase() || index !== input.index || accepted !== 1 || errorCode !== 0)
        throw new EngineClientError('PROTOCOL_ERROR', 'CHUNK_ACK does not match the sent chunk');
      return { transferId, fileId, index };
    }, TRANSFER_IO_DEADLINE_MS);
  }

  async finalizeTransfer(transferId: string, fileId: string): Promise<void> {
    validateTransferIdentity(transferId, fileId);
    const payload = Buffer.concat([stringField(transferId), stringField(fileId)]);
    await this.withExclusive(async () => {
      const response = await this.exchange(0x14, undefined, payload, TRANSFER_IO_DEADLINE_MS);
      if (response.opcode === 0x16) throw engineFailure(response.payload);
      if (response.opcode !== 0x15) throw new EngineClientError('PROTOCOL_ERROR', 'unexpected FINALIZE_TRANSFER response');
      const reader = new PayloadReader(response.payload);
      if (reader.string(36).toLowerCase() !== transferId.toLowerCase() || reader.string(36).toLowerCase() !== fileId.toLowerCase() ||
          reader.u8() !== 1 || reader.u64() !== 0n || !reader.done())
        throw new EngineClientError('PROTOCOL_ERROR', 'FINALIZE_TRANSFER was not confirmed');
    }, TRANSFER_IO_DEADLINE_MS);
  }

  async abortTransfer(transferId: string, fileId: string): Promise<boolean> {
    validateTransferIdentity(transferId, fileId);
    const payload = Buffer.concat([stringField(transferId), stringField(fileId)]);
    return this.withExclusive(async () => {
      const response = await this.exchange(0x17, undefined, payload, TRANSFER_IO_DEADLINE_MS);
      if (response.opcode === 0x16) throw engineFailure(response.payload);
      if (response.opcode !== 0x18) throw new EngineClientError('PROTOCOL_ERROR', 'unexpected ABORT_TRANSFER response');
      const reader = new PayloadReader(response.payload);
      if (reader.string(36).toLowerCase() !== transferId.toLowerCase() || reader.string(36).toLowerCase() !== fileId.toLowerCase())
        throw new EngineClientError('PROTOCOL_ERROR', 'ABORT_TRANSFER acknowledgement identity mismatch');
      const removed = reader.u8(); if (removed > 1 || !reader.done()) throw new EngineClientError('PROTOCOL_ERROR', 'malformed ABORT_TRANSFER acknowledgement');
      return removed === 1;
    }, TRANSFER_IO_DEADLINE_MS);
  }

  async exportTransfer(transferId: string, fileId: string,
    onMetadata: (value: { transferId: string; fileId: string; sizeBytes: bigint; chunkSize: number; sha256: string }) => Promise<void>,
    onChunk: (bytes: Buffer) => Promise<void>): Promise<void> {
    validateTransferIdentity(transferId, fileId);
    const expectedTransfer = transferId.toLowerCase(); const expectedFile = fileId.toLowerCase();
    const payload = Buffer.concat([stringField(expectedTransfer), stringField(expectedFile)]);
    await this.withExclusive(async () => {
      const deadline = Date.now() + TRANSFER_IO_DEADLINE_MS * 30;
      const id = this.requestId++ >>> 0;
      await write(this.socket, frame(0x1b, id, payload), deadline);
      const metaFrame = await readFrame(this.reader, deadline);
      if (metaFrame.version !== VERSION || metaFrame.requestId !== id) throw new Error('export metadata frame mismatch');
      if (metaFrame.opcode === 0x16) throw engineFailure(metaFrame.payload);
      if (metaFrame.opcode !== 0x1c) throw new Error('unexpected export metadata opcode');
      const meta = new PayloadReader(metaFrame.payload);
      const transfer = meta.string(36).toLowerCase(); const file = meta.string(36).toLowerCase();
      const sizeBytes = meta.u64(); const chunkSize = meta.u32(); const sha256 = meta.string(64).toLowerCase();
      if (!meta.done() || transfer !== expectedTransfer || file !== expectedFile || sizeBytes <= 0n ||
          chunkSize <= 0 || chunkSize > 524_288 || !/^[a-f0-9]{64}$/.test(sha256))
        throw new Error('invalid export metadata');
      await onMetadata({ transferId: transfer, fileId: file, sizeBytes, chunkSize, sha256 });
      let offset = 0n;
      while (offset < sizeBytes) {
        const packet = await readFrame(this.reader, deadline);
        if (packet.version !== VERSION || packet.requestId !== id) throw new Error('export chunk frame mismatch');
        if (packet.opcode === 0x16) throw engineFailure(packet.payload);
        if (packet.opcode !== 0x1d) throw new Error('unexpected export data opcode');
        const reader = new PayloadReader(packet.payload);
        const chunkTransfer = reader.string(36).toLowerCase(); const chunkFile = reader.string(36).toLowerCase();
        const chunkOffset = reader.u64(); const length = reader.u32();
        const expectedLength = Number((sizeBytes - offset) < BigInt(chunkSize) ? sizeBytes - offset : BigInt(chunkSize));
        if (chunkTransfer !== expectedTransfer || chunkFile !== expectedFile || chunkOffset !== offset ||
            length !== expectedLength || length === 0 || reader.remaining() !== length)
          throw new Error('export chunk ordering, identity, or length is invalid');
        const bytes = reader.raw(length);
        if (!reader.done()) throw new Error('trailing export chunk bytes');
        this.reader.pause();
        try { await onChunk(bytes); } finally { this.reader.resume(); }
        offset += BigInt(length);
      }
      const complete = await readFrame(this.reader, deadline);
      if (complete.version !== VERSION || complete.requestId !== id || complete.opcode !== 0x1e)
        throw new Error('export completion frame is missing or unexpected');
      const done = new PayloadReader(complete.payload);
      if (done.string(36).toLowerCase() !== expectedTransfer || done.string(36).toLowerCase() !== expectedFile ||
          done.u64() !== sizeBytes || done.string(64).toLowerCase() !== sha256 || !done.done())
        throw new Error('export completion metadata does not match its header');
      const ackPayload = Buffer.concat([stringField(expectedTransfer), stringField(expectedFile), u64(sizeBytes), stringField(sha256)]);
      await write(this.socket, frame(0x21, id, ackPayload), deadline);
      const ack = await readFrame(this.reader, deadline);
      if (ack.version !== VERSION || ack.requestId !== id || ack.opcode !== 0x22 || !ack.payload.equals(ackPayload))
        throw new Error('engine did not confirm the export completion acknowledgement');
    }, TRANSFER_IO_DEADLINE_MS * 30);
  }

  async releaseFinalized(transferId: string, fileId: string): Promise<boolean> {
    validateTransferIdentity(transferId, fileId);
    const transfer = transferId.toLowerCase(); const file = fileId.toLowerCase();
    const payload = Buffer.concat([stringField(transfer), stringField(file)]);
    return this.withExclusive(async () => {
      const response = await this.exchange(0x1f, undefined, payload, TRANSFER_IO_DEADLINE_MS);
      if (response.opcode === 0x16) throw engineFailure(response.payload);
      if (response.opcode !== 0x20) throw new Error('unexpected RELEASE_FINALIZED response');
      const reader = new PayloadReader(response.payload);
      if (reader.string(36).toLowerCase() !== transfer || reader.string(36).toLowerCase() !== file)
        throw new Error('RELEASE_FINALIZED acknowledgement identity mismatch');
      const removed = reader.u8();
      if (removed !== 1 || !reader.done()) throw new Error('RELEASE_FINALIZED was not confirmed');
      return true;
    }, TRANSFER_IO_DEADLINE_MS);
  }

  destroy(): void { this.socket.destroy(); }
  get connected(): boolean { return !this.socket.destroyed; }
  onDisconnect(callback: () => void): void {
    if (this.socket.destroyed) { queueMicrotask(callback); return; }
    this.socket.once('close', callback);
  }

  private async exchange(opcode: number, expected: number | undefined, payload = Buffer.alloc(0), timeoutMs = IO_DEADLINE_MS):
    Promise<{ opcode: number; payload: Buffer }> {
    if (!this.connected) throw new EngineClientError('CONNECTION_CLOSED', 'authenticated engine connection is closed');
    const id = this.requestId++ >>> 0;
    const deadline = Date.now() + timeoutMs;
    await write(this.socket, frame(opcode, id, payload), deadline);
    const response = await readFrame(this.reader, deadline);
    if (response.version !== VERSION || response.requestId !== id || (expected !== undefined && response.opcode !== expected) ||
        (expected !== undefined && response.payload.length !== 0))
      throw new EngineClientError('PROTOCOL_ERROR', 'unexpected engine response or request ID');
    return response;
  }

  private async withExclusive<T>(action: () => Promise<T>, timeoutMs = IO_DEADLINE_MS): Promise<T> {
    if (this.busy) throw new EngineClientError('REQUEST_IN_PROGRESS', 'an engine request is already in progress');
    this.busy = true;
    const startedAt = Date.now();
    try { return await action(); }
    catch (error) {
      if (!(error instanceof EngineClientError) || error.code !== 'ENGINE_REPORTED_FAILURE') this.socket.destroy();
      const diagnostics = { elapsedMs: Date.now() - startedAt, timeoutMs,
        socketConnected: !this.socket.destroyed };
      if (error instanceof EngineClientError)
        throw new EngineClientError(error.code, error.message, error.engineCode, error.diagnostics ?? diagnostics);
      const message = error instanceof Error ? error.message : '';
      const code: EngineClientErrorCode = /deadline/i.test(message) ? 'REQUEST_TIMEOUT' :
        /disconnect|closed|socket|reset|pipe/i.test(message) ? 'CONNECTION_CLOSED' : 'PROTOCOL_ERROR';
      throw new EngineClientError(code, code === 'REQUEST_TIMEOUT' ? 'engine request deadline expired' :
        code === 'CONNECTION_CLOSED' ? 'engine connection closed during request' : 'engine protocol request failed', undefined, diagnostics);
    } finally { this.busy = false; }
  }
}

function validateTransferIdentity(transferId: string, fileId: string): void {
  if (!UUID_PATTERN.test(transferId) || !UUID_PATTERN.test(fileId)) throw new EngineClientError('PROTOCOL_ERROR', 'transfer and file IDs must be UUIDs');
}
function stringField(value: string): Buffer {
  const data = Buffer.from(value, 'utf8'); const length = Buffer.alloc(2);
  if (data.length > 0xffff) throw new EngineClientError('PROTOCOL_ERROR', 'engine string field is too long');
  length.writeUInt16BE(data.length); return Buffer.concat([length, data]);
}
function u32(value: number): Buffer { const out = Buffer.alloc(4); out.writeUInt32BE(value); return out; }
function u64(value: bigint): Buffer {
  if (value < 0n || value > 0xffff_ffff_ffff_ffffn) throw new EngineClientError('PROTOCOL_ERROR', 'engine integer is out of range');
  const out = Buffer.alloc(8); out.writeBigUInt64BE(value); return out;
}
class PayloadReader {
  private offset = 0;
  constructor(private readonly payload: Buffer) {}
  private take(size: number): Buffer {
    if (this.offset + size > this.payload.length) throw new EngineClientError('PROTOCOL_ERROR', 'truncated engine response payload');
    const result = this.payload.subarray(this.offset, this.offset + size); this.offset += size; return result;
  }
  string(maxLength = 0xffff): string { const length = this.u16(); if (length > maxLength) throw new EngineClientError('PROTOCOL_ERROR', 'engine response string exceeds limit'); return this.take(length).toString('utf8'); }
  u8(): number { return this.take(1)[0]!; }
  u16(): number { return this.take(2).readUInt16BE(0); }
  u32(): number { return this.take(4).readUInt32BE(0); }
  u64(): bigint { return this.take(8).readBigUInt64BE(0); }
  raw(size: number): Buffer { return this.take(size); }
  remaining(): number { return this.payload.length - this.offset; }
  done(): boolean { return this.offset === this.payload.length; }
}
function engineFailure(payload: Buffer): EngineClientError {
  try {
    const reader = new PayloadReader(payload); const code = reader.u16(); reader.string();
    if (!reader.done() || code < 1 || code > 12) throw new Error('invalid engine error');
    return new EngineClientError('ENGINE_REPORTED_FAILURE', 'engine rejected transfer operation', code);
  } catch { return new EngineClientError('PROTOCOL_ERROR', 'malformed engine error response'); }
}

function decodeTransferStatus(payload: Buffer, expectedId: string): EngineTransferStatus {
  if (payload.length !== 75 || payload.readUInt16BE(0) !== 36) throw new EngineClientError('PROTOCOL_ERROR', 'malformed transfer status response');
  const transferId = payload.toString('ascii', 2, 38);
  if (transferId.toLowerCase() !== expectedId || !UUID_PATTERN.test(transferId))
    throw new EngineClientError('PROTOCOL_ERROR', 'transfer status UUID mismatch');
  const code = payload[38]!;
  if (code === 0) {
    if (!payload.subarray(39).equals(Buffer.alloc(36))) throw new EngineClientError('PROTOCOL_ERROR', 'NOT_FOUND response contains metadata');
    return { transferId, state: 'NOT_FOUND' };
  }
  const names = ['', 'CREATED', 'RECEIVING', 'READY_TO_FINALIZE', 'FINALIZED', 'FAILED'] as const;
  const state = names[code];
  const expectedFileSize = payload.readBigUInt64BE(39);
  const chunkSize = payload.readUInt32BE(47);
  const totalChunks = payload.readBigUInt64BE(51);
  const acceptedChunks = payload.readBigUInt64BE(59);
  if (!state) throw new EngineClientError('PROTOCOL_ERROR', 'unknown transfer state');
  const lastActivityUnixMs = payload.readBigUInt64BE(67);
  if (expectedFileSize === 0n || chunkSize === 0 || totalChunks === 0n || acceptedChunks > totalChunks || lastActivityUnixMs === 0n ||
      (expectedFileSize - 1n) / BigInt(chunkSize) + 1n !== totalChunks ||
      (state === 'CREATED' && acceptedChunks !== 0n) ||
      (state === 'RECEIVING' && (acceptedChunks === 0n || acceptedChunks >= totalChunks)) ||
      ((state === 'READY_TO_FINALIZE' || state === 'FINALIZED') && acceptedChunks !== totalChunks) ||
      (state === 'FAILED' && acceptedChunks !== 0n))
    throw new EngineClientError('PROTOCOL_ERROR', 'transfer status fields are outside valid ranges');
  return { transferId, state, expectedFileSize, chunkSize, totalChunks, acceptedChunks, lastActivityUnixMs };
}

function decodeTransferError(payload: Buffer): { code: number } {
  const code = payload.length >= 2 ? payload.readUInt16BE(0) : 0;
  if (payload.length < 4 || code < 1 || code > 12 || payload.readUInt16BE(2) !== payload.length - 4)
    throw new EngineClientError('PROTOCOL_ERROR', 'malformed engine error response');
  return { code };
}
