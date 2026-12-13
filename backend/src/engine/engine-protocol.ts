import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import net, { type Socket } from 'node:net';

const HEADER_SIZE = 14;
const VERSION = 2;
const AUTH_DEADLINE_MS = 2_000;
const IO_DEADLINE_MS = 2_000;
const MAX_BUFFERED_FRAME_BYTES = 1_048_576 + HEADER_SIZE;
const CONTEXT = Buffer.from('relay-loopback-tcp', 'utf8');

export type EngineTransferStatus =
  | { readonly transferId: string; readonly state: 'NOT_FOUND' }
  | { readonly transferId: string; readonly state: 'CREATED' | 'RECEIVING' | 'READY_TO_FINALIZE' | 'FINALIZED' | 'FAILED';
      readonly expectedFileSize: bigint; readonly chunkSize: number; readonly totalChunks: bigint;
      readonly acceptedChunks: bigint; readonly lastActivityUnixMs: bigint };

export type EngineClientErrorCode = 'ENGINE_UNAVAILABLE' | 'AUTHENTICATION_FAILED' | 'REQUEST_TIMEOUT' |
  'CONNECTION_CLOSED' | 'PROTOCOL_ERROR' | 'ENGINE_REPORTED_FAILURE' | 'REQUEST_IN_PROGRESS';

export class EngineClientError extends Error {
  constructor(readonly code: EngineClientErrorCode, message: string) { super(message); this.name = 'EngineClientError'; }
}

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

class ByteReader {
  private buffered = Buffer.alloc(0);
  private ended = false;
  private failure: Error | undefined;
  private waiters: Array<() => void> = [];

  constructor(socket: Socket) {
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
      const connection = new AuthenticatedEngineConnection(socket, reader);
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
  constructor(private readonly socket: Socket, private readonly reader: ByteReader) {}

  async ping(): Promise<void> { await this.exchange(0x01, 0x02); }

  async shutdown(): Promise<void> {
    await this.withExclusive(async () => {
      await this.exchange(0x04, 0x04);
      this.socket.end();
    });
  }

  async getTransferStatus(transferId: string): Promise<EngineTransferStatus> {
    if (!UUID_PATTERN.test(transferId)) throw new EngineClientError('PROTOCOL_ERROR', 'transfer ID must be a UUID');
    const normalizedId = transferId.toLowerCase();
    return this.withExclusive(async () => {
      const payload = Buffer.alloc(38);
      payload.writeUInt16BE(36, 0);
      Buffer.from(normalizedId, 'ascii').copy(payload, 2);
      const response = await this.exchange(0x19, undefined, payload);
      if (response.opcode === 0x16) {
        decodeTransferError(response.payload);
        throw new EngineClientError('ENGINE_REPORTED_FAILURE', 'engine rejected the transfer status request');
      }
      if (response.opcode !== 0x1a) throw new EngineClientError('PROTOCOL_ERROR', 'unexpected engine response opcode');
      return decodeTransferStatus(response.payload, normalizedId);
    });
  }

  destroy(): void { this.socket.destroy(); }
  get connected(): boolean { return !this.socket.destroyed; }
  onDisconnect(callback: () => void): void {
    if (this.socket.destroyed) { queueMicrotask(callback); return; }
    this.socket.once('close', callback);
  }

  private async exchange(opcode: number, expected: number | undefined, payload = Buffer.alloc(0)):
    Promise<{ opcode: number; payload: Buffer }> {
    if (!this.connected) throw new EngineClientError('CONNECTION_CLOSED', 'authenticated engine connection is closed');
    const id = this.requestId++ >>> 0;
    const deadline = Date.now() + IO_DEADLINE_MS;
    await write(this.socket, frame(opcode, id, payload), deadline);
    const response = await readFrame(this.reader, deadline);
    if (response.version !== VERSION || response.requestId !== id || (expected !== undefined && response.opcode !== expected) ||
        (expected !== undefined && response.payload.length !== 0))
      throw new EngineClientError('PROTOCOL_ERROR', 'unexpected engine response or request ID');
    return response;
  }

  private async withExclusive<T>(action: () => Promise<T>): Promise<T> {
    if (this.busy) throw new EngineClientError('REQUEST_IN_PROGRESS', 'an engine request is already in progress');
    this.busy = true;
    try { return await action(); }
    catch (error) {
      this.socket.destroy();
      if (error instanceof EngineClientError) throw error;
      const message = error instanceof Error ? error.message : '';
      const code: EngineClientErrorCode = /deadline/i.test(message) ? 'REQUEST_TIMEOUT' :
        /disconnect|closed|socket|reset|pipe/i.test(message) ? 'CONNECTION_CLOSED' : 'PROTOCOL_ERROR';
      throw new EngineClientError(code, code === 'REQUEST_TIMEOUT' ? 'engine request deadline expired' :
        code === 'CONNECTION_CLOSED' ? 'engine connection closed during request' : 'engine protocol request failed');
    } finally { this.busy = false; }
  }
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
