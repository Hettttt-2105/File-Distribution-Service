import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import net, { type Socket } from 'node:net';

const HEADER_SIZE = 14;
const VERSION = 2;
const AUTH_DEADLINE_MS = 2_000;
const IO_DEADLINE_MS = 2_000;
const MAX_BUFFERED_FRAME_BYTES = 1_048_576 + HEADER_SIZE;
const CONTEXT = Buffer.from('relay-loopback-tcp', 'utf8');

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
      throw error;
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
  constructor(private readonly socket: Socket, private readonly reader: ByteReader) {}

  async ping(): Promise<void> { await this.exchange(0x01, 0x02); }

  async shutdown(): Promise<void> {
    await this.exchange(0x04, 0x04);
    this.socket.end();
  }

  destroy(): void { this.socket.destroy(); }
  get connected(): boolean { return !this.socket.destroyed; }
  onDisconnect(callback: () => void): void {
    if (this.socket.destroyed) { queueMicrotask(callback); return; }
    this.socket.once('close', callback);
  }

  private async exchange(opcode: number, expected: number): Promise<void> {
    if (!this.connected) throw new Error('authenticated engine connection is closed');
    const id = this.requestId++ >>> 0;
    const deadline = Date.now() + IO_DEADLINE_MS;
    await write(this.socket, frame(opcode, id), deadline);
    const response = await readFrame(this.reader, deadline);
    if (response.version !== VERSION || response.requestId !== id || response.opcode !== expected || response.payload.length !== 0)
      throw new Error('unexpected engine response');
  }
}
