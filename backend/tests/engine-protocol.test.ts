import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import net, { type Socket, type Server } from 'node:net';
import { afterEach, describe, expect, it } from 'vitest';
import { EngineClientError, EngineProtocolClient } from '../src/engine/engine-protocol';

const liveServers: Server[] = [];
const liveSockets = new Set<Socket>();
const VERSION = 2;
const CONTEXT = Buffer.from('relay-loopback-tcp');

afterEach(async () => {
  for (const socket of liveSockets) socket.destroy();
  liveSockets.clear();
  await Promise.all(liveServers.splice(0).map((server) => new Promise<void>((resolve) => server.close(() => resolve()))));
});

function proof(secret: Buffer, label: string, client: Buffer, engine: Buffer): Buffer {
  const len = Buffer.alloc(2); len.writeUInt16BE(CONTEXT.length);
  return createHmac('sha256', secret).update(Buffer.concat([
    Buffer.from(label), Buffer.from([0, VERSION]), client, engine, len, CONTEXT,
  ])).digest();
}

function readFrame(socket: Socket): Promise<{ version: number; opcode: number; id: number; payload: Buffer }> {
  return new Promise((resolve, reject) => {
    let buffered = Buffer.alloc(0);
    const onData = (chunk: Buffer): void => {
      buffered = Buffer.concat([buffered, chunk]);
      if (buffered.length < 14) return;
      const size = buffered.readUInt32BE(10);
      if (buffered.length < 14 + size) return;
      socket.off('data', onData);
      resolve({ version: buffered[4]!, opcode: buffered[5]!, id: buffered.readUInt32BE(6), payload: buffered.subarray(14, 14 + size) });
    };
    socket.on('data', onData);
    socket.once('error', reject);
  });
}

function sendFrame(socket: Socket, opcode: number, id: number, payload = Buffer.alloc(0)): void {
  const header = Buffer.alloc(14);
  header.write('RLY1'); header[4] = VERSION; header[5] = opcode; header.writeUInt32BE(id, 6); header.writeUInt32BE(payload.length, 10);
  socket.write(Buffer.concat([header, payload]));
}

async function listen(handler: (socket: Socket) => void): Promise<{ server: Server; port: number }> {
  const server = net.createServer((socket) => { liveSockets.add(socket); socket.once('close', () => liveSockets.delete(socket)); handler(socket); });
  liveServers.push(server);
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  if (!address || typeof address === 'string') throw new Error('test server did not bind TCP');
  return { server, port: address.port };
}

const TRANSFER_ID = '123e4567-e89b-12d3-a456-426614174000';
const FILE_ID = '123e4567-e89b-12d3-a456-426614174001';

function str(value: string): Buffer { const bytes = Buffer.from(value); const size = Buffer.alloc(2); size.writeUInt16BE(bytes.length); return Buffer.concat([size, bytes]); }
function num32(value: number): Buffer { const bytes = Buffer.alloc(4); bytes.writeUInt32BE(value); return bytes; }
function num64(value: bigint): Buffer { const bytes = Buffer.alloc(8); bytes.writeBigUInt64BE(value); return bytes; }

async function authenticatedStatusServer(
  response: (socket: Socket, request: { version: number; opcode: number; id: number; payload: Buffer }) => void,
): Promise<{ port: number; secret: Buffer }> {
  const secret = randomBytes(32);
  const fake = await listen((socket) => {
    void (async () => {
      const init = await readFrame(socket);
      const clientNonce = init.payload;
      const serverNonce = randomBytes(32);
      sendFrame(socket, 6, init.id, Buffer.concat([serverNonce, proof(secret, 'relay/engine-auth/server/v2', clientNonce, serverNonce)]));
      await readFrame(socket);
      sendFrame(socket, 8, init.id, proof(secret, 'relay/engine-auth/complete/v2', clientNonce, serverNonce));
      const ping = await readFrame(socket);
      sendFrame(socket, 2, ping.id);
      const statusRequest = await readFrame(socket);
      response(socket, statusRequest);
    })().catch((error: unknown) => socket.destroy(error as Error));
  });
  return { port: fake.port, secret };
}

function statusPayload(id: string, state: number, values?: { size?: bigint; chunk?: number; total?: bigint; accepted?: bigint; activity?: bigint }): Buffer {
  const payload = Buffer.alloc(75);
  payload.writeUInt16BE(36, 0); Buffer.from(id).copy(payload, 2); payload[38] = state;
  payload.writeBigUInt64BE(values?.size ?? 0n, 39); payload.writeUInt32BE(values?.chunk ?? 0, 47);
  payload.writeBigUInt64BE(values?.total ?? 0n, 51); payload.writeBigUInt64BE(values?.accepted ?? 0n, 59);
  payload.writeBigUInt64BE(values?.activity ?? 0n, 67);
  return payload;
}

function statusRequestPayload(): Buffer {
  const payload = Buffer.alloc(38); payload.writeUInt16BE(36); Buffer.from(TRANSFER_ID).copy(payload, 2); return payload;
}

describe('engine mutual authentication protocol', () => {
  it('validates ordered bounded export frames and an idempotent release acknowledgement', async () => {
    const secret = randomBytes(32);
    const content = Buffer.from('abcde');
    const digest = createHash('sha256').update(content).digest('hex');
    const fake = await listen((socket) => {
      void (async () => {
        const init = await readFrame(socket);
        const serverNonce = randomBytes(32);
        sendFrame(socket, 6, init.id, Buffer.concat([serverNonce, proof(secret, 'relay/engine-auth/server/v2', init.payload, serverNonce)]));
        await readFrame(socket);
        sendFrame(socket, 8, init.id, proof(secret, 'relay/engine-auth/complete/v2', init.payload, serverNonce));
        const ping = await readFrame(socket); sendFrame(socket, 2, ping.id);
        const request = await readFrame(socket);
        expect(request.opcode).toBe(0x1b);
        const metadata = Buffer.concat([str(TRANSFER_ID), str(FILE_ID), num64(BigInt(content.length)), num32(3), str(digest)]);
        sendFrame(socket, 0x1c, request.id, metadata);
        sendFrame(socket, 0x1d, request.id, Buffer.concat([str(TRANSFER_ID), str(FILE_ID), num64(0n), num32(3), content.subarray(0, 3)]));
        sendFrame(socket, 0x1d, request.id, Buffer.concat([str(TRANSFER_ID), str(FILE_ID), num64(3n), num32(2), content.subarray(3)]));
        sendFrame(socket, 0x1e, request.id, Buffer.concat([str(TRANSFER_ID), str(FILE_ID), num64(BigInt(content.length)), str(digest)]));
        const exportAck = await readFrame(socket);
        expect(exportAck.opcode).toBe(0x21);
        sendFrame(socket, 0x22, request.id, exportAck.payload);
        const release = await readFrame(socket);
        expect(release.opcode).toBe(0x1f);
        sendFrame(socket, 0x20, release.id, Buffer.concat([str(TRANSFER_ID), str(FILE_ID), Buffer.from([1])]));
      })().catch((error: unknown) => socket.destroy(error as Error));
    });
    const connection = await new EngineProtocolClient().connectAndAuthenticate(fake.port, secret);
    let metadata: { transferId: string; fileId: string; sizeBytes: bigint; chunkSize: number; sha256: string } | undefined;
    const received: Buffer[] = [];
    await connection.exportTransfer(TRANSFER_ID, FILE_ID, async (value) => { metadata = value; }, async (chunk) => { received.push(Buffer.from(chunk)); });
    expect(metadata).toMatchObject({ transferId: TRANSFER_ID, fileId: FILE_ID, sizeBytes: 5n, chunkSize: 3, sha256: digest });
    expect(Buffer.concat(received)).toEqual(content);
    await expect(connection.releaseFinalized(TRANSFER_ID, FILE_ID)).resolves.toBe(true);
    connection.destroy();
  });

  it('authenticates both directions and performs PING only after AUTH_OK', async () => {
    const secret = randomBytes(32);
    const fake = await listen((socket) => {
      void (async () => {
        const init = await readFrame(socket);
        expect(init).toMatchObject({ version: 2, opcode: 5, payload: expect.any(Buffer) });
        const engineNonce = randomBytes(32);
        sendFrame(socket, 6, init.id, Buffer.concat([engineNonce, proof(secret, 'relay/engine-auth/server/v2', init.payload, engineNonce)]));
        const clientProof = await readFrame(socket);
        expect(clientProof.opcode).toBe(7);
        expect(timingSafeEqual(clientProof.payload, proof(secret, 'relay/node-auth/client/v2', init.payload, engineNonce))).toBe(true);
        sendFrame(socket, 8, init.id, proof(secret, 'relay/engine-auth/complete/v2', init.payload, engineNonce));
        const ping = await readFrame(socket);
        expect(ping).toMatchObject({ version: 2, opcode: 1 });
        sendFrame(socket, 2, ping.id);
      })().catch((error: unknown) => socket.destroy(error as Error));
    });
    const connection = await new EngineProtocolClient().connectAndAuthenticate(fake.port, secret);
    expect(connection.connected).toBe(true);
    connection.destroy();
  });

  it('rejects a fake local listener before sending the client proof', async () => {
    const secret = randomBytes(32);
    const wrong = randomBytes(32);
    let proofSeen = false;
    const fake = await listen((socket) => {
      void (async () => {
        const init = await readFrame(socket);
        const engineNonce = randomBytes(32);
        sendFrame(socket, 6, init.id, Buffer.concat([engineNonce, proof(wrong, 'relay/engine-auth/server/v2', init.payload, engineNonce)]));
        socket.on('data', () => { proofSeen = true; });
      })().catch((error: unknown) => socket.destroy(error as Error));
    });
    await expect(new EngineProtocolClient().connectAndAuthenticate(fake.port, secret)).rejects.toMatchObject({
      code: 'AUTHENTICATION_FAILED', message: expect.not.stringContaining(secret.toString('hex')),
    });
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(proofSeen).toBe(false);
  });

  it('rejects a replayed engine nonce and an out-of-order handshake response', async () => {
    const secret = randomBytes(32);
    const engineNonce = randomBytes(32);
    const replayServer = await listen((socket) => {
      void (async () => {
        const init = await readFrame(socket);
        sendFrame(socket, 6, init.id, Buffer.concat([engineNonce, proof(secret, 'relay/engine-auth/server/v2', init.payload, engineNonce)]));
        await readFrame(socket);
        sendFrame(socket, 8, init.id, proof(secret, 'relay/engine-auth/complete/v2', init.payload, engineNonce));
        const ping = await readFrame(socket);
        sendFrame(socket, 2, ping.id);
      })().catch((error: unknown) => socket.destroy(error as Error));
    });
    const client = new EngineProtocolClient();
    const first = await client.connectAndAuthenticate(replayServer.port, secret);
    first.destroy();
    await expect(client.connectAndAuthenticate(replayServer.port, secret)).rejects.toThrow(/replay/);

    const outOfOrder = await listen((socket) => {
      void readFrame(socket).then((init) => sendFrame(socket, 8, init.id, Buffer.alloc(32))).catch((error: unknown) => socket.destroy(error as Error));
    });
    await expect(new EngineProtocolClient().connectAndAuthenticate(outOfOrder.port, secret)).rejects.toThrow(/malformed/);
  });

  it('applies a bounded deadline to an incomplete authentication handshake', async () => {
    const stalled = await listen(() => undefined);
    const started = Date.now();
    await expect(new EngineProtocolClient().connectAndAuthenticate(stalled.port, randomBytes(32))).rejects.toThrow(/deadline/);
    expect(Date.now() - started).toBeLessThan(3_000);
  });
});

describe('authenticated engine status protocol', () => {
  it('returns typed status metadata and NOT_FOUND without inventing a session', async () => {
    const fake = await authenticatedStatusServer((socket, request) => {
      expect(request).toMatchObject({ version: 2, opcode: 0x19, payload: statusRequestPayload() });
      sendFrame(socket, 0x1a, request.id, statusPayload(TRANSFER_ID, 2,
        { size: 9n, chunk: 4, total: 3n, accepted: 1n, activity: 123456n }));
    });
    const connection = await new EngineProtocolClient().connectAndAuthenticate(fake.port, fake.secret);
    await expect(connection.getTransferStatus(TRANSFER_ID)).resolves.toEqual({
      transferId: TRANSFER_ID, state: 'RECEIVING', expectedFileSize: 9n, chunkSize: 4,
      totalChunks: 3n, acceptedChunks: 1n, lastActivityUnixMs: 123456n,
    });
    connection.destroy();

    const missing = await authenticatedStatusServer((socket, request) => sendFrame(socket, 0x1a, request.id, statusPayload(TRANSFER_ID, 0)));
    const missingConnection = await new EngineProtocolClient().connectAndAuthenticate(missing.port, missing.secret);
    await expect(missingConnection.getTransferStatus(TRANSFER_ID)).resolves.toEqual({ transferId: TRANSFER_ID, state: 'NOT_FOUND' });
    missingConnection.destroy();
  });

  it('rejects malformed fields, unknown states, unexpected opcodes, and request ID mismatches', async () => {
    const cases: Array<(socket: Socket, request: { id: number }) => void> = [
      (socket, request) => sendFrame(socket, 0x1a, request.id, Buffer.alloc(74)),
      (socket, request) => sendFrame(socket, 0x1a, request.id, statusPayload(TRANSFER_ID, 9)),
      (socket, request) => sendFrame(socket, 0x02, request.id),
      (socket, request) => sendFrame(socket, 0x1a, request.id + 1, statusPayload(TRANSFER_ID, 0)),
      (socket, request) => sendFrame(socket, 0x1a, request.id, statusPayload('123e4567-e89b-12d3-a456-426614174001', 0)),
    ];
    for (const respond of cases) {
      const fake = await authenticatedStatusServer((socket, request) => respond(socket, request));
      const connection = await new EngineProtocolClient().connectAndAuthenticate(fake.port, fake.secret);
      await expect(connection.getTransferStatus(TRANSFER_ID)).rejects.toMatchObject({ code: 'PROTOCOL_ERROR' });
      connection.destroy();
    }
    const engineError = await authenticatedStatusServer((socket, request) =>
      sendFrame(socket, 0x16, request.id, Buffer.from([0, 4, 0, 0])));
    const errorConnection = await new EngineProtocolClient().connectAndAuthenticate(engineError.port, engineError.secret);
    await expect(errorConnection.getTransferStatus(TRANSFER_ID)).rejects.toMatchObject({ code: 'ENGINE_REPORTED_FAILURE' });
    errorConnection.destroy();
  });

  it('rejects out-of-range fields and malformed transfer error payloads', async () => {
    for (const response of [
      (socket: Socket, id: number) => sendFrame(socket, 0x1a, id, statusPayload(TRANSFER_ID, 1,
        { size: 0n, chunk: 4, total: 1n, activity: 123n })),
      (socket: Socket, id: number) => sendFrame(socket, 0x1a, id, statusPayload(TRANSFER_ID, 2,
        { size: 4n, chunk: 4, total: 1n, accepted: 2n, activity: 123n })),
      (socket: Socket, id: number) => sendFrame(socket, 0x1a, id, statusPayload(TRANSFER_ID, 2,
        { size: 8n, chunk: 4, total: 2n, accepted: 0n, activity: 123n })),
      (socket: Socket, id: number) => sendFrame(socket, 0x16, id, Buffer.from([0, 4, 0, 2, 0])),
    ]) {
      const fake = await authenticatedStatusServer((socket, request) => response(socket, request.id));
      const connection = await new EngineProtocolClient().connectAndAuthenticate(fake.port, fake.secret);
      await expect(connection.getTransferStatus(TRANSFER_ID)).rejects.toBeInstanceOf(EngineClientError);
      connection.destroy();
    }
  });

  it('bounds request timeout and reports a peer closing during status receive', async () => {
    const stalled = await authenticatedStatusServer(() => undefined);
    const connection = await new EngineProtocolClient(50).connectAndAuthenticate(stalled.port, stalled.secret);
    const pending = connection.getTransferStatus(TRANSFER_ID);
    await expect(connection.getTransferStatus(TRANSFER_ID)).rejects.toMatchObject({ code: 'REQUEST_IN_PROGRESS' });
    await expect(pending).rejects.toMatchObject({ code: 'REQUEST_TIMEOUT', diagnostics: { timeoutMs: 50, socketConnected: false } });
    connection.destroy();

    const closed = await authenticatedStatusServer((socket) => socket.destroy());
    const closedConnection = await new EngineProtocolClient().connectAndAuthenticate(closed.port, closed.secret);
    await expect(closedConnection.getTransferStatus(TRANSFER_ID)).rejects.toMatchObject({ code: 'CONNECTION_CLOSED' });
    closedConnection.destroy();
  }, 8_000);
});

describe('authenticated engine chunk protocol', () => {
  it('validates BEGIN, CHUNK_ACK, FINALIZE, and ABORT response identities while accepting resumed state', async () => {
    const secret = randomBytes(32);
    const fileId = '123e4567-e89b-12d3-a456-426614174001';
    let requestCount = 0;
    const fake = await listen((socket) => {
      void (async () => {
        const init = await readFrame(socket); const clientNonce = init.payload; const serverNonce = randomBytes(32);
        sendFrame(socket, 6, init.id, Buffer.concat([serverNonce, proof(secret, 'relay/engine-auth/server/v2', clientNonce, serverNonce)]));
        await readFrame(socket); sendFrame(socket, 8, init.id, proof(secret, 'relay/engine-auth/complete/v2', clientNonce, serverNonce));
        const ping = await readFrame(socket); sendFrame(socket, 2, ping.id);
        while (!socket.destroyed) {
          const request = await readFrame(socket); requestCount++;
          if (request.opcode === 0x10) {
            const ack = Buffer.concat([stringWire(TRANSFER_ID), stringWire(fileId), u32Wire(4), u64Wire(1n), Buffer.from([2])]);
            sendFrame(socket, 0x11, request.id, ack);
          } else if (request.opcode === 0x12) {
            const ack = Buffer.concat([stringWire(TRANSFER_ID), stringWire(fileId), u64Wire(0n), Buffer.from([1, 0, 0])]);
            sendFrame(socket, 0x13, request.id, ack);
          } else if (request.opcode === 0x14) {
            sendFrame(socket, 0x15, request.id, Buffer.concat([stringWire(TRANSFER_ID), stringWire(fileId), Buffer.from([1]), u64Wire(0n)]));
          } else if (request.opcode === 0x17) {
            sendFrame(socket, 0x18, request.id, Buffer.concat([stringWire(TRANSFER_ID), stringWire(fileId), Buffer.from([1])]));
          } else break;
        }
      })().catch((error: unknown) => socket.destroy(error as Error));
    });
    const connection = await new EngineProtocolClient().connectAndAuthenticate(fake.port, secret);
    await expect(connection.beginTransfer({ transferId: TRANSFER_ID, fileId, fileSize: 4n, chunkSize: 4, totalChunks: 1n,
      sha256: 'a'.repeat(64) })).resolves.toBeUndefined();
    const data = Buffer.from('data');
    await expect(connection.sendChunk({ transferId: TRANSFER_ID, fileId, index: 0n, offset: 0n, bytes: data,
      sha256: createHash('sha256').update(data).digest('hex') })).resolves.toMatchObject({ index: 0n });
    await expect(connection.finalizeTransfer(TRANSFER_ID, fileId)).resolves.toBeUndefined();
    await expect(connection.abortTransfer(TRANSFER_ID, fileId)).resolves.toBe(true);
    expect(requestCount).toBe(4);
    connection.destroy();
  });

  it('rejects failed or releasing states in a BEGIN acknowledgement', async () => {
    for (const state of [5, 6]) {
      const secret = randomBytes(32); const fileId = '123e4567-e89b-12d3-a456-426614174001';
      const fake = await listen((socket) => {
        void (async () => {
          const init = await readFrame(socket); const clientNonce = init.payload; const serverNonce = randomBytes(32);
          sendFrame(socket, 6, init.id, Buffer.concat([serverNonce, proof(secret, 'relay/engine-auth/server/v2', clientNonce, serverNonce)]));
          await readFrame(socket); sendFrame(socket, 8, init.id, proof(secret, 'relay/engine-auth/complete/v2', clientNonce, serverNonce));
          const ping = await readFrame(socket); sendFrame(socket, 2, ping.id);
          const request = await readFrame(socket);
          sendFrame(socket, 0x11, request.id, Buffer.concat([stringWire(TRANSFER_ID), stringWire(fileId), u32Wire(4), u64Wire(1n), Buffer.from([state])]));
        })().catch((error: unknown) => socket.destroy(error as Error));
      });
      const connection = await new EngineProtocolClient().connectAndAuthenticate(fake.port, secret);
      await expect(connection.beginTransfer({ transferId: TRANSFER_ID, fileId, fileSize: 4n, chunkSize: 4, totalChunks: 1n,
        sha256: 'a'.repeat(64) })).rejects.toMatchObject({ code: 'PROTOCOL_ERROR' });
      connection.destroy();
    }
  });

  it('does not accept mismatched chunk acknowledgements', async () => {
    const secret = randomBytes(32); const fileId = '123e4567-e89b-12d3-a456-426614174001';
    const fake = await listen((socket) => {
      void (async () => {
        const init = await readFrame(socket); const engineNonce = randomBytes(32);
        sendFrame(socket, 6, init.id, Buffer.concat([engineNonce, proof(secret, 'relay/engine-auth/server/v2', init.payload, engineNonce)]));
        await readFrame(socket); sendFrame(socket, 8, init.id, proof(secret, 'relay/engine-auth/complete/v2', init.payload, engineNonce));
        const ping = await readFrame(socket); sendFrame(socket, 2, ping.id);
        const chunk = await readFrame(socket);
        sendFrame(socket, 0x13, chunk.id, Buffer.concat([stringWire(TRANSFER_ID), stringWire(fileId), u64Wire(1n), Buffer.from([1, 0, 0])]));
      })().catch((error: unknown) => socket.destroy(error as Error));
    });
    const connection = await new EngineProtocolClient().connectAndAuthenticate(fake.port, secret);
    await expect(connection.sendChunk({ transferId: TRANSFER_ID, fileId, index: 0n, offset: 0n,
      bytes: Buffer.from('data'), sha256: createHash('sha256').update('data').digest('hex') }))
      .rejects.toMatchObject({ code: 'PROTOCOL_ERROR' });
    connection.destroy();
  });
});

function stringWire(value: string): Buffer { const bytes = Buffer.from(value); const size = Buffer.alloc(2); size.writeUInt16BE(bytes.length); return Buffer.concat([size, bytes]); }
function u32Wire(value: number): Buffer { const bytes = Buffer.alloc(4); bytes.writeUInt32BE(value); return bytes; }
function u64Wire(value: bigint): Buffer { const bytes = Buffer.alloc(8); bytes.writeBigUInt64BE(value); return bytes; }
