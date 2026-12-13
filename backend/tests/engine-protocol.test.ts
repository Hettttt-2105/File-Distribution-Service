import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import net, { type Socket, type Server } from 'node:net';
import { afterEach, describe, expect, it } from 'vitest';
import { EngineProtocolClient } from '../src/engine/engine-protocol';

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

describe('engine mutual authentication protocol', () => {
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
    await expect(new EngineProtocolClient().connectAndAuthenticate(fake.port, secret)).rejects.toThrow(/authentication failed/);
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
