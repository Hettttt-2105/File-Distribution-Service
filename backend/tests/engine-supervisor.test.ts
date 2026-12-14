import { EventEmitter } from 'node:events';
import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import net, { type Socket, type Server } from 'node:net';
import { PassThrough, Writable } from 'node:stream';
import path from 'node:path';
import type { ChildProcess } from 'node:child_process';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const mockState = vi.hoisted(() => ({
  spawn: vi.fn(), children: [] as MockEngineChild[], wrongServerProof: false,
  suppressReadiness: false, ignoreShutdown: false, holdBeginResponses: false, dropBeginConnections: false,
}));
vi.mock('node:child_process', () => ({ spawn: mockState.spawn }));

import { EngineSupervisor } from '../src/engine/engine-supervisor';

interface MockEngineChild extends EventEmitter {
  stdin: Writable;
  stdout: PassThrough;
  stderr: PassThrough;
  exitCode: number | null;
  signalCode: NodeJS.Signals | null;
  secret: Buffer;
  server?: Server;
  sockets: Set<Socket>;
  beginReceived: Promise<void>;
  notifyBegin(): void;
  kill(): boolean;
}

const CONTEXT = Buffer.from('relay-loopback-tcp');
function proof(secret: Buffer, label: string, clientNonce: Buffer, serverNonce: Buffer): Buffer {
  const size = Buffer.alloc(2); size.writeUInt16BE(CONTEXT.length);
  return createHmac('sha256', secret).update(Buffer.concat([
    Buffer.from(label), Buffer.from([0, 2]), clientNonce, serverNonce, size, CONTEXT,
  ])).digest();
}

function missingStatusPayload(transferId: string): Buffer {
  const payload = Buffer.alloc(75);
  payload.writeUInt16BE(36); Buffer.from(transferId).copy(payload, 2);
  return payload;
}

function fakeChild(wrongProof: boolean, suppressReadiness: boolean, ignoreShutdown: boolean,
  holdBeginResponses: boolean, dropBeginConnections: boolean): MockEngineChild {
  const child = new EventEmitter() as MockEngineChild;
  child.stdout = new PassThrough();
  child.stderr = new PassThrough();
  child.exitCode = null;
  child.signalCode = null;
  child.secret = Buffer.alloc(0);
  child.sockets = new Set();
  let notifyBegin = (): void => undefined;
  child.beginReceived = new Promise<void>((resolve) => { notifyBegin = resolve; });
  child.notifyBegin = () => notifyBegin();
  let secretBytes = Buffer.alloc(0);
  const emitExit = (code: number, signal: NodeJS.Signals | null): void => {
    if (child.exitCode !== null || child.signalCode !== null) return;
    child.exitCode = code;
    child.signalCode = signal;
    for (const socket of child.sockets) socket.destroy();
    child.server?.close();
    child.emit('exit', code, signal);
  };
  child.kill = (): boolean => { emitExit(1, 'SIGTERM'); return true; };
  child.stdin = new Writable({
    write(chunk, _encoding, callback) { secretBytes = Buffer.concat([secretBytes, Buffer.from(chunk)]); callback(); },
    final(callback) {
      child.secret = Buffer.from(secretBytes);
      if (suppressReadiness) { callback(); return; }
      const server = net.createServer((socket) => {
        child.sockets.add(socket);
        socket.once('close', () => child.sockets.delete(socket));
        let buffered = Buffer.alloc(0);
        let stage = 0;
        let clientNonce = Buffer.alloc(0);
        let serverNonce = Buffer.alloc(0);
        let requestId = 0;
        socket.on('data', (chunk) => {
          buffered = Buffer.concat([buffered, chunk]);
          while (buffered.length >= 14) {
            const length = buffered.readUInt32BE(10);
            if (buffered.length < 14 + length) return;
            const message = { version: buffered[4]!, opcode: buffered[5]!, id: buffered.readUInt32BE(6),
              payload: buffered.subarray(14, 14 + length) };
            buffered = buffered.subarray(14 + length);
            const send = (opcode: number, id: number, payload = Buffer.alloc(0)): void => {
              const header = Buffer.alloc(14); header.write('RLY1'); header[4] = 2; header[5] = opcode;
              header.writeUInt32BE(id, 6); header.writeUInt32BE(payload.length, 10); socket.write(Buffer.concat([header, payload]));
            };
            if (stage === 0 && message.version === 2 && message.opcode === 5 && message.payload.length === 32) {
              clientNonce = message.payload; requestId = message.id; serverNonce = randomBytes(32);
              const serverSecret = wrongProof ? randomBytes(32) : child.secret;
              send(6, requestId, Buffer.concat([serverNonce, proof(serverSecret, 'relay/engine-auth/server/v2', clientNonce, serverNonce)]));
              stage = 1;
            } else if (stage === 1 && message.opcode === 7 && message.id === requestId &&
                       message.payload.length === 32 && timingSafeEqual(message.payload,
                         proof(child.secret, 'relay/node-auth/client/v2', clientNonce, serverNonce))) {
              send(8, requestId, proof(child.secret, 'relay/engine-auth/complete/v2', clientNonce, serverNonce));
              stage = 2;
            } else if (stage === 2 && message.opcode === 1) {
              send(2, message.id); 
            } else if (stage === 2 && message.opcode === 4) {
              if (!ignoreShutdown) {
                send(4, message.id);
                socket.once('end', () => emitExit(0, null));
              }
            } else if (stage === 2 && message.opcode === 0x19 && message.payload.length === 38) {
              send(0x1a, message.id, missingStatusPayload(message.payload.toString('ascii', 2)));
            } else if (stage === 2 && message.opcode === 0x10) {
              child.notifyBegin();
              if (dropBeginConnections) socket.destroy();
              // A held BEGIN models a client waiting for its ACK while the control connection stays usable.
              else if (!holdBeginResponses) socket.destroy();
            } else {
              socket.destroy();
            }
          }
        });
      });
      child.server = server;
      server.listen(0, '127.0.0.1', () => {
        const address = server.address();
        if (!address || typeof address === 'string') { emitExit(1, null); return; }
        child.stdout.write(`RELAY_ENGINE_READY ${address.port}\n`);
      });
      callback();
    },
  });
  return child;
}

function delay(ms: number): Promise<void> { return new Promise((resolve) => setTimeout(resolve, ms)); }
async function waitUntil(predicate: () => boolean, timeoutMs = 3_000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate() && Date.now() < deadline) await delay(5);
  return predicate();
}

describe('engine process supervisor', () => {
  const supervisors: EngineSupervisor[] = [];
  beforeEach(() => {
    mockState.children = [];
    mockState.wrongServerProof = false;
    mockState.suppressReadiness = false;
    mockState.ignoreShutdown = false;
    mockState.holdBeginResponses = false;
    mockState.dropBeginConnections = false;
    mockState.spawn.mockImplementation(() => {
      const child = fakeChild(mockState.wrongServerProof, mockState.suppressReadiness, mockState.ignoreShutdown,
        mockState.holdBeginResponses, mockState.dropBeginConnections);
      mockState.children.push(child);
      return child as unknown as ChildProcess;
    });
  });

  it('uses the dedicated control socket for status while an upload socket is busy in BEGIN', async () => {
    mockState.holdBeginResponses = true;
    const supervisor = new EngineSupervisor({ enabled: true, executable: 'fake-engine.exe', storageRoot: 'C:/engine-root' });
    supervisors.push(supervisor);
    expect(await supervisor.start()).toBe(true);
    const child = mockState.children[0]!;
    const lease = supervisor.acquireUploadLease();
    const beginPending = lease.begin({ transferId: '123e4567-e89b-12d3-a456-426614174000',
      fileId: '123e4567-e89b-12d3-a456-426614174001', fileSize: 1n, chunkSize: 524_288, totalChunks: 1n, sha256: 'a'.repeat(64) });
    await child.beginReceived;
    await expect(lease.status('123e4567-e89b-12d3-a456-426614174000')).resolves.toMatchObject({ state: 'NOT_FOUND' });
    expect(supervisor.diagnosticState.controlSocketConnected).toBe(true);
    await supervisor.stop();
    lease.release();
    await expect(beginPending).rejects.toBeInstanceOf(Error);
  });

  it('waits for authenticated engine recovery before reconciling after an upload socket is destroyed', async () => {
    mockState.dropBeginConnections = true;
    const supervisor = new EngineSupervisor({ enabled: true, executable: 'fake-engine.exe', storageRoot: 'C:/engine-root' });
    supervisors.push(supervisor);
    expect(await supervisor.start()).toBe(true);
    const firstChild = mockState.children[0]!;
    const lease = supervisor.acquireUploadLease();
    const beginPending = lease.begin({ transferId: '123e4567-e89b-12d3-a456-426614174000',
      fileId: '123e4567-e89b-12d3-a456-426614174001', fileSize: 1n, chunkSize: 524_288, totalChunks: 1n, sha256: 'b'.repeat(64) });
    await firstChild.beginReceived;
    await expect(beginPending).rejects.toMatchObject({ code: 'CONNECTION_CLOSED' });
    expect(await waitUntil(() => supervisor.status === 'down')).toBe(true);
    await expect(lease.status('123e4567-e89b-12d3-a456-426614174000')).resolves.toMatchObject({ state: 'NOT_FOUND' });
    expect(mockState.children.length).toBe(2);
    expect(supervisor.status).toBe('up');
    await supervisor.stop();
    lease.release();
  });

  it('bounds process stderr diagnostics and distinguishes an unexpected exit from intentional shutdown', async () => {
    const errorLog = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const warningLog = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
    const infoLog = vi.spyOn(console, 'info').mockImplementation(() => undefined);
    const supervisor = new EngineSupervisor({ enabled: true, executable: 'fake-engine.exe', storageRoot: 'C:/engine-root' });
    supervisors.push(supervisor);
    try {
      expect(await supervisor.start()).toBe(true);
      const child = mockState.children[0]!;
      const secretHex = child.secret.toString('hex');
      child.stderr.write(`${'x'.repeat(20_000)}${secretHex}stderr-tail-marker`);
      child.kill();
      const unexpected = errorLog.mock.calls.find(([message]) => message === '[engine] process exited unexpectedly');
      expect(unexpected?.[1]).toMatchObject({ exitCode: 1, signal: 'SIGTERM', restarting: true });
      expect(JSON.stringify(unexpected)).not.toContain(secretHex);
      const stderrTail = (unexpected?.[1] as { stderrTail?: string } | undefined)?.stderrTail ?? '';
      expect(stderrTail.length).toBeLessThanOrEqual(8 * 1024);
      expect(stderrTail).toContain('stderr-tail-marker');
      expect(warningLog).toHaveBeenCalledWith('[engine] restart scheduled', expect.objectContaining({ delayMs: 250, attempt: 1 }));
      expect(await waitUntil(() => mockState.children.length === 2 && supervisor.status === 'up')).toBe(true);
      await supervisor.stop();
      expect(infoLog).toHaveBeenCalledWith('[engine] process stopped intentionally', expect.objectContaining({ exitCode: 0 }));
      expect(errorLog.mock.calls.filter(([message]) => message === '[engine] process exited unexpectedly')).toHaveLength(1);
    } finally { errorLog.mockRestore(); warningLog.mockRestore(); infoLog.mockRestore(); }
  });
  afterEach(async () => {
    await Promise.all(supervisors.splice(0).map((supervisor) => supervisor.stop()));
    mockState.spawn.mockReset();
  });

  it('waits for authenticated readiness, restarts after exit with a new secret, and shuts down cleanly', async () => {
    const supervisor = new EngineSupervisor({ enabled: true, executable: 'fake-engine.exe', storageRoot: 'C:/engine-root' });
    supervisors.push(supervisor);
    expect(await supervisor.start()).toBe(true);
    expect(supervisor.status).toBe('up');
    const uploadLease = supervisor.acquireUploadLease();
    const secondUploadLease = supervisor.acquireUploadLease();
    expect(() => supervisor.acquireUploadLease()).toThrow();
    await expect(supervisor.getTransferStatus('123e4567-e89b-12d3-a456-426614174000'))
      .resolves.toMatchObject({ state: 'NOT_FOUND' });
    secondUploadLease.release();
    const releasedSlot = supervisor.acquireUploadLease();
    releasedSlot.release();
    uploadLease.release();
    await expect(supervisor.getTransferStatus('123e4567-e89b-12d3-a456-426614174000')).resolves.toEqual({
      transferId: '123e4567-e89b-12d3-a456-426614174000', state: 'NOT_FOUND',
    });
    const first = mockState.children[0]!;
    expect(mockState.spawn.mock.calls[0]![0]).toBe(path.resolve('fake-engine.exe'));
    expect(mockState.spawn.mock.calls[0]![1]).toContain('--service');
    expect(mockState.spawn.mock.calls[0]![1]).not.toContain(first.secret.toString('hex'));
    first.kill();
    expect(supervisor.status).toBe('down');
    await expect(supervisor.getTransferStatus('123e4567-e89b-12d3-a456-426614174000')).resolves.toMatchObject({ state: 'NOT_FOUND' });
    const deadline = Date.now() + 3_000;
    while ((mockState.children.length < 2 || supervisor.status !== 'up') && Date.now() < deadline) await delay(20);
    expect(mockState.children.length).toBe(2);
    expect(supervisor.status).toBe('up');
    expect(mockState.children[1]!.secret.equals(first.secret)).toBe(false);
    await expect(supervisor.getTransferStatus('123e4567-e89b-12d3-a456-426614174000')).resolves.toMatchObject({ state: 'NOT_FOUND' });
    const racingQuery = supervisor.getTransferStatus('123e4567-e89b-12d3-a456-426614174000');
    const stopping = supervisor.stop();
    await expect(racingQuery).rejects.toMatchObject({ code: 'ENGINE_UNAVAILABLE' });
    await stopping;
    expect(supervisor.status).toBe('down');
    await supervisor.stop();
    expect(supervisor.status).toBe('down');
    expect(mockState.children[1]!.exitCode).toBe(0);
  }, 10_000);

  it('fails closed when a local listener cannot prove the startup secret', async () => {
    mockState.wrongServerProof = true;
    const errorLog = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const supervisor = new EngineSupervisor({ enabled: true, executable: 'fake-engine.exe', storageRoot: 'C:/engine-root' });
    supervisors.push(supervisor);
    try {
      expect(await supervisor.start()).toBe(false);
      expect(supervisor.status).toBe('down');
      const startupSecret = mockState.children[0]!.secret.toString('hex');
      expect(JSON.stringify(errorLog.mock.calls)).not.toContain(startupSecret);
      expect(errorLog).toHaveBeenCalledWith('[engine] startup or authentication failed', expect.objectContaining({
        phase: 'STARTUP', processState: 'terminating after startup failure',
      }));
      await supervisor.stop();
    } finally { errorLog.mockRestore(); }
  }, 5_000);

  it('bounds startup and forces termination when authenticated shutdown stalls', async () => {
    const deadlines = { startupMs: 100, shutdownMs: 100, terminateGraceMs: 100 };
    mockState.suppressReadiness = true;
    const stalledStartup = new EngineSupervisor({ enabled: true, executable: 'fake-engine.exe', storageRoot: 'C:/engine-root' }, deadlines);
    supervisors.push(stalledStartup);
    const startupAt = Date.now();
    expect(await stalledStartup.start()).toBe(false);
    expect(Date.now() - startupAt).toBeLessThan(1_500);
    await stalledStartup.stop();

    mockState.suppressReadiness = false;
    mockState.ignoreShutdown = true;
    const stalledShutdown = new EngineSupervisor({ enabled: true, executable: 'fake-engine.exe', storageRoot: 'C:/engine-root' }, deadlines);
    supervisors.push(stalledShutdown);
    expect(await stalledShutdown.start()).toBe(true);
    const shutdownAt = Date.now();
    await stalledShutdown.stop();
    expect(Date.now() - shutdownAt).toBeLessThan(3_000);
    expect(mockState.children.at(-1)?.signalCode).toBe('SIGTERM');
  }, 7_000);
});
