import { randomBytes } from 'node:crypto';
import { spawn, type ChildProcess } from 'node:child_process';
import path from 'node:path';
import { ENGINE_TRANSFER_IO_DEADLINE_MS, EngineClientError, EngineProtocolClient, type AuthenticatedEngineConnection, type EngineTransferStatus, type EngineBeginInput, type EngineChunkInput, type EngineChunkReceipt } from './engine-protocol';

const STARTUP_DEADLINE_MS = 10_000;
const SHUTDOWN_DEADLINE_MS = 5_000;
const RESTART_BASE_MS = 250;
const RESTART_MAX_MS = 10_000;

export type EngineReadiness = 'disabled' | 'starting' | 'up' | 'down';
export interface EngineSupervisorConfig { readonly enabled: boolean; readonly executable?: string; readonly storageRoot?: string; readonly maxConcurrentUploads?: number; }
export interface EngineSupervisorDeadlines {
  readonly startupMs: number;
  readonly shutdownMs: number;
  readonly terminateGraceMs: number;
}
export interface EngineUploadLease {
  begin(input: EngineBeginInput): Promise<void>;
  chunk(input: EngineChunkInput): Promise<EngineChunkReceipt>;
  finalize(transferId: string, fileId: string): Promise<void>;
  abort(transferId: string, fileId: string): Promise<boolean>;
  status(transferId: string): Promise<EngineTransferStatus>;
  export(transferId: string, fileId: string,
    onMetadata: Parameters<AuthenticatedEngineConnection['exportTransfer']>[2],
    onChunk: Parameters<AuthenticatedEngineConnection['exportTransfer']>[3]): Promise<void>;
  releaseFinalized(transferId: string, fileId: string): Promise<boolean>;
  diagnostics?(): { readonly engineState: EngineReadiness; readonly processRunning: boolean; readonly processId: number | null;
    readonly controlSocketConnected: boolean; readonly uploadSocketConnected: boolean };
  release(): void;
}
const MAX_ENGINE_STDERR_BYTES = 8 * 1024;
const DEFAULT_DEADLINES: EngineSupervisorDeadlines = {
  startupMs: STARTUP_DEADLINE_MS, shutdownMs: SHUTDOWN_DEADLINE_MS, terminateGraceMs: 1_000,
};

export class EngineSupervisor {
  private readiness: EngineReadiness;
  private child: ChildProcess | undefined;
  private connection: AuthenticatedEngineConnection | undefined;
  private uploadConnections: AuthenticatedEngineConnection[] = [];
  private restartTimer: NodeJS.Timeout | undefined;
  private stopRequested = false;
  private restartAttempt = 0;
  private launchPromise: Promise<boolean> | undefined;
  private statusQuery: Promise<EngineTransferStatus> | undefined;
  private statusQueueTail: Promise<void> = Promise.resolve();
  private queuedLeaseStatusCount = 0;
  private readonly uploadSlots = new Set<number>();
  private readonly readinessWaiters = new Set<() => void>();
  private readonly expectedExits = new WeakSet<ChildProcess>();
  // Status shares the engine store mutex with durable writes, so a bounded
  // transfer-sized deadline avoids killing a healthy child behind slow fsync.
  private readonly protocol = new EngineProtocolClient(ENGINE_TRANSFER_IO_DEADLINE_MS);

  constructor(private readonly config: EngineSupervisorConfig,
              private readonly deadlines: EngineSupervisorDeadlines = DEFAULT_DEADLINES) {
    this.readiness = config.enabled ? 'down' : 'disabled';
  }

  get status(): EngineReadiness { return this.readiness; }
  get diagnosticState() {
    return { engineState: this.readiness, processRunning: this.child !== undefined && this.child.exitCode === null && this.child.signalCode === null,
      processId: this.child?.pid ?? null, controlSocketConnected: this.connection?.connected ?? false,
      uploadSocketsConnected: this.uploadConnections.filter((connection) => connection.connected).length };
  }
  private setReadiness(value: EngineReadiness): void {
    this.readiness = value;
    for (const wake of [...this.readinessWaiters]) wake();
  }
  private async waitForReadyConnection(timeoutMs = 15_000): Promise<AuthenticatedEngineConnection> {
    if (this.readiness !== 'up' || !this.connection?.connected) {
      await new Promise<void>((resolve, reject) => {
        const wake = (): void => {
          if (this.readiness === 'up' && this.connection?.connected) { clearTimeout(timer); this.readinessWaiters.delete(wake); resolve(); }
          else if (this.stopRequested) { clearTimeout(timer); this.readinessWaiters.delete(wake); reject(new EngineClientError('ENGINE_UNAVAILABLE', 'engine is shutting down')); }
        };
        const timer = setTimeout(() => { this.readinessWaiters.delete(wake); reject(new EngineClientError('ENGINE_UNAVAILABLE', 'engine did not become ready in time')); }, timeoutMs);
        this.readinessWaiters.add(wake);
      });
    }
    if (!this.connection?.connected) throw new EngineClientError('ENGINE_UNAVAILABLE', 'engine connection is unavailable');
    return this.connection;
  }

  async start(): Promise<boolean> {
    if (!this.config.enabled) return false;
    if (this.readiness === 'up') return true;
    this.stopRequested = false;
    const ready = await this.launchOnce();
    if (!ready && !this.stopRequested) this.scheduleRestart();
    return ready;
  }

  async stop(): Promise<void> {
    this.stopRequested = true;
    if (this.restartTimer) clearTimeout(this.restartTimer);
    this.restartTimer = undefined;
    this.setReadiness(this.config.enabled ? 'down' : 'disabled');
    this.uploadSlots.clear();
    if (this.launchPromise) await withTimeout(this.launchPromise, this.deadlines.startupMs + this.deadlines.terminateGraceMs);
    if (this.statusQuery) {
      try { await withTimeout(this.statusQuery, 2_500); } catch { /* request failure must not block child shutdown */ }
    }
    const child = this.child;
    if (!child) { for (const connection of this.uploadConnections) connection.destroy(); this.uploadConnections = []; return; }
    this.expectedExits.add(child);
    const exited = waitForExit(child);
    try {
      await this.connection?.shutdown();
    } catch {
      this.connection?.destroy();
    }
    this.connection = undefined;
    if (!(await withTimeout(exited, this.deadlines.shutdownMs))) {
      child.kill();
      await withTimeout(exited, this.deadlines.terminateGraceMs);
    }
    this.child = undefined;
  }

  async getTransferStatus(transferId: string): Promise<EngineTransferStatus> {
    if (this.queuedLeaseStatusCount > 0)
      throw new EngineClientError('REQUEST_IN_PROGRESS', 'an engine status request is already queued');
    return this.executeTransferStatus(transferId);
  }

  private async executeTransferStatus(transferId: string): Promise<EngineTransferStatus> {
    if (this.readiness !== 'up' || !this.connection?.connected) await this.waitForReadyConnection();
    const child = this.child;
    const connection = this.connection;
    if (this.readiness !== 'up' || !child || child.exitCode !== null || child.signalCode !== null || !connection?.connected)
      throw new EngineClientError('ENGINE_UNAVAILABLE', 'transfer engine is unavailable');
    if (this.statusQuery) throw new EngineClientError('REQUEST_IN_PROGRESS', 'a status request is already in progress');
    const query = connection.getTransferStatus(transferId);
    this.statusQuery = query;
    try {
      const status = await query;
      if (this.stopRequested || this.readiness !== 'up' || this.child !== child || this.connection !== connection ||
          child.exitCode !== null || child.signalCode !== null)
        throw new EngineClientError('ENGINE_UNAVAILABLE', 'engine changed while the status request was in progress');
      return status;
    } finally {
      if (this.statusQuery === query) this.statusQuery = undefined;
    }
  }

  private getTransferStatusForLease(transferId: string): Promise<EngineTransferStatus> {
    const maximum = this.config.maxConcurrentUploads ?? 2;
    if (this.queuedLeaseStatusCount >= maximum)
      return Promise.reject(new EngineClientError('REQUEST_IN_PROGRESS', 'engine status queue is full'));
    this.queuedLeaseStatusCount++;
    const previous = this.statusQueueTail;
    let release!: () => void;
    this.statusQueueTail = new Promise<void>((resolve) => { release = resolve; });
    return (async () => {
      try {
        await previous;
        // An external control status may have started while this lease waited.
        while (this.statusQuery) await this.statusQuery.catch(() => undefined);
        return await this.executeTransferStatus(transferId);
      } finally {
        this.queuedLeaseStatusCount--;
        release();
      }
    })();
  }

  acquireUploadLease(): EngineUploadLease {
    const capacity = this.config.maxConcurrentUploads ?? 2;
    let slot = -1;
    for (let index = 0; index < capacity; index++) if (!this.uploadSlots.has(index)) { slot = index; break; }
    if (slot < 0) throw new EngineClientError('REQUEST_IN_PROGRESS', 'engine upload capacity is full');
    if (this.readiness !== 'up' || !this.uploadConnections[slot]?.connected)
      throw new EngineClientError('ENGINE_UNAVAILABLE', 'transfer engine is unavailable');
    this.uploadSlots.add(slot);
    let released = false;
    const current = async (): Promise<AuthenticatedEngineConnection> => {
      if (released)
        throw new EngineClientError('ENGINE_UNAVAILABLE', 'transfer engine connection is unavailable');
      await this.waitForReadyConnection();
      const currentConnection = this.uploadConnections[slot];
      if (!currentConnection?.connected) throw new EngineClientError('ENGINE_UNAVAILABLE', 'engine upload connection is unavailable');
      return currentConnection;
    };
    return {
      begin: async (input) => (await current()).beginTransfer(input),
      chunk: async (input) => (await current()).sendChunk(input),
      finalize: async (transferId, fileId) => (await current()).finalizeTransfer(transferId, fileId),
      abort: async (transferId, fileId) => (await current()).abortTransfer(transferId, fileId),
      status: async (transferId) => {
        if (released) throw new EngineClientError('ENGINE_UNAVAILABLE', 'transfer engine connection is unavailable');
        return this.getTransferStatusForLease(transferId);
      },
      export: async (transferId, fileId, onMetadata, onChunk) =>
        (await current()).exportTransfer(transferId, fileId, onMetadata, onChunk),
      releaseFinalized: async (transferId, fileId) => (await current()).releaseFinalized(transferId, fileId),
      diagnostics: () => ({ ...this.diagnosticState, uploadSocketConnected: this.uploadConnections[slot]?.connected ?? false }),
      release: () => { if (!released) { released = true; this.uploadSlots.delete(slot); } },
    };
  }

  private launchOnce(): Promise<boolean> {
    if (this.launchPromise) return this.launchPromise;
    this.launchPromise = this.launch().finally(() => { this.launchPromise = undefined; });
    return this.launchPromise;
  }

  private async launch(): Promise<boolean> {
    if (this.stopRequested) return false;
    if (!this.config.executable || !this.config.storageRoot) throw new Error('engine executable and storage root are required');
    this.setReadiness('starting');
    const secret = randomBytes(32);
    let child: ChildProcess;
    try {
      child = spawn(path.resolve(this.config.executable), [
        '--service', '--host', '127.0.0.1', '--port', '0', '--storage-root', path.resolve(this.config.storageRoot),
        '--worker-threads', String((this.config.maxConcurrentUploads ?? 2) + 1),
      ], { stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true, shell: false, env: this.childEnvironment() });
    } catch (error) {
      secret.fill(0);
      this.setReadiness('down');
      safeConsoleError('[engine] process spawn failed', { phase: 'SPAWN', reason: safeReason(error), restarting: true });
      return false;
    }
    this.child = child;
    let stderrTail = Buffer.alloc(0);
    child.stderr?.on('data', (chunk: Buffer | string) => {
      try {
        const next = Buffer.concat([stderrTail, Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)]);
        stderrTail = next.length > MAX_ENGINE_STDERR_BYTES ? Buffer.from(next.subarray(next.length - MAX_ENGINE_STDERR_BYTES)) : next;
      } catch { /* Diagnostic capture must never interfere with draining stderr. */ }
    });
    const diagnosticStderr = (): string => formatStderr(stderrTail, secret);
    this.watchExit(child, diagnosticStderr);
    child.stdin?.on('error', () => undefined);
    let port: number;
    try {
      const portPromise = waitForReadyPort(child);
      child.stdin?.write(secret);
      child.stdin?.end();
      port = await withTimeout(portPromise, this.deadlines.startupMs) ?? 0;
      if (!port) throw new Error('engine startup deadline expired before readiness');
      const connection = await withTimeout(this.protocol.connectAndAuthenticate(port, secret), this.deadlines.startupMs);
      if (!connection) throw new Error('engine authentication deadline expired');
      if (this.stopRequested || child.exitCode !== null || child.signalCode !== null) {
        connection.destroy();
        throw new Error('engine stopped during startup');
      }
      this.connection = connection;
      const capacity = this.config.maxConcurrentUploads ?? 2;
      if (!Number.isInteger(capacity) || capacity < 1 || capacity > 4) throw new Error('maxConcurrentUploads must be between 1 and 4');
      const uploadConnections: AuthenticatedEngineConnection[] = [];
      this.uploadConnections = uploadConnections;
      for (let index = 0; index < capacity; index++) {
        const uploadConnection = await withTimeout(this.protocol.connectAndAuthenticate(port, secret), this.deadlines.startupMs);
        if (!uploadConnection) throw new Error('engine upload connection authentication deadline expired');
        uploadConnections.push(uploadConnection);
      }
      if (uploadConnections.some((uploadConnection) => !uploadConnection.connected)) throw new Error('engine upload connection closed during startup');
      this.setReadiness('up');
      this.restartAttempt = 0;
      connection.onDisconnect(() => {
        if (this.stopRequested || this.connection !== connection) return;
        this.connection = undefined;
        this.setReadiness('down');
        this.child?.kill();
      });
      for (const uploadConnection of uploadConnections) uploadConnection.onDisconnect(() => {
        if (this.stopRequested || this.connection !== connection) return;
        this.connection = undefined;
        this.uploadConnections = [];
        this.setReadiness('down');
        this.child?.kill();
      });
      secret.fill(0);
      return true;
    } catch (error) {
      const stderrAtFailure = diagnosticStderr();
      const reasonAtFailure = formatStderr(Buffer.from(safeReason(error)), secret);
      secret.fill(0);
      this.setReadiness('down');
      for (const uploadConnection of this.uploadConnections) uploadConnection.destroy();
      this.uploadConnections = [];
      this.expectedExits.add(child);
      child.kill();
      await withTimeout(waitForExit(child), 1_000);
      if (this.child === child) this.child = undefined;
      safeConsoleError('[engine] startup or authentication failed', {
        phase: 'STARTUP', reason: reasonAtFailure, processState: 'terminating after startup failure', stderrTail: stderrAtFailure,
      });
      return false;
    }
  }

  private watchExit(child: ChildProcess, stderr: () => string): void {
    child.once('exit', (code: number | null, signal: NodeJS.Signals | null) => {
      if (this.child !== child) return;
      const intentional = this.expectedExits.has(child) || this.stopRequested;
      this.child = undefined;
      this.connection?.destroy();
      this.connection = undefined;
      for (const uploadConnection of this.uploadConnections) uploadConnection.destroy();
      this.uploadConnections = [];
      this.setReadiness('down');
      if (!intentional) {
        safeConsoleError('[engine] process exited unexpectedly', { exitCode: code, signal, stderrTail: stderr(), restarting: true });
        this.scheduleRestart();
      } else if (this.stopRequested) {
        safeConsoleInfo('[engine] process stopped intentionally', { exitCode: code, signal });
      }
    });
    child.once('error', (error: Error) => {
      if (this.child !== child) return;
      safeConsoleError('[engine] process error', { phase: 'PROCESS', reason: safeReason(error), stderrTail: stderr(), restarting: !this.stopRequested });
      this.child = undefined;
      this.setReadiness('down');
      this.connection?.destroy();
      this.connection = undefined;
      for (const uploadConnection of this.uploadConnections) uploadConnection.destroy();
      this.uploadConnections = [];
      if (!this.stopRequested) this.scheduleRestart();
    });
  }

  private scheduleRestart(): void {
    if (this.stopRequested || this.restartTimer || this.child) return;
    const wait = Math.min(RESTART_MAX_MS, RESTART_BASE_MS * (2 ** this.restartAttempt++));
    safeConsoleWarn('[engine] restart scheduled', { delayMs: wait, attempt: this.restartAttempt, engineState: this.readiness });
    this.restartTimer = setTimeout(() => {
      this.restartTimer = undefined;
      void this.launchOnce().then((ready) => { if (!ready) this.scheduleRestart(); });
    }, wait);
    this.restartTimer.unref();
  }

  private childEnvironment(): NodeJS.ProcessEnv {
    const allowed = ['PATH', 'Path', 'SystemRoot', 'WINDIR', 'TEMP', 'TMP'];
    const result: NodeJS.ProcessEnv = {};
    for (const key of allowed) if (process.env[key]) result[key] = process.env[key];
    return result;
  }
}

function formatStderr(bytes: Buffer, secret: Buffer): string {
  let value = bytes.toString('utf8');
  for (const token of [secret.toString('hex'), secret.toString('base64')]) if (token.length > 0) value = value.split(token).join('[redacted]');
  value = value.replace(/[0-9a-f]{64}/gi, '[redacted-token-or-digest]')
    .replace(/[A-Za-z0-9_-]{43}/g, '[redacted-capability]');
  return value.replace(/[^\x09\x0a\x0d\x20-\x7e]/g, '?').trim().slice(-MAX_ENGINE_STDERR_BYTES);
}
function safeReason(error: unknown): string {
  return error instanceof Error ? error.message.replace(/[\r\n\t]/g, ' ').slice(0, 300) : 'unknown error';
}
function safeConsoleError(message: string, details: unknown): void { try { console.error(message, details); } catch { /* Logging must not affect process control. */ } }
function safeConsoleWarn(message: string, details: unknown): void { try { console.warn(message, details); } catch { /* Logging must not affect process control. */ } }
function safeConsoleInfo(message: string, details: unknown): void { try { console.info(message, details); } catch { /* Logging must not affect process control. */ } }

function waitForReadyPort(child: ChildProcess): Promise<number> {
  return new Promise((resolve, reject) => {
    let output = '';
    const onData = (chunk: Buffer): void => {
      output += chunk.toString('utf8');
      if (output.length > 8_192) output = output.slice(-4_096);
      const match = output.match(/(?:^|\r?\n)RELAY_ENGINE_READY (\d+)(?:\r?\n|$)/);
      if (match) { cleanup(); const port = Number(match[1]); if (port > 0 && port <= 65_535) resolve(port); else reject(new Error('invalid engine port')); }
    };
    const onError = (): void => { cleanup(); reject(new Error('engine process failed to spawn')); };
    const onExit = (): void => { cleanup(); reject(new Error('engine exited before readiness')); };
    const cleanup = (): void => { child.stdout?.off('data', onData); child.off('error', onError); child.off('exit', onExit); };
    child.stdout?.on('data', onData);
    child.once('error', onError);
    child.once('exit', onExit);
  });
}

function waitForExit(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return Promise.resolve();
  return new Promise((resolve) => child.once('exit', () => resolve()));
}

async function withTimeout<T>(promise: Promise<T>, timeoutMs: number): Promise<T | undefined> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([promise, new Promise<undefined>((resolve) => { timer = setTimeout(() => resolve(undefined), timeoutMs); })]);
  } finally { if (timer) clearTimeout(timer); }
}
