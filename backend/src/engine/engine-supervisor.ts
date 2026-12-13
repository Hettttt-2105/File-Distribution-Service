import { randomBytes } from 'node:crypto';
import { spawn, type ChildProcess } from 'node:child_process';
import path from 'node:path';
import { EngineClientError, EngineProtocolClient, type AuthenticatedEngineConnection, type EngineTransferStatus } from './engine-protocol';

const STARTUP_DEADLINE_MS = 10_000;
const SHUTDOWN_DEADLINE_MS = 5_000;
const RESTART_BASE_MS = 250;
const RESTART_MAX_MS = 10_000;

export type EngineReadiness = 'disabled' | 'starting' | 'up' | 'down';
export interface EngineSupervisorConfig { readonly enabled: boolean; readonly executable?: string; readonly storageRoot?: string; }
export interface EngineSupervisorDeadlines {
  readonly startupMs: number;
  readonly shutdownMs: number;
  readonly terminateGraceMs: number;
}
const DEFAULT_DEADLINES: EngineSupervisorDeadlines = {
  startupMs: STARTUP_DEADLINE_MS, shutdownMs: SHUTDOWN_DEADLINE_MS, terminateGraceMs: 1_000,
};

export class EngineSupervisor {
  private readiness: EngineReadiness;
  private child: ChildProcess | undefined;
  private connection: AuthenticatedEngineConnection | undefined;
  private restartTimer: NodeJS.Timeout | undefined;
  private stopRequested = false;
  private restartAttempt = 0;
  private launchPromise: Promise<boolean> | undefined;
  private statusQuery: Promise<EngineTransferStatus> | undefined;
  private readonly protocol = new EngineProtocolClient();

  constructor(private readonly config: EngineSupervisorConfig,
              private readonly deadlines: EngineSupervisorDeadlines = DEFAULT_DEADLINES) {
    this.readiness = config.enabled ? 'down' : 'disabled';
  }

  get status(): EngineReadiness { return this.readiness; }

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
    this.readiness = this.config.enabled ? 'down' : 'disabled';
    if (this.launchPromise) await withTimeout(this.launchPromise, this.deadlines.startupMs + this.deadlines.terminateGraceMs);
    if (this.statusQuery) {
      try { await withTimeout(this.statusQuery, 2_500); } catch { /* request failure must not block child shutdown */ }
    }
    const child = this.child;
    if (!child) return;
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
    const child = this.child;
    const connection = this.connection;
    if (this.readiness !== 'up' || !child || child.exitCode !== null || child.signalCode !== null || !connection?.connected)
      throw new EngineClientError('ENGINE_UNAVAILABLE', 'transfer engine is unavailable');
    if (this.statusQuery) throw new EngineClientError('REQUEST_IN_PROGRESS', 'an engine request is already in progress');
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

  private launchOnce(): Promise<boolean> {
    if (this.launchPromise) return this.launchPromise;
    this.launchPromise = this.launch().finally(() => { this.launchPromise = undefined; });
    return this.launchPromise;
  }

  private async launch(): Promise<boolean> {
    if (this.stopRequested) return false;
    if (!this.config.executable || !this.config.storageRoot) throw new Error('engine executable and storage root are required');
    this.readiness = 'starting';
    const secret = randomBytes(32);
    let child: ChildProcess;
    try {
      child = spawn(path.resolve(this.config.executable), [
        '--service', '--host', '127.0.0.1', '--port', '0', '--storage-root', path.resolve(this.config.storageRoot),
      ], { stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true, shell: false, env: this.childEnvironment() });
    } catch {
      secret.fill(0);
      this.readiness = 'down';
      console.error('[engine] startup or authentication failed');
      return false;
    }
    this.child = child;
    this.watchExit(child);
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
      this.readiness = 'up';
      this.restartAttempt = 0;
      connection.onDisconnect(() => {
        if (this.stopRequested || this.connection !== connection) return;
        this.connection = undefined;
        this.readiness = 'down';
        this.child?.kill();
      });
      secret.fill(0);
      return true;
    } catch (error) {
      secret.fill(0);
      this.readiness = 'down';
      child.kill();
      await withTimeout(waitForExit(child), 1_000);
      if (this.child === child) this.child = undefined;
      console.error('[engine] startup or authentication failed');
      return false;
    }
  }

  private watchExit(child: ChildProcess): void {
    child.once('exit', () => {
      if (this.child !== child) return;
      this.child = undefined;
      this.connection?.destroy();
      this.connection = undefined;
      this.readiness = 'down';
      if (!this.stopRequested) this.scheduleRestart();
    });
    child.once('error', () => {
      if (this.child !== child) return;
      this.readiness = 'down';
      this.connection?.destroy();
      this.connection = undefined;
    });
  }

  private scheduleRestart(): void {
    if (this.stopRequested || this.restartTimer || this.child) return;
    const wait = Math.min(RESTART_MAX_MS, RESTART_BASE_MS * (2 ** this.restartAttempt++));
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
    child.stderr?.on('data', () => undefined);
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
