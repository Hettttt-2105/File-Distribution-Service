import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Readable } from 'node:stream';
import { EngineSupervisor } from '../src/engine/engine-supervisor';
import { EngineUploadService, ENGINE_CHUNK_BYTES } from '../src/modules/transfers/engine-upload.service';
import { EnginePublicationService } from '../src/modules/transfers/engine-publication.service';
import { TransferService } from '../src/modules/transfers/transfer.service';
import { LocalStorageAdapter } from '../src/storage/local-storage.adapter';
import type { EngineReadyTransferInput } from '../src/modules/transfers/transfer.repository';
import type {
  CompletedTransfer, CompletedTransferInput, EnginePublicationRecord, PendingTransferInput, TransferRepository,
} from '../src/modules/transfers/transfer.repository';

interface BenchmarkRow {
  readonly pending: PendingTransferInput;
  sizeBytes: number;
  sha256?: string;
  status: string;
}

class BenchmarkRepository implements TransferRepository {
  readonly rows = new Map<string, BenchmarkRow>();
  async createPending(input: PendingTransferInput): Promise<void> {
    this.rows.set(input.transferId, { pending: input, sizeBytes: input.sizeBytes ?? 0, sha256: input.sha256, status: 'UPLOADING' });
  }
  async getResumableUpload(): Promise<null> { return null; }
  async touchActive(): Promise<void> {}
  async markVerifying(transferId: string, _fileId: string, sizeBytes: number): Promise<void> {
    const row = this.rows.get(transferId); if (row) { row.sizeBytes = sizeBytes; row.status = 'VERIFYING'; }
  }
  async markCompleted(input: CompletedTransferInput): Promise<CompletedTransfer> {
    const row = this.rows.get(input.transferId); if (row) row.status = 'READY';
    return completed(input);
  }
  async markEngineReady(input: EngineReadyTransferInput): Promise<void> {
    const row = this.rows.get(input.transferId); if (row) { row.sizeBytes = input.sizeBytes; row.sha256 = input.sha256; row.status = 'ENGINE_READY'; }
  }
  async beginEnginePublication(transferId: string, fileId: string): Promise<EnginePublicationRecord> {
    const row = this.rows.get(transferId);
    if (!row || row.pending.fileId !== fileId || row.status !== 'ENGINE_READY' || !row.sha256)
      throw new Error('benchmark repository publication state mismatch');
    row.status = 'EXPORTING';
    return { ...row.pending, sizeBytes: row.sizeBytes, sha256: row.sha256 };
  }
  async revertEnginePublication(transferId: string): Promise<void> {
    const row = this.rows.get(transferId); if (row) row.status = 'ENGINE_READY';
  }
  async markEnginePublished(input: EnginePublicationRecord): Promise<CompletedTransfer> {
    const row = this.rows.get(input.transferId); if (row) row.status = 'READY';
    return completed(input);
  }
  async markEngineReleased(): Promise<void> {}
  async markFailed(transferId: string): Promise<void> {
    const row = this.rows.get(transferId); if (row) row.status = 'FAILED';
  }
}

function completed(input: CompletedTransferInput | EnginePublicationRecord): CompletedTransfer {
  const now = Date.now();
  return { transferId: input.transferId, fileId: input.fileId, storageKey: input.storageKey,
    originalName: input.originalName, mimeType: input.mimeType, sizeBytes: input.sizeBytes, sha256: input.sha256,
    createdAt: new Date(now).toISOString(), expiresAt: new Date(now + 86_400_000).toISOString() };
}

function source(sizeBytes: number): Readable {
  return Readable.from((async function* () {
    for (let offset = 0; offset < sizeBytes; offset += ENGINE_CHUNK_BYTES)
      yield Buffer.alloc(Math.min(ENGINE_CHUNK_BYTES, sizeBytes - offset), 0x5a);
  })());
}

function digestFor(sizeBytes: number): string {
  const hash = createHash('sha256');
  for (let offset = 0; offset < sizeBytes; offset += ENGINE_CHUNK_BYTES)
    hash.update(Buffer.alloc(Math.min(ENGINE_CHUNK_BYTES, sizeBytes - offset), 0x5a));
  return hash.digest('hex');
}

function median(values: readonly number[]): number {
  const sorted = [...values].sort((left, right) => left - right);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[middle]! : (sorted[middle - 1]! + sorted[middle]!) / 2;
}

async function runUploads(mode: 'node-only' | 'engine-backed', sizeBytes: number, uploads: number,
  concurrency: number, repository: BenchmarkRepository, storage: LocalStorageAdapter,
  supervisor?: EngineSupervisor): Promise<{ elapsedMs: number; perUploadMs: number[]; nodeCpuMs: number; nodePeakRssMiB: number }> {
  const nodeService = new TransferService(repository, storage, { maxUploadBytes: sizeBytes });
  const engineService = supervisor ? new EngineUploadService(repository, sizeBytes) : undefined;
  const publicationService = supervisor ? new EnginePublicationService(repository, storage) : undefined;
  const expectedSha256 = digestFor(sizeBytes);
  const perUploadMs: number[] = [];
  const cpuStart = process.cpuUsage();
  const started = performance.now();
  let peakRss = process.memoryUsage().rss;
  const sample = setInterval(() => { peakRss = Math.max(peakRss, process.memoryUsage().rss); }, 20);

  let nextUpload = 0;
  const worker = async (): Promise<void> => {
    while (true) {
      const index = nextUpload++;
      if (index >= uploads) return;
      const uploadStarted = performance.now();
      if (mode === 'node-only') {
        await nodeService.uploadFile(source(sizeBytes), { originalName: `benchmark-${index}.bin`, mimeType: 'application/octet-stream' });
      } else {
        if (!supervisor || !engineService || !publicationService) throw new Error('engine benchmark is not initialized');
        const lease = supervisor.acquireUploadLease();
        try {
          const exported = await engineService.upload(source(sizeBytes), { originalName: `benchmark-${index}.bin`,
            mimeType: 'application/octet-stream', declaredSize: sizeBytes, sha256: expectedSha256 },
          Promise.resolve({ valid: true }), lease);
          await publicationService.publish(exported.transferId, exported.fileId, lease);
        } finally { lease.release(); }
      }
      perUploadMs[index] = performance.now() - uploadStarted;
    }
  };
  try {
    await Promise.all(Array.from({ length: concurrency }, worker));
  } finally { clearInterval(sample); }
  const elapsedMs = performance.now() - started;
  const cpu = process.cpuUsage(cpuStart);
  for (const row of repository.rows.values()) await storage.delete(row.pending.storageKey);
  return { elapsedMs, perUploadMs, nodeCpuMs: (cpu.user + cpu.system) / 1000,
    nodePeakRssMiB: peakRss / 1024 / 1024 };
}

async function benchmarkScenario(mode: 'node-only' | 'engine-backed', executable: string | undefined,
  sizeBytes: number, uploads: number, concurrency: number, repetitions: number) {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), `relay-${mode}-bench-`));
  const storage = new LocalStorageAdapter(path.join(root, 'application'));
  const repository = new BenchmarkRepository();
  let supervisor: EngineSupervisor | undefined;
  try {
    if (mode === 'engine-backed') {
      if (!executable) throw new Error('set RELAY_ENGINE_EXECUTABLE to a Release engine executable');
      supervisor = new EngineSupervisor({ enabled: true, executable, storageRoot: path.join(root, 'engine'), maxConcurrentUploads: concurrency });
      if (!(await supervisor.start())) throw new Error('authenticated engine startup failed');
    }
    // One complete warm-up run is excluded from reported samples.
    await runUploads(mode, sizeBytes, uploads, concurrency, repository, storage, supervisor);
    const samples = [];
    for (let repetition = 0; repetition < repetitions; repetition++)
      samples.push(await runUploads(mode, sizeBytes, uploads, concurrency, repository, storage, supervisor));
    const elapsed = samples.map((sample) => sample.elapsedMs);
    const medianElapsedMs = median(elapsed);
    return {
      mode, sizeBytes, uploadsPerRun: uploads, concurrency, warmupRuns: 1, repetitions,
      medianElapsedMs: Number(medianElapsedMs.toFixed(1)), minElapsedMs: Number(Math.min(...elapsed).toFixed(1)),
      maxElapsedMs: Number(Math.max(...elapsed).toFixed(1)),
      medianAggregateMiBPerSecond: Number(((sizeBytes * uploads / 1024 / 1024) / (medianElapsedMs / 1000)).toFixed(2)),
      medianPerUploadMs: samples[0]!.perUploadMs.map((_, index) => Number(median(samples.map((sample) => sample.perUploadMs[index]!)).toFixed(1))),
      medianNodeCpuMs: Number(median(samples.map((sample) => sample.nodeCpuMs)).toFixed(1)),
      medianNodePeakRssMiB: Number(median(samples.map((sample) => sample.nodePeakRssMiB)).toFixed(1)),
      engineCpuAndRss: 'not measured by this Node-only harness',
    };
  } finally {
    await supervisor?.stop();
    await fs.rm(root, { recursive: true, force: true });
  }
}

async function benchmarkRecovery(executable: string | undefined): Promise<{ restartAndRecoveryMs: number; recoveredAcceptedChunks: number }> {
  if (!executable) throw new Error('set RELAY_ENGINE_EXECUTABLE to a Release engine executable');
  const root = await fs.mkdtemp(path.join(os.tmpdir(), 'relay-engine-recovery-bench-'));
  const storageRoot = path.join(root, 'engine');
  const repository = new BenchmarkRepository();
  const service = new EngineUploadService(repository, 1_000_000);
  const first = new EngineSupervisor({ enabled: true, executable, storageRoot });
  let second: EngineSupervisor | undefined;
  try {
    if (!(await first.start())) throw new Error('engine startup failed before recovery benchmark');
    const lease = first.acquireUploadLease();
    try {
      const bytes = Buffer.alloc(ENGINE_CHUNK_BYTES + 1, 0x36);
      const transferId = randomUUID(); const fileId = randomUUID();
      const managementToken = randomBytes(32).toString('base64url');
      await service.initiateResumable({ transferId, fileId, managementToken, originalName: 'recovery-bench.bin',
        mimeType: 'application/octet-stream', declaredSize: bytes.length,
        sha256: createHash('sha256').update(bytes).digest('hex') }, lease);
      const chunk = bytes.subarray(0, ENGINE_CHUNK_BYTES);
      await lease.chunk({ transferId, fileId, index: 0n, offset: 0n, bytes: chunk,
        sha256: createHash('sha256').update(chunk).digest('hex') });
    } finally { lease.release(); }
    await first.stop();
    second = new EngineSupervisor({ enabled: true, executable, storageRoot });
    const started = performance.now();
    if (!(await second.start())) throw new Error('engine startup/recovery failed');
    const elapsed = performance.now() - started;
    const status = await second.getTransferStatus([...repository.rows.keys()][0]!);
    if (status.state !== 'RECEIVING' || status.acceptedChunks !== 1n) throw new Error('recovery did not restore the acknowledged chunk');
    return { restartAndRecoveryMs: Number(elapsed.toFixed(1)), recoveredAcceptedChunks: Number(status.acceptedChunks) };
  } finally {
    await second?.stop();
    await first.stop();
    await fs.rm(root, { recursive: true, force: true });
  }
}

async function main(): Promise<void> {
  const executable = process.env.RELAY_ENGINE_EXECUTABLE ?? path.resolve(process.cwd(), '../relay-engine/build-46g-release/relay-engine.exe');
  const sizes = (process.env.RELAY_BENCH_SIZES_MIB ?? '1,16').split(',').map((value) => Number(value.trim()) * 1024 * 1024);
  const uploads = Number(process.env.RELAY_BENCH_UPLOADS ?? '2');
  const repetitions = Number(process.env.RELAY_BENCH_REPETITIONS ?? '5');
  if (!Number.isInteger(uploads) || uploads < 1 || uploads > 8 || !Number.isInteger(repetitions) || repetitions < 3 || repetitions > 20 ||
      sizes.some((size) => !Number.isSafeInteger(size) || size < 1 || size > 100 * 1024 * 1024))
    throw new Error('Use RELAY_BENCH_UPLOADS=1..8, RELAY_BENCH_REPETITIONS=3..20, and RELAY_BENCH_SIZES_MIB=1..100 comma-separated');
  let version = 'unknown';
  if (process.env.RELAY_ENGINE_EXECUTABLE || await fs.access(executable).then(() => true, () => false))
    version = execFileSync(executable, ['--version'], { encoding: 'utf8' }).trim();
  console.log(JSON.stringify({ environment: { platform: `${os.type()} ${os.release()}`, architecture: os.arch(),
    cpu: os.cpus()[0]?.model ?? 'unknown', logicalCpuCount: os.cpus().length, totalMemoryBytes: os.totalmem(),
    node: process.version, engine: version, warmupRuns: 1, repetitions, sizes, uploads },
  method: 'Timer covers complete application-level upload; engine scenario includes finalize, export, verification, publication and engine release. Engine launch is excluded. CPU/RSS values measure only the Node process.' }));
  for (const size of sizes) {
    for (const concurrency of [...new Set([1, Math.min(2, uploads)])]) {
      for (const mode of ['node-only', 'engine-backed'] as const) {
        console.log(JSON.stringify(await benchmarkScenario(mode, mode === 'engine-backed' ? executable : undefined,
          size, uploads, concurrency, repetitions)));
      }
    }
  }
  console.log(JSON.stringify({ recovery: await benchmarkRecovery(executable) }));
}

void main().catch((error: unknown) => { console.error(error); process.exitCode = 1; });
