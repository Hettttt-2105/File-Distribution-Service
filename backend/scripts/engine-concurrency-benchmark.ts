import { createHash } from 'node:crypto';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Readable } from 'node:stream';
import { EngineSupervisor } from '../src/engine/engine-supervisor';
import { EngineUploadService, ENGINE_CHUNK_BYTES } from '../src/modules/transfers/engine-upload.service';
import type { CompletedTransfer, CompletedTransferInput, PendingTransferInput, TransferRepository } from '../src/modules/transfers/transfer.repository';

class BenchmarkRepository implements TransferRepository {
  async createPending(_input: PendingTransferInput): Promise<void> {}
  async getResumableUpload(): Promise<null> { return null; }
  async touchActive(): Promise<void> {}
  async markVerifying(): Promise<void> {}
  async markCompleted(_input: CompletedTransferInput): Promise<CompletedTransfer> { throw new Error('not used'); }
  async markEngineReady(): Promise<void> {}
  async beginEnginePublication(): Promise<never> { throw new Error('not used'); }
  async revertEnginePublication(): Promise<void> {}
  async markEnginePublished(_input: CompletedTransferInput): Promise<CompletedTransfer> { throw new Error('not used'); }
  async markEngineReleased(): Promise<void> {}
  async markFailed(): Promise<void> {}
}

function source(size: number): Readable {
  return Readable.from((async function* () {
    for (let offset = 0; offset < size; offset += ENGINE_CHUNK_BYTES)
      yield Buffer.alloc(Math.min(ENGINE_CHUNK_BYTES, size - offset), 0x5a);
  })());
}

function digestFor(size: number): string {
  const hash = createHash('sha256');
  for (let offset = 0; offset < size; offset += ENGINE_CHUNK_BYTES)
    hash.update(Buffer.alloc(Math.min(ENGINE_CHUNK_BYTES, size - offset), 0x5a));
  return hash.digest('hex');
}

async function scenario(executable: string, sizeBytes: number, uploads: number, concurrency: number) {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), 'relay-engine-bench-'));
  const supervisor = new EngineSupervisor({ enabled: true, executable, storageRoot: path.join(root, 'engine'), maxConcurrentUploads: concurrency });
  try {
    if (!(await supervisor.start())) throw new Error('authenticated engine startup failed');
    const service = new EngineUploadService(new BenchmarkRepository(), Math.max(sizeBytes, 1));
    const perUploadMs: number[] = [];
    const cpuStart = process.cpuUsage(); const start = performance.now();
    let peakRss = process.memoryUsage().rss;
    const sample = setInterval(() => { peakRss = Math.max(peakRss, process.memoryUsage().rss); }, 50);
    let next = 0;
    const worker = async (): Promise<void> => {
      while (true) {
        const index = next++;
        if (index >= uploads) return;
        const transferStarted = performance.now();
        const lease = supervisor.acquireUploadLease();
        try {
          const result = await service.upload(source(sizeBytes), { originalName: `bench-${index}.bin`,
            mimeType: 'application/octet-stream', declaredSize: sizeBytes, sha256: digestFor(sizeBytes) },
          Promise.resolve({ valid: true }), lease);
          await lease.releaseFinalized(result.transferId, result.fileId);
          perUploadMs[index] = performance.now() - transferStarted;
        } finally { lease.release(); }
      }
    };
    await Promise.all(Array.from({ length: concurrency }, worker));
    clearInterval(sample);
    const elapsedMs = performance.now() - start;
    const cpu = process.cpuUsage(cpuStart);
    return { sizeBytes, uploads, concurrency, elapsedMs: Math.round(elapsedMs), aggregateMiBPerSecond:
      Number(((sizeBytes * uploads / 1024 / 1024) / (elapsedMs / 1000)).toFixed(2)),
      perUploadMs: perUploadMs.map((value) => Math.round(value)), nodeCpuMs: Math.round((cpu.user + cpu.system) / 1000),
      nodePeakRssMiB: Number((peakRss / 1024 / 1024).toFixed(1)) };
  } finally {
    await supervisor.stop();
    await fs.rm(root, { recursive: true, force: true });
  }
}

const executable = process.env.RELAY_ENGINE_EXECUTABLE ?? path.resolve(process.cwd(), '../relay-engine/build-46g-release/relay-engine.exe');
const sizes = (process.env.RELAY_BENCH_SIZES_MIB ?? '1,16').split(',').map((value) => Number(value.trim()) * 1024 * 1024);
const uploads = Number(process.env.RELAY_BENCH_UPLOADS ?? '2');
if (!Number.isInteger(uploads) || uploads < 2 || uploads > 8 || sizes.some((size) => !Number.isSafeInteger(size) || size < 1 || size > 256 * 1024 * 1024))
  throw new Error('Use RELAY_BENCH_UPLOADS=2..8 and RELAY_BENCH_SIZES_MIB=1..256 comma-separated');

async function main(): Promise<void> {
  for (const size of sizes) {
    const baseline = await scenario(executable, size, uploads, 1);
    const bounded = await scenario(executable, size, uploads, Math.min(3, uploads));
    console.log(JSON.stringify({ baseline, bounded }));
  }
}

void main().catch((error: unknown) => { console.error(error); process.exitCode = 1; });
