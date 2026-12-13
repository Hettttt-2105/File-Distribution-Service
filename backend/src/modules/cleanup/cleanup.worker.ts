import type { StorageAdapter } from '../../storage/storage.interface';
import type { CleanupRepository, CleanupSession, CleanupStorageRecord } from './cleanup.repository';

export interface CleanupWorkerOptions {
  readonly intervalMs: number;
  readonly incompleteUploadTimeoutMs: number;
  readonly batchSize?: number;
}

export interface CleanupSummary {
  readonly scanned: number;
  readonly recovered: number;
  readonly deleted: number;
  readonly skipped: number;
  readonly failed: number;
}

function errorCode(error: unknown): string {
  if (typeof error === 'object' && error !== null && 'code' in error && typeof error.code === 'string') {
    return error.code;
  }
  if (error instanceof Error && error.name === 'AppError') return 'STORAGE_UNAVAILABLE';
  return 'CLEANUP_ERROR';
}

function isExpired(record: CleanupStorageRecord, now: number): boolean {
  return record.expiresAt !== null && record.expiresAt.getTime() <= now;
}

export class CleanupWorker {
  private timer: NodeJS.Timeout | undefined;
  private currentRun: Promise<CleanupSummary> | null = null;

  constructor(
    private readonly repository: CleanupRepository,
    private readonly storage: StorageAdapter,
    private readonly options: CleanupWorkerOptions
  ) {}

  start(): void {
    if (this.timer) return;
    void this.runOnce();
    this.timer = setInterval(() => { void this.runOnce(); }, this.options.intervalMs);
    this.timer.unref();
  }

  async stop(): Promise<void> {
    if (this.timer) clearInterval(this.timer);
    this.timer = undefined;
    await this.currentRun?.catch(() => undefined);
  }

  runOnce(): Promise<CleanupSummary> {
    if (this.currentRun) return this.currentRun;
    const run = this.performRun().finally(() => {
      if (this.currentRun === run) this.currentRun = null;
    });
    this.currentRun = run;
    return run;
  }

  private async performRun(): Promise<CleanupSummary> {
    const counts = { scanned: 0, recovered: 0, deleted: 0, skipped: 0, failed: 0 };
    try {
      const lockResult = await this.repository.withCleanupLock(async (session) => {
        const handledKeys = new Set<string>();
        const cutoff = new Date(Date.now() - this.options.incompleteUploadTimeoutMs);

        const recovered = await session.recoverStaleTransfers(cutoff);
        counts.scanned += recovered.length;
        counts.recovered += recovered.length;
        for (const transfer of recovered) {
          for (const key of transfer.storageKeys) {
            if (await this.deleteStorageKey(key, counts)) handledKeys.add(key);
          }
        }

        const batchSize = this.options.batchSize ?? 100;
        let afterId: string | undefined;
        for (;;) {
          const expiredIds = await session.listExpiredTransfers(batchSize, afterId);
          counts.scanned += expiredIds.length;
          for (const transferId of expiredIds) {
            try {
              const keys = await session.getExpiredStorageKeys(transferId);
              let allRemoved = true;
              for (const key of keys) {
                if (await this.deleteStorageKey(key, counts)) handledKeys.add(key);
                else allRemoved = false;
              }
              if (!allRemoved) continue;
              if (await session.deleteExpiredTransfer(transferId)) counts.deleted += 1;
            } catch (error) {
              counts.failed += 1;
              console.error('[cleanup] Expired transfer cleanup failed', errorCode(error));
            }
          }
          const lastId = expiredIds.at(-1);
          if (!lastId || expiredIds.length < batchSize) break;
          afterId = lastId;
        }

        // A failed query here aborts this pass before any filesystem orphan sweep.
        const records = await session.listStorageRecords();
        counts.scanned += records.length;
        const protectedKeys = new Set<string>();
        const now = Date.now();

        for (const record of records) {
          if (!record.storageKey) {
            if (record.transferStatus === 'READY' && !isExpired(record, now)) {
              try {
                if (await session.markReadyTransferUnavailable(record.transferId, record.fileId)) counts.recovered += 1;
              } catch (error) {
                counts.failed += 1;
                console.error('[cleanup] READY transfer metadata repair failed', errorCode(error));
              }
            }
            continue;
          }

          const expired = isExpired(record, now);
          if (record.transferStatus === 'ENGINE_READY' || record.transferStatus === 'EXPORTING') {
            // This key is a reserved application key; the actual staged artifact is engine-owned.
            protectedKeys.add(record.storageKey);
            continue;
          }
          if (record.transferStatus === 'UPLOADING' || record.transferStatus === 'VERIFYING') {
            // Protect all non-terminal transfers, including rows temporarily skipped by a DB row lock.
            protectedKeys.add(record.storageKey);
            if (record.transferUpdatedAt.getTime() <= cutoff.getTime()) counts.skipped += 1;
            continue;
          }

          if (record.transferStatus === 'READY' && !expired) {
            if (record.fileStatus !== 'COMPLETED' || record.sizeBytes === null) {
              await this.markUnavailableAndDelete(session, record, handledKeys, protectedKeys, counts);
              continue;
            }
            try {
              const state = await this.storage.checkFile(record.storageKey, record.sizeBytes);
              if (state === 'available') {
                protectedKeys.add(record.storageKey);
              } else {
                await this.markUnavailableAndDelete(session, record, handledKeys, protectedKeys, counts);
              }
            } catch (error) {
              // Permission or I/O errors are not evidence that the database is stale.
              protectedKeys.add(record.storageKey);
              counts.failed += 1;
              console.error('[cleanup] READY file inspection failed', errorCode(error));
            }
            continue;
          }

          if (record.transferStatus === 'READY' && expired) {
            // If expiry deletion failed earlier, retry the physical file but keep the expired row for another pass.
            if (!handledKeys.has(record.storageKey) && await this.deleteStorageKey(record.storageKey, counts)) {
              handledKeys.add(record.storageKey);
            }
            continue;
          }

          if (record.transferStatus === 'FAILED' && !handledKeys.has(record.storageKey)) {
            if (await this.deleteStorageKey(record.storageKey, counts)) handledKeys.add(record.storageKey);
          }
        }

        const inventory = await this.storage.listArtifacts();
        counts.scanned += inventory.artifacts.length;
        counts.skipped += inventory.ignoredEntries;
        const orphanGraceCutoff = Date.now() - this.options.incompleteUploadTimeoutMs;
        const visited = new Set<string>();
        for (const artifact of inventory.artifacts) {
          if (visited.has(artifact.storageKey)) continue;
          visited.add(artifact.storageKey);
          if (protectedKeys.has(artifact.storageKey) || handledKeys.has(artifact.storageKey)) continue;
          if (artifact.modifiedAt.getTime() > orphanGraceCutoff) {
            counts.skipped += 1;
            continue;
          }
          if (await this.deleteStorageKey(artifact.storageKey, counts)) handledKeys.add(artifact.storageKey);
        }
      });

      if (!lockResult.acquired) counts.skipped += 1;
      console.info('[cleanup] Run complete', { ...counts, lockAcquired: lockResult.acquired });
    } catch (error) {
      counts.failed += 1;
      console.error('[cleanup] Run failed', {
        ...counts,
        error: errorCode(error),
        note: 'filesystem orphan sweep was skipped when database state was unavailable',
      });
    }
    return counts;
  }

  private async markUnavailableAndDelete(
    session: CleanupSession,
    record: CleanupStorageRecord,
    handledKeys: Set<string>,
    protectedKeys: Set<string>,
    counts: { scanned: number; recovered: number; deleted: number; skipped: number; failed: number }
  ): Promise<void> {
    try {
      const changed = await session.markReadyTransferUnavailable(record.transferId, record.fileId);
      if (!changed) {
        counts.skipped += 1;
        return;
      }
      counts.recovered += 1;
      if (await this.deleteStorageKey(record.storageKey!, counts)) handledKeys.add(record.storageKey!);
    } catch (error) {
      if (record.storageKey) protectedKeys.add(record.storageKey);
      counts.failed += 1;
      console.error('[cleanup] Missing READY file state update failed', errorCode(error));
    }
  }

  private async deleteStorageKey(
    storageKey: string,
    counts: { deleted: number; failed: number }
  ): Promise<boolean> {
    try {
      await this.storage.delete(storageKey);
      counts.deleted += 1;
      return true;
    } catch (error) {
      counts.failed += 1;
      console.error('[cleanup] Storage artifact deletion failed', errorCode(error));
      return false;
    }
  }
}
