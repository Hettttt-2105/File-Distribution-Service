import type { StorageAdapter } from '../../storage/storage.interface';
import type { CleanupRepository, CleanupSession, CleanupStorageRecord } from './cleanup.repository';
import type { EngineSupervisor, EngineUploadLease } from '../../engine/engine-supervisor';
import type { EnginePublicationService } from '../transfers/engine-publication.service';

export interface CleanupWorkerOptions {
  readonly intervalMs: number;
  readonly incompleteUploadTimeoutMs: number;
  readonly batchSize?: number;
  readonly engine?: Pick<EngineSupervisor, 'acquireUploadLease'>;
  readonly publication?: Pick<EnginePublicationService, 'exportArtifact'>;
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
        const protectedKeys = new Set<string>();
        let engineLeaseBusy = false;
        const acquireEngineLease = (): EngineUploadLease | undefined => {
          if (!this.options.engine) return undefined;
          try { return this.options.engine.acquireUploadLease(); }
          catch { engineLeaseBusy = true; return undefined; }
        };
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
            let lease: EngineUploadLease | undefined;
            try {
              const record = await session.getExpiredCleanupRecord(transferId);
              if (!record) continue;
              if (record.engineReleasePending) {
                if (record.storageKey) protectedKeys.add(record.storageKey);
                if (!record.fileId || !(lease = acquireEngineLease())) { counts.skipped += 1; continue; }
                await session.markEngineReleasePending(transferId, record.fileId);
                const status = await lease.status(transferId);
                if (status.state !== 'FINALIZED' && status.state !== 'NOT_FOUND') { counts.skipped += 1; continue; }
              }
              const keys = record.storageKey ? [record.storageKey] : await session.getExpiredStorageKeys(transferId);
              let allRemoved = true;
              for (const key of keys) {
                if (await this.deleteStorageKey(key, counts)) handledKeys.add(key);
                else allRemoved = false;
              }
              if (!allRemoved) continue;
              if (record.engineReleasePending) {
                const status = await lease!.status(transferId);
                if (status.state === 'FINALIZED') await lease!.releaseFinalized(transferId, record.fileId!);
                else if (status.state !== 'NOT_FOUND') { counts.skipped += 1; continue; }
                await session.clearEngineReleasePending(transferId, record.fileId!);
              }
              if (await session.deleteExpiredTransfer(transferId)) counts.deleted += 1;
            } catch (error) {
              counts.failed += 1;
              console.error('[cleanup] Expired transfer cleanup failed', errorCode(error));
            } finally {
              lease?.release();
            }
          }
          const lastId = expiredIds.at(-1);
          if (!lastId || expiredIds.length < batchSize) break;
          afterId = lastId;
        }

        // A failed query here aborts this pass before any filesystem orphan sweep.
        const records = await session.listStorageRecords();
        counts.scanned += records.length;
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
            // Do not let an orphan sweep remove a verified application copy while the DB is private.
            protectedKeys.add(record.storageKey);
            if (expired || !this.options.engine || !this.options.publication || !record.fileId ||
                !Number.isSafeInteger(record.sizeBytes) || record.sizeBytes === null || record.sizeBytes <= 0 ||
                !record.sha256 || !/^[a-f0-9]{64}$/i.test(record.sha256)) continue;
            const lease = acquireEngineLease();
            if (!lease) continue;
            try {
              const status = await lease.status(record.transferId);
              if (status.state !== 'FINALIZED' && status.state !== 'NOT_FOUND') {
                counts.skipped += 1;
                continue;
              }
              await session.markEngineReleasePending(record.transferId, record.fileId);
              const applicationFile = await this.storage.verifyFile(record.storageKey, record.sizeBytes, record.sha256);
              if (applicationFile !== 'available' && status.state === 'FINALIZED') {
                await this.options.publication.exportArtifact({ transferId: record.transferId, fileId: record.fileId,
                  originalName: record.originalName ?? '', storageKey: record.storageKey,
                  mimeType: record.mimeType ?? 'application/octet-stream', sizeBytes: record.sizeBytes, sha256: record.sha256 }, lease);
              } else if (applicationFile !== 'available' && status.state !== 'FINALIZED') {
                counts.failed += 1;
                console.error('[cleanup] Engine artifact and verified application copy are unavailable', 'ENGINE_ARTIFACT_MISSING');
                continue;
              }
              const verified = await this.storage.verifyFile(record.storageKey, record.sizeBytes, record.sha256);
              if (verified !== 'available') { counts.failed += 1; continue; }
              const promoted = await session.markRecoveredEnginePublicationReady(record);
              if (!promoted) { counts.skipped += 1; continue; }
              if (status.state === 'FINALIZED') await lease.releaseFinalized(record.transferId, record.fileId);
              if (status.state === 'FINALIZED' || status.state === 'NOT_FOUND')
                await session.clearEngineReleasePending(record.transferId, record.fileId);
              counts.recovered += 1;
            } catch (error) {
              counts.failed += 1;
              console.error('[cleanup] Engine publication reconciliation failed', errorCode(error));
            } finally { lease.release(); }
            continue;
          }
          if (record.transferStatus === 'UPLOADING' || record.transferStatus === 'VERIFYING') {
            // Protect all non-terminal transfers, including rows temporarily skipped by a DB row lock.
            protectedKeys.add(record.storageKey);
            if (record.transferUpdatedAt.getTime() <= cutoff.getTime()) counts.skipped += 1;
            continue;
          }

          if (record.transferStatus === 'READY' && !expired) {
            if (record.engineReleasePending && (!record.sha256 || !/^[a-f0-9]{64}$/i.test(record.sha256) ||
                !Number.isSafeInteger(record.sizeBytes) || record.sizeBytes === null || record.sizeBytes <= 0)) {
              protectedKeys.add(record.storageKey);
              counts.failed += 1;
              console.error('[cleanup] READY engine-backed metadata is invalid', 'TRANSFER_METADATA_INVALID');
              continue;
            }
            if (record.fileStatus !== 'COMPLETED' || record.sizeBytes === null) {
              if (record.engineReleasePending) {
                protectedKeys.add(record.storageKey);
                counts.failed += 1;
                console.error('[cleanup] READY engine-backed metadata is inconsistent', 'TRANSFER_METADATA_INVALID');
                continue;
              }
              await this.markUnavailableAndDelete(session, record, handledKeys, protectedKeys, counts);
              continue;
            }
            try {
              const state = record.engineReleasePending && record.sha256
                ? await this.storage.verifyFile(record.storageKey, record.sizeBytes, record.sha256)
                : await this.storage.checkFile(record.storageKey, record.sizeBytes);
              if (state === 'available') {
                protectedKeys.add(record.storageKey);
                if (record.engineReleasePending && record.fileId) {
                  const lease = acquireEngineLease();
                  if (lease) {
                    try {
                      await session.markEngineReleasePending(record.transferId, record.fileId);
                      const engine = await lease.status(record.transferId);
                      if (engine.state === 'FINALIZED') await lease.releaseFinalized(record.transferId, record.fileId);
                      if (engine.state === 'FINALIZED' || engine.state === 'NOT_FOUND')
                        await session.clearEngineReleasePending(record.transferId, record.fileId);
                    } catch (error) {
                      counts.failed += 1;
                      console.error('[cleanup] READY engine artifact release retry failed', errorCode(error));
                    } finally { lease.release(); }
                  }
                }
              } else if (record.engineReleasePending && record.fileId && record.sha256 &&
                  Number.isSafeInteger(record.sizeBytes) && record.sizeBytes > 0 && this.options.engine && this.options.publication) {
                const lease = acquireEngineLease();
                if (!lease) { protectedKeys.add(record.storageKey); continue; }
                try {
                  const engine = await lease.status(record.transferId);
                  if (engine.state === 'NOT_FOUND') {
                    await session.markReadyTransferUnavailable(record.transferId, record.fileId);
                    protectedKeys.add(record.storageKey);
                    counts.recovered += 1;
                    continue;
                  }
                  if (engine.state !== 'FINALIZED') { protectedKeys.add(record.storageKey); counts.skipped += 1; continue; }
                  await session.markEngineReleasePending(record.transferId, record.fileId);
                  if (!await session.beginEnginePublicationRecovery(record)) { protectedKeys.add(record.storageKey); counts.skipped += 1; continue; }
                  await this.storage.delete(record.storageKey);
                  await this.options.publication.exportArtifact({ transferId: record.transferId, fileId: record.fileId,
                    originalName: record.originalName ?? '', storageKey: record.storageKey,
                    mimeType: record.mimeType ?? 'application/octet-stream', sizeBytes: record.sizeBytes, sha256: record.sha256 }, lease);
                  if (await this.storage.verifyFile(record.storageKey, record.sizeBytes, record.sha256) !== 'available')
                    throw new Error('re-exported application file failed integrity verification');
                  if (!await session.markRecoveredEnginePublicationReady(record)) throw new Error('recovered READY state transition was not confirmed');
                  await lease.releaseFinalized(record.transferId, record.fileId);
                  await session.clearEngineReleasePending(record.transferId, record.fileId);
                  counts.recovered += 1;
                } catch (error) {
                  protectedKeys.add(record.storageKey);
                  counts.failed += 1;
                  console.error('[cleanup] READY file re-publication failed', errorCode(error));
                } finally { lease.release(); }
              } else if (record.engineReleasePending) {
                protectedKeys.add(record.storageKey);
                counts.failed += 1;
                console.error('[cleanup] Engine-backed READY file cannot be safely reconciled', 'RECOVERY_METADATA_INVALID');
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
            if (protectedKeys.has(record.storageKey)) continue;
            if (!handledKeys.has(record.storageKey) && await this.deleteStorageKey(record.storageKey, counts)) {
              handledKeys.add(record.storageKey);
            }
            continue;
          }

          if (record.transferStatus === 'FAILED' && record.engineReleasePending && record.fileId) {
            const lease = acquireEngineLease();
            if (!lease) continue;
            try {
              await session.markEngineReleasePending(record.transferId, record.fileId);
              const engine = await lease.status(record.transferId);
              const appFile = record.sizeBytes !== null && record.sha256
                ? await this.storage.verifyFile(record.storageKey, record.sizeBytes, record.sha256) : 'missing';
              if (engine.state === 'NOT_FOUND') {
                // A failed row with no engine artifact is ambiguous. Keep its remaining app file and metadata for review.
                protectedKeys.add(record.storageKey);
                counts.skipped += 1;
                continue;
              }
              if (engine.state === 'FINALIZED' && appFile === 'available') await lease.releaseFinalized(record.transferId, record.fileId);
              else if (appFile !== 'available') {
                protectedKeys.add(record.storageKey);
                counts.skipped += 1;
                continue;
              }
              await session.clearEngineReleasePending(record.transferId, record.fileId);
              if (!handledKeys.has(record.storageKey) && await this.deleteStorageKey(record.storageKey, counts))
                handledKeys.add(record.storageKey);
            } catch (error) {
              counts.failed += 1;
              console.error('[cleanup] Failed transfer engine release retry failed', errorCode(error));
            } finally { lease.release(); }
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
          if (engineLeaseBusy && artifact.kind === 'temporary') { counts.skipped += 1; continue; }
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
