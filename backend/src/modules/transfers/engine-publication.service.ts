import type { EngineUploadLease } from '../../engine/engine-supervisor';
import type { StorageAdapter } from '../../storage/storage.interface';
import { AppError } from '../../utils/app-error';
import type { CompletedTransfer, EnginePublicationRecord, TransferRepository } from './transfer.repository';

function engineErrorCode(error: unknown): string {
  return typeof error === 'object' && error !== null && 'code' in error ? String(error.code) :
    error instanceof Error ? error.name : 'UNKNOWN';
}

export class EnginePublicationService {
  constructor(private readonly repository: TransferRepository, private readonly storage: StorageAdapter) {}

  async publish(transferId: string, fileId: string, lease: EngineUploadLease): Promise<CompletedTransfer> {
    let record;
    try { record = await this.repository.beginEnginePublication(transferId, fileId); }
    catch { throw new AppError('The engine transfer is not available for publication', 409, 'ENGINE_PUBLICATION_CONFLICT'); }

    try {
      await this.exportArtifact(record, lease);
    } catch (error) {
      // publishExport removes its temporary file on every pre-install failure. Leave the engine artifact intact.
      await this.repository.revertEnginePublication(transferId, fileId).catch(() => undefined);
      if (error instanceof AppError) throw error;
      throw new AppError('The file could not be safely exported from the transfer engine', 503, 'ENGINE_EXPORT_FAILED', false);
    }

    // A DB error here is ambiguous: preserve the installed file and EXPORTING metadata for Phase 4.6F.
    let completed: CompletedTransfer;
    try { completed = await this.repository.markEnginePublished(record); }
    catch { throw new AppError('The file was published but its database state needs reconciliation', 503, 'PUBLICATION_STATE_INDETERMINATE', false); }

    try {
      if (await lease.releaseFinalized(transferId, fileId)) await this.repository.markEngineReleased(transferId, fileId);
    } catch (error) {
      try { console.warn('[engine] Published artifact release remains pending', { operation: 'RELEASE', phase: 'AFTER_PUBLICATION',
        transferId, fileId, errorCode: engineErrorCode(error), engine: lease.diagnostics?.(), safeToRetry: true }); } catch { /* Logging must not affect publication. */ }
    }
    return completed;
  }

  async exportArtifact(record: EnginePublicationRecord, lease: EngineUploadLease): Promise<void> {
    const startedAt = Date.now();
    try {
      await this.storage.publishExport(record.storageKey, record.sizeBytes, record.sha256, async (writeChunk) => {
        let sawMetadata = false;
        await lease.export(record.transferId, record.fileId, async (metadata) => {
          if (sawMetadata || metadata.transferId.toLowerCase() !== record.transferId.toLowerCase() ||
              metadata.fileId.toLowerCase() !== record.fileId.toLowerCase() || metadata.sizeBytes !== BigInt(record.sizeBytes) ||
              metadata.sha256.toLowerCase() !== record.sha256.toLowerCase())
            throw new AppError('The engine export metadata does not match the stored transfer', 502, 'ENGINE_EXPORT_INVALID', false);
          sawMetadata = true;
        }, async (chunk) => {
          if (!sawMetadata) throw new AppError('The engine sent file data before export metadata', 502, 'ENGINE_EXPORT_INVALID', false);
          await writeChunk(chunk);
        });
        if (!sawMetadata) throw new AppError('The engine omitted export metadata', 502, 'ENGINE_EXPORT_INVALID', false);
      });
    } catch (error) {
      try { console.error('[engine] export failed', { operation: 'EXPORT', phase: 'STREAM_AND_VERIFY',
        transferId: record.transferId, fileId: record.fileId, errorCode: engineErrorCode(error), elapsedMs: Date.now() - startedAt,
        engine: lease.diagnostics?.(), safeToRetry: true }); } catch { /* Logging must not affect publication. */ }
      if (error instanceof AppError) throw error;
      throw new AppError('The file could not be safely exported from the transfer engine', 503, 'ENGINE_EXPORT_FAILED', false);
    }
  }
}
