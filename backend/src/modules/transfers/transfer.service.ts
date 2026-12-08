import { randomUUID } from 'node:crypto';
import type { StorageAdapter, UploadStream } from '../../storage/storage.interface';
import { AppError } from '../../utils/app-error';
import type { CompletedTransfer, PendingTransferInput, TransferRepository } from './transfer.repository';
import { generateOpaqueToken, hashOpaqueToken } from './token';

export interface UploadFileMetadata {
  readonly originalName: string;
  readonly mimeType: string;
}

export interface UploadLimits {
  readonly maxUploadBytes: number;
  readonly heartbeatIntervalMs?: number;
}

const DEFAULT_UPLOAD_HEARTBEAT_INTERVAL_MS = 30_000;

export interface CompletedUpload extends CompletedTransfer {
  readonly managementToken: string;
}

export class TransferService {
  constructor(
    private readonly repository: TransferRepository,
    private readonly storage: StorageAdapter,
    private readonly limits: UploadLimits
  ) {}

  async uploadFile(stream: UploadStream, metadata: UploadFileMetadata): Promise<CompletedUpload> {
    const transferId = randomUUID();
    const fileId = randomUUID();
    const managementToken = generateOpaqueToken();
    const heartbeatIntervalMs = this.limits.heartbeatIntervalMs ?? DEFAULT_UPLOAD_HEARTBEAT_INTERVAL_MS;
    let lastHeartbeatAt = Date.now();
    const onActivity = async (): Promise<void> => {
      const now = Date.now();
      if (now - lastHeartbeatAt < heartbeatIntervalMs) return;
      await this.repository.touchActive(transferId);
      lastHeartbeatAt = Date.now();
    };
    const pending: PendingTransferInput = {
      transferId,
      fileId,
      originalName: metadata.originalName,
      storageKey: randomUUID(),
      mimeType: metadata.mimeType,
      managementTokenHash: hashOpaqueToken(managementToken),
    };

    // Persist PENDING metadata before consuming bytes, so failed uploads are never READY.
    await this.repository.createPending(pending);
    try {
      const stored = await this.storage.writeAndVerify(stream, {
        storageKey: pending.storageKey,
        maxBytes: this.limits.maxUploadBytes,
        onActivity,
        onWritten: (sizeBytes) => this.repository.markVerifying(transferId, fileId, sizeBytes),
      });
      return { ...(await this.repository.markCompleted({ ...pending, ...stored })), managementToken };
    } catch (error) {
      await this.cleanupFailedUpload(pending, error);
      throw error;
    }
  }

  async failCompletedUpload(upload: CompletedTransfer): Promise<void> {
    await this.storage.delete(upload.storageKey).catch((error: unknown) => {
      console.error('[storage] Failed to remove a completed file from an invalid multipart request', error);
    });
    await this.repository.markFailed(upload.transferId, upload.fileId, 'MULTIPART_REQUEST_INVALID');
  }

  private async cleanupFailedUpload(pending: PendingTransferInput, error: unknown): Promise<void> {
    await this.storage.delete(pending.storageKey).catch((cleanupError: unknown) => {
      console.error('[storage] Failed to clean up an incomplete upload', cleanupError);
    });

    const failureCode = error instanceof AppError ? error.code : 'UPLOAD_FAILED';
    await this.repository.markFailed(pending.transferId, pending.fileId, failureCode).catch((databaseError: unknown) => {
      console.error('[transfers] Failed to mark an incomplete upload as failed', databaseError);
    });
  }
}
