import { createHash, randomUUID, timingSafeEqual } from 'node:crypto';
import type { Readable } from 'node:stream';
import type { EngineUploadLease } from '../../engine/engine-supervisor';
import { EngineClientError, type EngineTransferStatus } from '../../engine/engine-protocol';
import { AppError } from '../../utils/app-error';
import { generateOpaqueToken, hashOpaqueToken } from './token';
import type { PendingTransferInput, TransferRepository } from './transfer.repository';

export const ENGINE_CHUNK_BYTES = 512 * 1024;
const ENGINE_MAX_CHUNKS = 20_480;

export interface EngineUploadMetadata {
  readonly originalName: string;
  readonly mimeType: string;
  readonly declaredSize: number;
  readonly sha256: string;
}
export interface MultipartCompletion { readonly valid: boolean; readonly error?: unknown; }
export interface EngineUploadResult {
  readonly transferId: string;
  readonly fileId: string;
  readonly originalName: string;
  readonly mimeType: string;
  readonly sizeBytes: number;
  readonly sha256: string;
  readonly state: 'ENGINE_READY';
  readonly published: false;
  readonly managementToken: string;
}

function metadataMatches(status: EngineTransferStatus, size: number, chunks: number): boolean {
  return status.state !== 'NOT_FOUND' && status.expectedFileSize === BigInt(size) &&
    status.chunkSize === ENGINE_CHUNK_BYTES && status.totalChunks === BigInt(chunks);
}

export class EngineUploadService {
  constructor(private readonly repository: TransferRepository, private readonly maxUploadBytes: number,
    private readonly inactivityTimeoutMs = 120_000) {}

  async upload(stream: Readable, metadata: EngineUploadMetadata, multipart: Promise<MultipartCompletion>, lease: EngineUploadLease): Promise<EngineUploadResult> {
    const transferId = randomUUID();
    const fileId = randomUUID();
    const managementToken = generateOpaqueToken();
    const totalChunks = Math.ceil(metadata.declaredSize / ENGINE_CHUNK_BYTES);
    if (metadata.declaredSize <= 0 || metadata.declaredSize > this.maxUploadBytes || totalChunks < 1 || totalChunks > ENGINE_MAX_CHUNKS)
      throw new AppError('The declared upload size is not supported', 413, 'UPLOAD_SIZE_UNSUPPORTED');
    const pending: PendingTransferInput = {
      transferId, fileId, originalName: metadata.originalName, storageKey: randomUUID(), mimeType: metadata.mimeType,
      managementTokenHash: hashOpaqueToken(managementToken),
    };
    await this.repository.createPending(pending);

    let begun = false;
    let beginAttempted = false;
    let knownAbsent = false;
    let finalized = false;
    let acceptedChunks = 0n;
    let inactivityTimer: NodeJS.Timeout | undefined;
    const begin = { transferId, fileId, fileSize: BigInt(metadata.declaredSize), chunkSize: ENGINE_CHUNK_BYTES,
      totalChunks: BigInt(totalChunks), sha256: metadata.sha256.toLowerCase() };
    try {
      try {
        beginAttempted = true;
        await lease.begin(begin);
        begun = true;
      } catch (error) {
        if (error instanceof EngineClientError && error.code === 'ENGINE_REPORTED_FAILURE') { knownAbsent = true; throw error; }
        const status = await lease.status(transferId);
        if (status.state === 'NOT_FOUND') {
          knownAbsent = true;
          beginAttempted = true;
          // From this point the retry may have reached the engine; a lost reply is ambiguous.
          knownAbsent = false;
          await lease.begin(begin);
          begun = true;
        } else if (status.state === 'CREATED' && metadataMatches(status, metadata.declaredSize, totalChunks)) {
          begun = true;
        } else {
          throw new AppError('The engine could not confirm transfer creation', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
        }
      }

      const wholeHash = createHash('sha256');
      let received = 0;
      let index = 0n;
      let carry: Buffer<ArrayBufferLike> = Buffer.alloc(0);
      const armInactivityDeadline = (): void => {
        if (inactivityTimer) clearTimeout(inactivityTimer);
        inactivityTimer = setTimeout(() => stream.destroy(new AppError('Upload stream was inactive for too long', 408, 'UPLOAD_INACTIVITY_TIMEOUT')),
          this.inactivityTimeoutMs);
        inactivityTimer.unref();
      };
      armInactivityDeadline();
      const send = async (bytes: Buffer): Promise<void> => {
        const offset = index * BigInt(ENGINE_CHUNK_BYTES);
        const digest = createHash('sha256').update(bytes).digest('hex');
        try {
          const receipt = await lease.chunk({ transferId, fileId, index, offset, bytes, sha256: digest });
          if (receipt.index !== index || receipt.transferId.toLowerCase() !== transferId || receipt.fileId.toLowerCase() !== fileId)
            throw new AppError('The engine returned an invalid chunk receipt', 503, 'ENGINE_PROTOCOL_ERROR', false);
          acceptedChunks++;
          index++;
        } catch (error) {
          if (error instanceof EngineClientError && error.code === 'ENGINE_REPORTED_FAILURE') throw error;
          const status = await lease.status(transferId);
          if (!metadataMatches(status, metadata.declaredSize, totalChunks) ||
              !['CREATED', 'RECEIVING', 'READY_TO_FINALIZE'].includes(status.state))
            throw new AppError('The engine could not confirm the chunk outcome', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
          if (status.state === 'NOT_FOUND') throw new AppError('The engine no longer has this transfer session', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
          const count = status.acceptedChunks;
          if (count === index + 1n) { acceptedChunks = count; index++; return; }
          if (count !== index) throw new AppError('The engine reported an inconsistent chunk position', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
          const receipt = await lease.chunk({ transferId, fileId, index, offset, bytes, sha256: digest });
          if (receipt.index !== index || receipt.transferId.toLowerCase() !== transferId || receipt.fileId.toLowerCase() !== fileId)
            throw new AppError('The engine returned an invalid chunk receipt', 503, 'ENGINE_PROTOCOL_ERROR', false);
          acceptedChunks++; index++;
        }
      };

      for await (const part of stream) {
        armInactivityDeadline();
        const bytes = Buffer.isBuffer(part) ? part : Buffer.from(part as Uint8Array);
        received += bytes.length;
        if (received > metadata.declaredSize || received > this.maxUploadBytes)
          throw new AppError('The uploaded file exceeds its declared size or configured limit', 413, 'UPLOAD_TOO_LARGE');
        wholeHash.update(bytes);
        carry = carry.length ? Buffer.concat([carry, bytes]) : bytes;
        while (carry.length >= ENGINE_CHUNK_BYTES) {
          const chunk = carry.subarray(0, ENGINE_CHUNK_BYTES);
          carry = carry.subarray(ENGINE_CHUNK_BYTES);
          await send(chunk);
        }
      }
      if (inactivityTimer) clearTimeout(inactivityTimer);
      if (received !== metadata.declaredSize) throw new AppError('The uploaded file size does not match its declared size', 400, 'UPLOAD_SIZE_MISMATCH');
      if (carry.length) await send(carry);
      if (acceptedChunks !== BigInt(totalChunks) || index !== BigInt(totalChunks))
        throw new AppError('The engine has not durably acknowledged every chunk', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
      const actualDigest = wholeHash.digest();
      const expectedDigest = Buffer.from(metadata.sha256, 'hex');
      if (expectedDigest.length !== actualDigest.length || !timingSafeEqual(actualDigest, expectedDigest))
        throw new AppError('The uploaded content does not match its declared SHA-256 digest', 422, 'UPLOAD_DIGEST_MISMATCH');

      const completion = await multipart;
      if (!completion.valid) throw completion.error ?? new AppError('Multipart upload is invalid', 400, 'INVALID_MULTIPART');
      await this.repository.markVerifying(transferId, fileId, received);
      try { await lease.finalize(transferId, fileId); finalized = true; }
      catch (error) {
        if (error instanceof EngineClientError && error.code === 'ENGINE_REPORTED_FAILURE') throw error;
        const status = await lease.status(transferId);
        if (status.state === 'FINALIZED' && metadataMatches(status, received, totalChunks)) finalized = true;
        else if (status.state === 'READY_TO_FINALIZE' && metadataMatches(status, received, totalChunks)) {
          await lease.finalize(transferId, fileId);
          const after = await lease.status(transferId);
          if (after.state !== 'FINALIZED' || !metadataMatches(after, received, totalChunks))
            throw new AppError('The engine finalization result is indeterminate', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
          finalized = true;
        } else throw new AppError('The engine finalization result is indeterminate', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
      }
      const finalStatus = await lease.status(transferId);
      if (finalStatus.state !== 'FINALIZED' || !metadataMatches(finalStatus, received, totalChunks) || finalStatus.acceptedChunks !== BigInt(totalChunks))
        throw new AppError('The engine did not confirm a complete finalized transfer', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
      await this.repository.markEngineReady({ ...pending, sizeBytes: received, sha256: metadata.sha256.toLowerCase() });
      return { transferId, fileId, originalName: metadata.originalName, mimeType: metadata.mimeType,
        sizeBytes: received, sha256: metadata.sha256.toLowerCase(), state: 'ENGINE_READY', published: false, managementToken };
    } catch (error) {
      if (inactivityTimer) clearTimeout(inactivityTimer);
      if (begun && !finalized) {
        let removed = false;
        try {
          removed = await lease.abort(transferId, fileId);
          if (!removed) removed = (await lease.status(transferId)).state === 'NOT_FOUND';
        } catch { /* Keep UPLOADING/VERIFYING metadata when engine deletion is unconfirmed. */ }
        if (removed) await this.repository.markFailed(transferId, fileId, error instanceof AppError ? error.code : 'ENGINE_UPLOAD_FAILED').catch(() => undefined);
      } else if (!begun && (!beginAttempted || knownAbsent ||
          (error instanceof EngineClientError && error.code === 'ENGINE_REPORTED_FAILURE'))) {
        await this.repository.markFailed(transferId, fileId, error instanceof AppError ? error.code : 'ENGINE_BEGIN_FAILED').catch(() => undefined);
      }
      if (error instanceof EngineClientError) {
        if (error.code === 'ENGINE_REPORTED_FAILURE' && error.engineCode === 9)
          throw new AppError('The transfer engine has no available staging capacity', 503, 'ENGINE_CAPACITY_EXHAUSTED');
        if (error.code === 'ENGINE_REPORTED_FAILURE' && error.engineCode === 8)
          throw new AppError('The transfer conflicts with existing engine state', 409, 'ENGINE_TRANSFER_CONFLICT');
        if (error.code === 'ENGINE_REPORTED_FAILURE')
          throw new AppError('The transfer engine rejected the upload operation', 502, 'ENGINE_REJECTED_UPLOAD');
        if (error.code === 'ENGINE_UNAVAILABLE' || error.code === 'REQUEST_TIMEOUT' || error.code === 'CONNECTION_CLOSED')
          throw new AppError('The transfer engine could not confirm the upload operation', 503, 'ENGINE_OUTCOME_INDETERMINATE');
        if (error.code === 'PROTOCOL_ERROR')
          throw new AppError('The transfer engine returned an invalid response', 502, 'ENGINE_PROTOCOL_ERROR');
      }
      throw error;
    }
  }
}
