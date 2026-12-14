import { createHash, randomUUID, timingSafeEqual } from 'node:crypto';
import type { Readable } from 'node:stream';
import type { EngineUploadLease } from '../../engine/engine-supervisor';
import { EngineClientError, type EngineChunkReceipt, type EngineTransferStatus } from '../../engine/engine-protocol';
import { AppError } from '../../utils/app-error';
import { generateOpaqueToken, hashOpaqueToken } from './token';
import type { PendingTransferInput, TransferRepository } from './transfer.repository';

export const ENGINE_CHUNK_BYTES = 512 * 1024;
const ENGINE_MAX_CHUNKS = 20_480;
const ENGINE_CONFLICT_ERROR_CODE = 8;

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

function summarizeEngineFailure(error: unknown) {
  if (error instanceof EngineClientError) return { code: error.code, engineCode: error.engineCode ?? null,
    elapsedMs: error.diagnostics?.elapsedMs ?? null, timeoutMs: error.diagnostics?.timeoutMs ?? null,
    socketConnected: error.diagnostics?.socketConnected ?? null };
  return { code: 'UNKNOWN', engineCode: null, elapsedMs: null, timeoutMs: null, socketConnected: null,
    errorType: error instanceof Error ? error.name : typeof error };
}

function recordBeginReconciliation(details: Record<string, unknown>): void {
  try { console.error('[engine] resumable BEGIN reconciliation', details); } catch { /* Diagnostics must not affect upload control flow. */ }
}

function recordEngineFailure(operation: string, phase: string, transferId: string, error: unknown,
  lease: EngineUploadLease, extra: Record<string, unknown> = {}): void {
  try {
    console.error('[engine] resumable operation failed', { operation, phase, transferId,
      error: summarizeEngineFailure(error), engine: lease.diagnostics?.() ?? { engineState: 'unknown' }, ...extra });
  } catch { /* Diagnostics must not affect upload control flow. */ }
}

export class EngineUploadService {
  private readonly activeTransferOperations = new Set<string>();
  constructor(private readonly repository: TransferRepository, private readonly maxUploadBytes: number,
    private readonly inactivityTimeoutMs = 120_000) {}

  async initiateResumable(input: EngineUploadMetadata & { transferId: string; fileId: string; managementToken: string },
    lease: EngineUploadLease): Promise<{ transferId: string; fileId: string; totalChunks: number; chunkSize: number }> {
    const totalChunks = Math.ceil(input.declaredSize / ENGINE_CHUNK_BYTES);
    if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(input.transferId) ||
        !/^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(input.fileId) ||
        !/^[A-Za-z0-9_-]{43}$/.test(input.managementToken) || input.declaredSize <= 0 ||
        input.declaredSize > this.maxUploadBytes || totalChunks > ENGINE_MAX_CHUNKS || !/^[a-f0-9]{64}$/i.test(input.sha256))
      throw new AppError('The resumable upload metadata is invalid or exceeds configured limits', 400, 'INVALID_UPLOAD_METADATA');
    const pending: PendingTransferInput = { transferId: input.transferId.toLowerCase(), fileId: input.fileId.toLowerCase(),
      originalName: input.originalName, storageKey: randomUUID(), mimeType: input.mimeType,
      managementTokenHash: hashOpaqueToken(input.managementToken), sizeBytes: input.declaredSize, sha256: input.sha256.toLowerCase() };
    let existing: Awaited<ReturnType<TransferRepository['getResumableUpload']>> | null = null;
    try { await this.repository.createPending(pending); }
    catch {
      existing = await this.repository.getResumableUpload(pending.transferId, pending.fileId, pending.managementTokenHash);
      if (!existing || existing.sizeBytes !== input.declaredSize || existing.sha256.toLowerCase() !== input.sha256.toLowerCase() ||
          existing.originalName !== input.originalName || existing.mimeType !== input.mimeType)
        throw new AppError('The transfer ID is already in use or cannot be resumed', 409, 'UPLOAD_IDEMPOTENCY_CONFLICT');
    }
    if (existing && existing.transferStatus !== 'UPLOADING')
      return { transferId: pending.transferId, fileId: pending.fileId, totalChunks, chunkSize: ENGINE_CHUNK_BYTES };
    const begin = { transferId: pending.transferId, fileId: pending.fileId, fileSize: BigInt(input.declaredSize),
      chunkSize: ENGINE_CHUNK_BYTES, totalChunks: BigInt(totalChunks), sha256: input.sha256.toLowerCase() };
    const beginStartedAt = Date.now();
    try { await lease.begin(begin); }
    catch (beginError) {
      const beginElapsedMs = Date.now() - beginStartedAt;
      let status: EngineTransferStatus | undefined;
      let reconciliationError: unknown;
      const reconciliationStartedAt = Date.now();
      try { status = await lease.status(pending.transferId); }
      catch (error) { reconciliationError = error; }
      const metadataMatchesRequest = status !== undefined && metadataMatches(status, input.declaredSize, totalChunks);
      const acceptableState = status !== undefined && ['CREATED', 'RECEIVING', 'READY_TO_FINALIZE', 'FINALIZED'].includes(status.state);
      const reconciledFound = metadataMatchesRequest && acceptableState;
      let validationBeginError: unknown;
      let confirmed = false;
      if (reconciledFound) {
        // Status omits file ID and whole-file digest. Only after status confirms
        // an existing session do we repeat the exact idempotent BEGIN; its ACK
        // proves that the engine accepted all metadata, including both fields.
        try { await lease.begin(begin); confirmed = true; }
        catch (error) { validationBeginError = error; }
      }
      const reconciliationResult = reconciliationError ? 'FAILED' : status?.state === 'NOT_FOUND' ? 'NOT_FOUND' :
        status?.state === 'FAILED' ? 'FAILED' : !metadataMatchesRequest ? 'MISMATCH' :
          !acceptableState ? 'INVALID_STATE' : validationBeginError instanceof EngineClientError &&
            validationBeginError.engineCode === ENGINE_CONFLICT_ERROR_CODE ? 'METADATA_CONFLICT' :
            validationBeginError ? 'VALIDATION_FAILED' : 'FOUND';
      recordBeginReconciliation({ operation: 'BEGIN', phase: 'STATUS_RECONCILIATION', transferId: pending.transferId,
        beginError: summarizeEngineFailure(beginError), beginElapsedMs,
        reconciliation: reconciliationResult,
        reconciliationError: reconciliationError ? summarizeEngineFailure(reconciliationError) : null,
        metadataValidationError: validationBeginError ? summarizeEngineFailure(validationBeginError) : null,
        reconciliationElapsedMs: Date.now() - reconciliationStartedAt,
        engine: lease.diagnostics?.() ?? { engineState: 'unknown', controlSocketConnected: null, uploadSocketConnected: null },
        foundState: status?.state ?? null, metadataMatched: metadataMatchesRequest,
        safeToRetry: false, duplicateBeginSent: reconciledFound, duplicateBeginWasStatusGated: reconciledFound });
      if (!confirmed)
        throw new AppError('The engine could not confirm resumable transfer creation; retry with the same transfer credentials', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
    }
    return { transferId: pending.transferId, fileId: pending.fileId, totalChunks, chunkSize: ENGINE_CHUNK_BYTES };
  }

  async getResumableStatus(transferId: string, fileId: string, capability: string,
    readEngineStatus: (transferId: string) => Promise<EngineTransferStatus>) {
    const metadata = await this.getAuthorizedResumable(transferId, fileId, capability);
    const totalChunks = Math.ceil(metadata.sizeBytes / ENGINE_CHUNK_BYTES);
    if (metadata.transferStatus === 'READY') return { metadata, status: { state: 'READY', acceptedChunks: BigInt(totalChunks), totalChunks: BigInt(totalChunks), chunkSize: ENGINE_CHUNK_BYTES } };
    if (metadata.transferStatus === 'ENGINE_READY' || metadata.transferStatus === 'EXPORTING')
      return { metadata, status: { state: 'PUBLISHING', acceptedChunks: BigInt(totalChunks), totalChunks: BigInt(totalChunks), chunkSize: ENGINE_CHUNK_BYTES } };
    const status = await readEngineStatus(transferId);
    if (status.state === 'FINALIZED' && ['UPLOADING', 'VERIFYING'].includes(metadata.transferStatus)) {
      if (metadata.transferStatus === 'UPLOADING') await this.repository.markVerifying(transferId, fileId, metadata.sizeBytes);
      await this.repository.markEngineReady({ transferId, fileId, originalName: metadata.originalName, storageKey: metadata.storageKey,
        mimeType: metadata.mimeType, sizeBytes: metadata.sizeBytes, sha256: metadata.sha256,
        managementTokenHash: hashOpaqueToken(capability) });
      return { metadata: { ...metadata, transferStatus: 'ENGINE_READY' }, status: {
        state: 'PUBLISHING', acceptedChunks: BigInt(totalChunks), totalChunks: BigInt(totalChunks), chunkSize: ENGINE_CHUNK_BYTES } };
    }
    if (status.state === 'NOT_FOUND' || !metadataMatches(status, metadata.sizeBytes, totalChunks))
      throw new AppError('The transfer engine cannot confirm this upload', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
    return { metadata, status };
  }

  async uploadResumableChunk(transferId: string, fileId: string, capability: string, index: number,
    digest: string, stream: Readable, lease: EngineUploadLease, onActivity?: () => void): Promise<{ acceptedChunks: number; totalChunks: number }> {
    if (!Number.isSafeInteger(index) || index < 0 || !/^[a-f0-9]{64}$/i.test(digest))
      throw new AppError('Chunk index or SHA-256 is invalid', 400, 'INVALID_CHUNK_METADATA');
    if (this.activeTransferOperations.has(transferId)) throw new AppError('Another upload operation is active for this transfer', 409, 'TRANSFER_OPERATION_BUSY');
    this.activeTransferOperations.add(transferId);
    try {
      const metadata = await this.getAuthorizedResumable(transferId, fileId, capability);
      if (metadata.transferStatus !== 'UPLOADING')
        throw new AppError('The upload is no longer accepting finalization requests', 409, 'UPLOAD_NOT_ACTIVE');
      const totalChunks = Math.ceil(metadata.sizeBytes / ENGINE_CHUNK_BYTES);
      if (index >= totalChunks) throw new AppError('Chunk index is outside the declared transfer', 416, 'CHUNK_OUT_OF_RANGE');
      const expectedLength = Math.min(ENGINE_CHUNK_BYTES, metadata.sizeBytes - index * ENGINE_CHUNK_BYTES);
      const chunks: Buffer[] = []; let length = 0;
      for await (const part of stream) {
        onActivity?.();
        const bytes = Buffer.isBuffer(part) ? part : Buffer.from(part as Uint8Array);
        length += bytes.length;
        if (length > expectedLength) throw new AppError('Chunk body exceeds its expected size', 413, 'CHUNK_TOO_LARGE');
        chunks.push(bytes);
      }
      if (length !== expectedLength) throw new AppError('Chunk body is incomplete', 400, 'CHUNK_SIZE_MISMATCH');
      const bytes = Buffer.concat(chunks, length);
      const actualDigest = createHash('sha256').update(bytes).digest('hex');
      if (actualDigest.toLowerCase() !== digest.toLowerCase()) throw new AppError('Chunk SHA-256 does not match its body', 422, 'CHUNK_DIGEST_MISMATCH');
      let status: EngineTransferStatus;
      try { status = await lease.status(transferId); }
      catch (error) { recordEngineFailure('CHUNK', 'PRE_WRITE_STATUS', transferId, error, lease, { chunkIndex: index, safeToRetry: true }); throw error; }
      if (status.state === 'NOT_FOUND' || !metadataMatches(status, metadata.sizeBytes, totalChunks) || !['CREATED', 'RECEIVING', 'READY_TO_FINALIZE'].includes(status.state))
        throw new AppError('The engine upload is not active', 409, 'UPLOAD_NOT_ACTIVE');
      if (BigInt(index) > status.acceptedChunks) throw new AppError('Chunks must be uploaded in order', 409, 'CHUNK_OUT_OF_ORDER');
      const offset = BigInt(index * ENGINE_CHUNK_BYTES);
      let receipt: EngineChunkReceipt;
      try { receipt = await lease.chunk({ transferId, fileId, index: BigInt(index), offset, bytes, sha256: actualDigest }); }
      catch (error) { recordEngineFailure('CHUNK', 'WRITE_OR_ACK', transferId, error, lease,
        { chunkIndex: index, bytes: length, safeToRetry: true }); throw error; }
      if (receipt.index !== BigInt(index) || receipt.transferId.toLowerCase() !== transferId.toLowerCase() || receipt.fileId.toLowerCase() !== fileId.toLowerCase())
        throw new AppError('The engine returned an invalid chunk receipt', 502, 'ENGINE_PROTOCOL_ERROR', false);
      let after: EngineTransferStatus;
      try { after = await lease.status(transferId); }
      catch (error) { recordEngineFailure('CHUNK', 'ACK_RECONCILIATION', transferId, error, lease,
        { chunkIndex: index, safeToRetry: true }); throw error; }
      if (after.state === 'NOT_FOUND' || !metadataMatches(after, metadata.sizeBytes, totalChunks) || after.acceptedChunks < BigInt(index + 1))
        throw new AppError('The engine did not durably acknowledge this chunk', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
      return { acceptedChunks: Number(after.acceptedChunks), totalChunks };
    } finally { this.activeTransferOperations.delete(transferId); }
  }

  async finalizeResumable(transferId: string, fileId: string, capability: string, lease: EngineUploadLease): Promise<EngineUploadResult> {
    if (this.activeTransferOperations.has(transferId)) throw new AppError('Another upload operation is active for this transfer', 409, 'TRANSFER_OPERATION_BUSY');
    this.activeTransferOperations.add(transferId);
    try {
      const metadata = await this.getAuthorizedResumable(transferId, fileId, capability);
      if (!['UPLOADING', 'VERIFYING'].includes(metadata.transferStatus))
        throw new AppError('The upload is no longer active', 409, 'UPLOAD_NOT_ACTIVE');
      const totalChunks = Math.ceil(metadata.sizeBytes / ENGINE_CHUNK_BYTES);
      let status: EngineTransferStatus;
      try { status = await lease.status(transferId); }
      catch (error) { recordEngineFailure('FINALIZE', 'PRE_FINALIZE_STATUS', transferId, error, lease, { safeToRetry: true }); throw error; }
      if (status.state === 'NOT_FOUND' || !metadataMatches(status, metadata.sizeBytes, totalChunks) || status.acceptedChunks !== BigInt(totalChunks))
        throw new AppError('The engine has not durably acknowledged every chunk', 409, 'UPLOAD_INCOMPLETE');
      const pending: PendingTransferInput = { transferId, fileId, originalName: metadata.originalName,
        storageKey: metadata.storageKey, mimeType: metadata.mimeType, managementTokenHash: hashOpaqueToken(capability) };
      if (metadata.transferStatus === 'UPLOADING') await this.repository.markVerifying(transferId, fileId, metadata.sizeBytes);
      const finalizeStartedAt = Date.now();
      try { await lease.finalize(transferId, fileId); }
      catch (finalizeError) {
        let reconciliationError: unknown;
        try { status = await lease.status(transferId); }
        catch (error) { reconciliationError = error; }
        const finalized = !reconciliationError && status!.state === 'FINALIZED' &&
          metadataMatches(status!, metadata.sizeBytes, totalChunks) && status!.acceptedChunks === BigInt(totalChunks);
        recordEngineFailure('FINALIZE', 'STATUS_RECONCILIATION', transferId, finalizeError, lease, {
          finalizeElapsedMs: Date.now() - finalizeStartedAt, reconciliation: reconciliationError ? 'FAILED' : status?.state ?? 'UNKNOWN',
          reconciliationError: reconciliationError ? summarizeEngineFailure(reconciliationError) : null,
          safeToRetry: false, finalized,
        });
        if (!finalized) throw new AppError('Engine finalization is indeterminate; retry status or finalize', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
      }
      try { status = await lease.status(transferId); }
      catch (error) { recordEngineFailure('FINALIZE', 'FINALIZE_CONFIRMATION', transferId, error, lease, { safeToRetry: true }); throw error; }
      if (status.state !== 'FINALIZED' || !metadataMatches(status, metadata.sizeBytes, totalChunks) || status.acceptedChunks !== BigInt(totalChunks))
        throw new AppError('The engine did not confirm a complete finalized transfer', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
      await this.repository.markEngineReady({ ...pending, sizeBytes: metadata.sizeBytes, sha256: metadata.sha256 });
      return { transferId, fileId, originalName: metadata.originalName, mimeType: metadata.mimeType, sizeBytes: metadata.sizeBytes,
        sha256: metadata.sha256, state: 'ENGINE_READY', published: false, managementToken: capability };
    } finally { this.activeTransferOperations.delete(transferId); }
  }

  async cancelResumable(transferId: string, fileId: string, capability: string, lease: EngineUploadLease): Promise<void> {
    if (this.activeTransferOperations.has(transferId)) throw new AppError('Another upload operation is active for this transfer', 409, 'TRANSFER_OPERATION_BUSY');
    this.activeTransferOperations.add(transferId);
    try {
      await this.authorizeResumable(transferId, fileId, capability);
      const status = await lease.status(transferId);
      if (status.state === 'FINALIZED') throw new AppError('A finalized transfer cannot be canceled as an upload', 409, 'UPLOAD_ALREADY_FINALIZED');
      if (status.state === 'NOT_FOUND') { await this.repository.markFailed(transferId, fileId, 'UPLOAD_CANCELED'); return; }
      const removed = await lease.abort(transferId, fileId);
      if (!removed) throw new AppError('The engine did not confirm upload cancellation', 503, 'ENGINE_OUTCOME_INDETERMINATE', false);
      await this.repository.markFailed(transferId, fileId, 'UPLOAD_CANCELED');
    } finally { this.activeTransferOperations.delete(transferId); }
  }

  private async authorizeResumable(transferId: string, fileId: string, capability: string) {
    const metadata = await this.getAuthorizedResumable(transferId, fileId, capability);
    if (metadata.transferStatus !== 'UPLOADING' || metadata.fileStatus !== 'PENDING')
      throw new AppError('Upload is not active', 409, 'UPLOAD_NOT_ACTIVE');
    return metadata;
  }

  private async getAuthorizedResumable(transferId: string, fileId: string, capability: string) {
    const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
    if (!uuid.test(transferId) || !uuid.test(fileId) || !/^[A-Za-z0-9_-]{43}$/.test(capability))
      throw new AppError('Upload is not available for resume', 404, 'UPLOAD_NOT_FOUND');
    const metadata = await this.repository.getResumableUpload(transferId, fileId, hashOpaqueToken(capability));
    if (!metadata) throw new AppError('Upload is not available for resume', 404, 'UPLOAD_NOT_FOUND');
    return metadata;
  }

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
