import type { RequestHandler } from 'express';
import type { EngineSupervisor, EngineUploadLease } from '../../engine/engine-supervisor';
import { EngineClientError } from '../../engine/engine-protocol';
import { AppError } from '../../utils/app-error';
import { sendSuccess } from '../../utils/api-response';
import { EngineUploadService, ENGINE_CHUNK_BYTES } from './engine-upload.service';
import type { EnginePublicationService } from './engine-publication.service';
import { uploadFilenameSchema } from './transfer.schema';

export interface ResumableUploadDependencies {
  readonly enabled: boolean; readonly maxUploadBytes: number; readonly service: EngineUploadService;
  readonly publication: EnginePublicationService; readonly supervisor: EngineSupervisor;
}

function capability(req: Parameters<RequestHandler>[0]): string {
  const header = req.header('authorization') ?? '';
  const match = /^Bearer ([A-Za-z0-9_-]{43})$/.exec(header);
  if (!match) throw new AppError('A valid upload capability is required', 401, 'UPLOAD_CAPABILITY_REQUIRED');
  return match[1]!;
}

function lease(supervisor: EngineSupervisor): EngineUploadLease {
  try { return supervisor.acquireUploadLease(); }
  catch (error) {
    if (error instanceof EngineClientError && error.code === 'REQUEST_IN_PROGRESS')
      throw new AppError('Upload capacity is full; retry shortly', 503, 'ENGINE_UPLOAD_BUSY', true);
    throw new AppError('Transfer engine is unavailable', 503, 'ENGINE_UNAVAILABLE', true);
  }
}

function guarded(work: (req: Parameters<RequestHandler>[0], res: Parameters<RequestHandler>[1]) => Promise<void>): RequestHandler {
  return (req, res, next) => {
    res.setHeader('Cache-Control', 'no-store'); res.setHeader('Referrer-Policy', 'no-referrer');
    res.setHeader('X-Content-Type-Options', 'nosniff');
    void work(req, res).catch(next);
  };
}

export function createResumableUploadControllers(deps: ResumableUploadDependencies) {
  const unavailable: RequestHandler = (_req, _res, next) => next(new AppError('Engine-backed uploads are unavailable', 503, 'ENGINE_UNAVAILABLE'));
  const enabled = (work: Parameters<typeof guarded>[0]): RequestHandler => deps.enabled ? guarded(work) : unavailable;
  const initiate = enabled(async (req, res) => {
    const body = req.body as Record<string, unknown> | undefined;
    if (!body || typeof body.transferId !== 'string' || typeof body.fileId !== 'string' ||
        typeof body.managementToken !== 'string' || typeof body.originalName !== 'string' ||
        typeof body.mimeType !== 'string' || typeof body.sizeBytes !== 'number' || typeof body.sha256 !== 'string')
      throw new AppError('Resumable upload metadata is invalid', 400, 'INVALID_UPLOAD_METADATA');
    const name = uploadFilenameSchema.safeParse(body.originalName);
    if (!name.success || !/^[\w.+-]+\/[\w.+-]+$/.test(body.mimeType) || body.mimeType.length > 128 ||
        !Number.isSafeInteger(body.sizeBytes) || body.sizeBytes > deps.maxUploadBytes)
      throw new AppError('Resumable upload metadata is invalid or exceeds the configured limit', 413, 'UPLOAD_SIZE_UNSUPPORTED');
    const active = lease(deps.supervisor);
    try {
      const result = await deps.service.initiateResumable({ transferId: body.transferId, fileId: body.fileId,
        managementToken: body.managementToken, originalName: name.data, mimeType: body.mimeType,
        declaredSize: body.sizeBytes, sha256: body.sha256 }, active);
      sendSuccess(res, result, 'Resumable upload initialized', 201);
    } finally { active.release(); }
  });

  const status = enabled(async (req, res) => {
    const token = capability(req);
    const readStatus = async (transferId: string) => {
      try { return await deps.supervisor.getTransferStatus(transferId); }
      catch (error) {
        if (error instanceof EngineClientError && error.code === 'REQUEST_IN_PROGRESS')
          throw new AppError('Transfer status is busy; retry shortly', 503, 'ENGINE_STATUS_BUSY', true);
        throw error;
      }
    };
    const result = await deps.service.getResumableStatus(req.params.transferId!, req.params.fileId!, token,
      readStatus);
    if (result.status.state === 'PUBLISHING' && result.metadata.transferStatus === 'ENGINE_READY') {
      const active = lease(deps.supervisor);
      try {
        const published = await deps.publication.publish(result.metadata.transferId, result.metadata.fileId, active);
        sendSuccess(res, { transferId: published.transferId, fileId: published.fileId, originalName: published.originalName,
          mimeType: published.mimeType, sizeBytes: published.sizeBytes, sha256: published.sha256,
          createdAt: published.createdAt, expiresAt: published.expiresAt, state: 'READY', published: true,
          managementToken: token }, 'File uploaded and ready');
      } finally { active.release(); }
      return;
    }
    if (result.status.state === 'NOT_FOUND') throw new AppError('Upload is not available', 404, 'UPLOAD_NOT_FOUND');
    if (result.status.state === 'READY') {
      sendSuccess(res, { transferId: result.metadata.transferId, fileId: result.metadata.fileId,
        originalName: result.metadata.originalName, mimeType: result.metadata.mimeType, sizeBytes: result.metadata.sizeBytes,
        sha256: result.metadata.sha256, createdAt: result.metadata.createdAt, expiresAt: result.metadata.expiresAt,
        state: 'READY', published: true, managementToken: token }, 'File uploaded and ready');
      return;
    }
    sendSuccess(res, { transferId: result.metadata.transferId, fileId: result.metadata.fileId,
      originalName: result.metadata.originalName, mimeType: result.metadata.mimeType, sizeBytes: result.metadata.sizeBytes,
      sha256: result.metadata.sha256, state: result.status.state, acceptedChunks: Number(result.status.acceptedChunks),
      totalChunks: Number(result.status.totalChunks), chunkSize: result.status.chunkSize }, 'Upload status');
  });

  const chunk = enabled(async (req, res) => {
    const index = Number(req.params.index);
    const digest = req.header('x-chunk-sha256') ?? '';
    const contentLengthHeader = req.header('content-length');
    const contentLength = contentLengthHeader === undefined ? undefined : Number(contentLengthHeader);
    if (!Number.isSafeInteger(index) || index < 0 || contentLength === undefined ||
        !Number.isSafeInteger(contentLength) || contentLength < 1 || contentLength > ENGINE_CHUNK_BYTES) {
      res.setHeader('Connection', 'close');
      throw new AppError('Chunk index or Content-Length is invalid', 400, 'INVALID_CHUNK_METADATA');
    }
    let active: EngineUploadLease;
    try { active = lease(deps.supervisor); }
    catch (error) { res.setHeader('Connection', 'close'); throw error; }
    let inactivityTimer: NodeJS.Timeout | undefined;
    const resetInactivity = (): void => {
      if (inactivityTimer) clearTimeout(inactivityTimer);
      inactivityTimer = setTimeout(() => req.destroy(new Error('Chunk request was inactive for too long')), 120_000);
      inactivityTimer.unref();
    };
    resetInactivity();
    req.once('end', () => { if (inactivityTimer) clearTimeout(inactivityTimer); });
    try {
      const result = await deps.service.uploadResumableChunk(req.params.transferId!, req.params.fileId!, capability(req), index,
        digest, req, active, resetInactivity);
      sendSuccess(res, result, 'Chunk durably acknowledged');
    } finally {
      if (inactivityTimer) clearTimeout(inactivityTimer);
      active.release();
    }
  });

  const finalize = enabled(async (req, res) => {
    const active = lease(deps.supervisor);
    try {
      const token = capability(req);
      const status = await deps.service.getResumableStatus(req.params.transferId!, req.params.fileId!, token,
        (transferId) => active.status(transferId));
      if (status.status.state === 'READY') {
        sendSuccess(res, { transferId: status.metadata.transferId, fileId: status.metadata.fileId,
          originalName: status.metadata.originalName, mimeType: status.metadata.mimeType, sizeBytes: status.metadata.sizeBytes,
          sha256: status.metadata.sha256, createdAt: status.metadata.createdAt, expiresAt: status.metadata.expiresAt,
          state: 'READY', published: true, managementToken: token }, 'File uploaded and ready');
        return;
      }
      let uploaded: Awaited<ReturnType<EngineUploadService['finalizeResumable']>>;
      if (status.status.state === 'PUBLISHING') {
        if (status.metadata.transferStatus !== 'ENGINE_READY')
          throw new AppError('Publication is already in progress; retry after checking upload status', 503, 'PUBLICATION_PENDING', true);
        uploaded = { transferId: status.metadata.transferId, fileId: status.metadata.fileId,
          originalName: status.metadata.originalName, mimeType: status.metadata.mimeType, sizeBytes: status.metadata.sizeBytes,
          sha256: status.metadata.sha256, state: 'ENGINE_READY', published: false, managementToken: token };
      } else uploaded = await deps.service.finalizeResumable(req.params.transferId!, req.params.fileId!, token, active);
      const published = await deps.publication.publish(uploaded.transferId, uploaded.fileId, active);
      sendSuccess(res, { transferId: published.transferId, fileId: published.fileId, originalName: published.originalName,
        mimeType: published.mimeType, sizeBytes: published.sizeBytes, sha256: published.sha256,
        createdAt: published.createdAt, expiresAt: published.expiresAt, state: 'READY', published: true,
        managementToken: uploaded.managementToken }, 'File uploaded and ready', 201);
    } finally { active.release(); }
  });

  const cancel = enabled(async (req, res) => {
    const active = lease(deps.supervisor);
    try {
      await deps.service.cancelResumable(req.params.transferId!, req.params.fileId!, capability(req), active);
      sendSuccess(res, { transferId: req.params.transferId, state: 'CANCELLED' }, 'Upload cancelled');
    } finally { active.release(); }
  });
  return { initiate, status, chunk, finalize, cancel };
}
