import { Router } from 'express';
import path from 'node:path';
import { env } from '../../config/env';
import { PostgresTransferRepository } from './transfer.repository';
import { TransferService } from './transfer.service';
import { LocalStorageAdapter } from '../../storage/local-storage.adapter';
import { createUploadController } from './transfer.controller';
import { createEngineUploadController } from './engine-upload.controller';
import type { EngineSupervisor } from '../../engine/engine-supervisor';
import { EngineUploadService } from './engine-upload.service';
import type { EnginePublicationService } from './engine-publication.service';
import { AppError } from '../../utils/app-error';
import type { RequestHandler } from 'express';
import { createResumableUploadControllers } from './engine-resumable.controller';

export interface TransferRouteDependencies {
  readonly service: TransferService;
  readonly maxUploadBytes: number;
  readonly maxEngineUploadBytes?: number;
  readonly uploadTimeoutMs?: number;
  readonly engineUpload?: { readonly enabled: boolean; readonly service: EngineUploadService; readonly publication: EnginePublicationService; readonly supervisor: EngineSupervisor };
}

function defaultDependencies(): TransferRouteDependencies {
  const maxUploadBytes = env.maxUploadBytes;
  const maxEngineUploadBytes = env.maxEngineUploadBytes;
  return {
    service: new TransferService(
      new PostgresTransferRepository(),
      new LocalStorageAdapter(path.resolve(process.cwd(), env.storageRoot)),
      { maxUploadBytes }
    ),
    maxUploadBytes,
    maxEngineUploadBytes,
  };
}

export function createTransferRouter(dependencies = defaultDependencies()): Router {
  const router = Router();
  const maxEngineUploadBytes = dependencies.maxEngineUploadBytes ?? dependencies.maxUploadBytes;
  router.post('/upload', createUploadController(dependencies));
  const unavailable: RequestHandler = (_req, _res, next) => next(new AppError('Engine-backed uploads are unavailable', 503, 'ENGINE_UNAVAILABLE'));
  router.post('/upload/engine', dependencies.engineUpload ? createEngineUploadController({
    ...dependencies.engineUpload, maxUploadBytes: maxEngineUploadBytes, uploadTimeoutMs: dependencies.uploadTimeoutMs,
  }) : unavailable);
  if (dependencies.engineUpload) {
    const resumable = createResumableUploadControllers({ ...dependencies.engineUpload, maxUploadBytes: maxEngineUploadBytes });
    router.post('/upload/engine/resumable', resumable.initiate);
    router.get('/upload/engine/:transferId/:fileId/status', resumable.status);
    router.put('/upload/engine/:transferId/:fileId/chunks/:index', resumable.chunk);
    router.post('/upload/engine/:transferId/:fileId/finalize', resumable.finalize);
    router.delete('/upload/engine/:transferId/:fileId', resumable.cancel);
  }
  return router;
}
