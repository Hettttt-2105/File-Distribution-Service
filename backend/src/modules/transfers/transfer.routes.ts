import { Router } from 'express';
import path from 'node:path';
import { env } from '../../config/env';
import { PostgresTransferRepository } from './transfer.repository';
import { TransferService } from './transfer.service';
import { LocalStorageAdapter } from '../../storage/local-storage.adapter';
import { createUploadController } from './transfer.controller';

export interface TransferRouteDependencies {
  readonly service: TransferService;
  readonly maxUploadBytes: number;
}

function defaultDependencies(): TransferRouteDependencies {
  const maxUploadBytes = env.maxUploadBytes;
  return {
    service: new TransferService(
      new PostgresTransferRepository(),
      new LocalStorageAdapter(path.resolve(process.cwd(), env.storageRoot)),
      { maxUploadBytes }
    ),
    maxUploadBytes,
  };
}

export function createTransferRouter(dependencies = defaultDependencies()): Router {
  const router = Router();
  router.post('/upload', createUploadController(dependencies));
  return router;
}
