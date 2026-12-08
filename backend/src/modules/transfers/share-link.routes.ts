import { Router } from 'express';
import path from 'node:path';
import { env } from '../../config/env';
import { LocalStorageAdapter } from '../../storage/local-storage.adapter';
import type { StorageAdapter } from '../../storage/storage.interface';
import { PostgresShareLinkRepository, type ShareLinkRepository } from './share-link.repository';
import { ShareLinkService } from './share-link.service';
import { createPublicShareControllers, type PublicShareControllerDependencies } from './download.controller';
import { createShareLinkControllers } from './share-link.controller';

export interface ShareRouteDependencies extends PublicShareControllerDependencies {
  readonly repository?: ShareLinkRepository;
}

function defaultDependencies(): ShareRouteDependencies {
  const repository = new PostgresShareLinkRepository();
  const storage: StorageAdapter = new LocalStorageAdapter(path.resolve(process.cwd(), env.storageRoot));
  const service = new ShareLinkService(repository, env.frontendBaseUrl);
  return { repository, service, storage };
}

export function createShareLinkRouter(dependencies = defaultDependencies()): Router {
  const router = Router();
  const controllers = createShareLinkControllers(dependencies.service);
  router.post('/:transferId/share-links', ...controllers.create);
  router.get('/:transferId/share-links', ...controllers.inspect);
  router.delete('/:transferId/share-links/:shareLinkId', ...controllers.revoke);
  return router;
}

export function createPublicShareRouter(
  dependencies: PublicShareControllerDependencies = defaultDependencies()
): Router {
  const router = Router();
  const controllers = createPublicShareControllers(dependencies);
  router.get('/:token/info', ...controllers.info);
  router.head('/:token', ...controllers.download);
  router.get('/:token', ...controllers.download);
  return router;
}
