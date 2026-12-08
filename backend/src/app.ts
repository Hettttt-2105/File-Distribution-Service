import express, { type Application } from 'express';
import { errorHandler } from './middleware/error-handler';
import { notFoundHandler } from './middleware/not-found';
import { createHealthRouter, type HealthDependencies } from './routes/health.routes';
import { createTransferRouter, type TransferRouteDependencies } from './modules/transfers/transfer.routes';
import { createPublicShareRouter, createShareLinkRouter, type ShareRouteDependencies } from './modules/transfers/share-link.routes';

export interface AppDependencies {
  readonly health?: HealthDependencies;
  readonly transfers?: TransferRouteDependencies;
  readonly shares?: ShareRouteDependencies;
}

export function createApp(dependencies: AppDependencies = {}): Application {
  const app = express();

  app.disable('x-powered-by');
  app.use(express.json({ limit: '1mb' }));

  app.use(createHealthRouter(dependencies.health));
  app.use('/api/transfers', createTransferRouter(dependencies.transfers));
  app.use('/api/transfers', createShareLinkRouter(dependencies.shares));
  app.use('/api/share', createPublicShareRouter(dependencies.shares));
  app.use(notFoundHandler);
  app.use(errorHandler);

  return app;
}
