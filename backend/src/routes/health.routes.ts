import { Router } from 'express';
import { z } from 'zod';
import { checkDatabaseHealth } from '../config/database';
import { env } from '../config/env';
import { asyncHandler } from '../middleware/async-handler';
import { validateRequest } from '../middleware/validate-request';
import { sendSuccess } from '../utils/api-response';

export interface HealthResponseBody {
  readonly status: 'ok' | 'degraded';
  readonly service: 'relay-backend';
  readonly environment: string;
  readonly uptimeSeconds: number;
  readonly timestamp: string;
  readonly checks: {
    readonly server: 'up';
    readonly database: 'up' | 'down';
    readonly engine: 'up' | 'down' | 'disabled';
  };
}

export interface HealthDependencies {
  readonly checkDatabaseHealth: typeof checkDatabaseHealth;
  readonly environment: string;
  readonly engineStatus?: () => 'up' | 'down' | 'disabled';
}

export const healthQuerySchema = z.object({}).strict();

export function createHealthRouter(
  dependencies: HealthDependencies = { checkDatabaseHealth, environment: env.nodeEnv }
): Router {
  const router = Router();

  router.get(
    '/health',
    validateRequest({ query: healthQuerySchema }),
    asyncHandler(async (_req, res) => {
      const dbHealth = await dependencies.checkDatabaseHealth();
      const engineStatus = dependencies.engineStatus?.() ?? 'disabled';
      const isHealthy = dbHealth.ok && engineStatus !== 'down';
      const statusCode = isHealthy ? 200 : 503;

      return sendSuccess(
        res,
        {
          status: isHealthy ? 'ok' as const : 'degraded' as const,
          service: 'relay-backend' as const,
          environment: dependencies.environment,
          uptimeSeconds: Number(process.uptime().toFixed(3)),
          timestamp: new Date().toISOString(),
          checks: {
            server: 'up' as const,
            database: dbHealth.ok ? 'up' as const : 'down' as const,
            engine: engineStatus,
          },
        } satisfies HealthResponseBody,
        'Health check completed',
        statusCode
      );
    })
  );

  return router;
}
