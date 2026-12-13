import express from 'express';
import request from 'supertest';
import { describe, expect, it, vi } from 'vitest';
import { createApp } from '../src/app';
import { errorHandler } from '../src/middleware/error-handler';
import { validateRequest } from '../src/middleware/validate-request';
import { AppError } from '../src/utils/app-error';
import { sendSuccess } from '../src/utils/api-response';
import { z } from 'zod';

function testApp() {
  return createApp({
    health: {
      checkDatabaseHealth: async () => ({ ok: true, latencyMs: 1 }),
      environment: 'test',
    },
  });
}

describe('Relay API foundation', () => {
  it('returns a successful, consistently wrapped health response', async () => {
    const response = await request(testApp()).get('/health').expect(200);
    expect(response.body).toMatchObject({
      success: true,
      message: 'Health check completed',
      data: {
        status: 'ok',
        service: 'relay-backend',
        checks: { server: 'up', database: 'up' },
      },
    });
  });

  it('reports a configured but unauthenticated engine as unavailable', async () => {
    const app = createApp({ health: {
      checkDatabaseHealth: async () => ({ ok: true, latencyMs: 1 }),
      environment: 'test',
      engineStatus: () => 'down',
    } });
    const response = await request(app).get('/health').expect(503);
    expect(response.body.data.checks).toMatchObject({ database: 'up', engine: 'down' });
  });

  it('returns a consistent 404 response for unknown routes', async () => {
    const response = await request(testApp()).get('/missing').expect(404);
    expect(response.body).toMatchObject({
      success: false,
      message: 'Route not found',
      errors: [{ code: 'NOT_FOUND' }],
    });
  });

  it('rejects invalid request data before route logic', async () => {
    const app = express();
    app.use(express.json());
    const routeLogic = vi.fn((_req, res) => res.json({ reached: true }));
    app.post('/example', validateRequest({ body: z.object({ count: z.number().int().positive() }) }), routeLogic);
    app.use(errorHandler);

    const response = await request(app).post('/example').send({ count: -1 }).expect(400);
    expect(response.body).toMatchObject({ success: false, message: 'Request validation failed' });
    expect(routeLogic).not.toHaveBeenCalled();
  });

  it('accepts valid request data and returns a success envelope', async () => {
    const app = express();
    app.use(express.json());
    app.post(
      '/example',
      validateRequest({ body: z.object({ count: z.number().int().positive() }) }),
      (req, res) => sendSuccess(res, { count: (req.body as { count: number }).count })
    );
    app.use(errorHandler);

    const response = await request(app).post('/example').send({ count: 3 }).expect(200);
    expect(response.body).toEqual({
      success: true,
      message: 'Request completed successfully',
      data: { count: 3 },
    });
  });

  it('uses the consistent failure envelope for application errors', async () => {
    const app = express();
    app.get('/failure', (_req, _res, next) => next(new AppError('Request was rejected', 422, 'RULE_REJECTED')));
    app.use(errorHandler);

    const response = await request(app).get('/failure').expect(422);
    expect(response.body).toEqual({
      success: false,
      message: 'Request was rejected',
      errors: [{ code: 'RULE_REJECTED' }],
    });
  });

  it('hides unexpected internal details from error responses', async () => {
    const app = express();
    app.get('/explode', (_req, _res, next) => next(new Error('sensitive SQL and credentials')));
    app.use(errorHandler);

    const response = await request(app).get('/explode').expect(500);
    expect(response.body).toEqual({
      success: false,
      message: 'An unexpected internal error occurred',
      errors: [{ code: 'INTERNAL_SERVER_ERROR' }],
    });
    expect(JSON.stringify(response.body)).not.toContain('sensitive');
  });
});
