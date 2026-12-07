import type { RequestHandler } from 'express';
import type { ZodType } from 'zod';
import { AppError } from '../utils/app-error';

export interface RequestSchemas {
  readonly body?: ZodType;
  readonly query?: ZodType;
  readonly params?: ZodType;
}

export function validateRequest(schemas: RequestSchemas): RequestHandler {
  return (req, _res, next) => {
    for (const part of ['params', 'query', 'body'] as const) {
      const schema = schemas[part];
      if (!schema) continue;
      const parsed = schema.safeParse(req[part]);
      if (!parsed.success) {
        next(new AppError(
          'Request validation failed',
          400,
          'VALIDATION_ERROR',
          true,
          parsed.error.issues.map((issue) => ({
            field: [part, ...issue.path.map(String)].join('.'),
            code: issue.code,
          }))
        ));
        return;
      }
      Object.defineProperty(req, part, {
        configurable: true,
        enumerable: true,
        writable: true,
        value: parsed.data,
      });
    }
    next();
  };
}
