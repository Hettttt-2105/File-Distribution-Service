import type { ErrorRequestHandler } from 'express';
import { ZodError } from 'zod';
import { sendFailure } from '../utils/api-response';
import { AppError } from '../utils/app-error';

const SAFE_DATABASE_MESSAGES: Readonly<Record<string, { status: number; message: string }>> = {
  '23505': { status: 409, message: 'A record with those details already exists' },
  '23503': { status: 409, message: 'The requested operation conflicts with related data' },
  '22P02': { status: 400, message: 'A supplied value has an invalid format' },
};

export const errorHandler: ErrorRequestHandler = (err: unknown, _req, res, _next) => {
  if (err instanceof ZodError) {
    return sendFailure(res, 400, 'Request validation failed', err.issues.map((issue) => ({
      field: issue.path.map(String).join('.'),
      code: issue.code,
    })));
  }

  if (err instanceof AppError) {
    if (err.statusCode >= 500) console.error('[api] Request failed', err);
    return sendFailure(
      res,
      err.statusCode,
      err.safeToExpose ? err.message : 'An unexpected internal error occurred',
      err.errors.length ? err.errors : [{ code: err.code }]
    );
  }

  if (typeof err === 'object' && err !== null && 'type' in err) {
    const parserErrorType = (err as { type: unknown }).type;
    if (parserErrorType === 'entity.parse.failed') {
      return sendFailure(res, 400, 'Request body contains invalid JSON', [{ code: 'INVALID_JSON' }]);
    }
    if (parserErrorType === 'entity.too.large') {
      return sendFailure(res, 413, 'Request body is too large', [{ code: 'PAYLOAD_TOO_LARGE' }]);
    }
  }

  const databaseCode = typeof err === 'object' && err !== null && 'code' in err
    ? String((err as { code: unknown }).code)
    : undefined;
  if (databaseCode && SAFE_DATABASE_MESSAGES[databaseCode]) {
    const mapped = SAFE_DATABASE_MESSAGES[databaseCode];
    return sendFailure(res, mapped.status, mapped.message, [{ code: databaseCode }]);
  }

  console.error('[api] Unexpected request error', err);
  return sendFailure(res, 500, 'An unexpected internal error occurred', [
    { code: 'INTERNAL_SERVER_ERROR' },
  ]);
};
