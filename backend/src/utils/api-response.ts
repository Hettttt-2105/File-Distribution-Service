import type { Response } from 'express';

export interface ApiSuccess<T> {
  readonly success: true;
  readonly message: string;
  readonly data: T;
}

export interface ApiFailure {
  readonly success: false;
  readonly message: string;
  readonly errors: readonly { readonly field?: string; readonly code?: string; readonly message?: string }[];
}

export function sendSuccess<T>(
  res: Response,
  data: T,
  message = 'Request completed successfully',
  status = 200
): Response<ApiSuccess<T>> {
  return res.status(status).json({ success: true, message, data });
}

export function sendFailure(
  res: Response,
  status: number,
  message: string,
  errors: ApiFailure['errors'] = []
): Response<ApiFailure> {
  return res.status(status).json({ success: false, message, errors });
}
