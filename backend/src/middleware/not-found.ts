import type { RequestHandler } from 'express';
import { AppError } from '../utils/app-error';

export const notFoundHandler: RequestHandler = (req, _res, next) => {
  next(new AppError('Route not found', 404, 'NOT_FOUND'));
};
