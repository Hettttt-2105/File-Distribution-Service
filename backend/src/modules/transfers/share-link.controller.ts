import type { Request } from 'express';
import { z } from 'zod';
import { asyncHandler } from '../../middleware/async-handler';
import { validateRequest } from '../../middleware/validate-request';
import { AppError } from '../../utils/app-error';
import { sendSuccess } from '../../utils/api-response';
import type { ShareLinkService } from './share-link.service';

const transferParamsSchema = z.object({ transferId: z.string().uuid() });
const revokeParamsSchema = z.object({ transferId: z.string().uuid(), shareLinkId: z.string().uuid() });

function managementTokenFromHeader(req: Request): string {
  const value = req.get('authorization');
  const match = value ? /^Bearer ([A-Za-z0-9_-]{43})$/.exec(value) : null;
  if (!match?.[1]) throw new AppError('A valid management capability is required', 401, 'MANAGEMENT_REQUIRED');
  return match[1];
}

export function createShareLinkControllers(service: ShareLinkService) {
  return {
    create: [
      validateRequest({ params: transferParamsSchema }),
      asyncHandler(async (req, res) => {
        const link = await service.create(req.params.transferId!, managementTokenFromHeader(req));
        return sendSuccess(res, link, 'Share link created', 201);
      }),
    ],
    inspect: [
      validateRequest({ params: transferParamsSchema }),
      asyncHandler(async (req, res) => {
        const links = await service.inspect(req.params.transferId!, managementTokenFromHeader(req));
        return sendSuccess(res, links, 'Share links retrieved');
      }),
    ],
    revoke: [
      validateRequest({ params: revokeParamsSchema }),
      asyncHandler(async (req, res) => {
        const link = await service.revoke(
          req.params.transferId!,
          req.params.shareLinkId!,
          managementTokenFromHeader(req)
        );
        return sendSuccess(res, link, 'Share link revoked');
      }),
    ],
  };
}
