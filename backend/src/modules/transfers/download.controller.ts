import type { RequestHandler, Response } from 'express';
import { pipeline } from 'node:stream/promises';
import { asyncHandler } from '../../middleware/async-handler';
import { validateRequest } from '../../middleware/validate-request';
import { sendFailure, sendSuccess } from '../../utils/api-response';
import type { StorageAdapter } from '../../storage/storage.interface';
import type { ShareLinkService } from './share-link.service';
import { parseByteRange } from './download-range';
import { AppError } from '../../utils/app-error';
import { z } from 'zod';

const publicParamsSchema = z.object({ token: z.string().regex(/^[A-Za-z0-9_-]{43}$/) });

export interface PublicShareControllerDependencies {
  readonly service: ShareLinkService;
  readonly storage: StorageAdapter;
}

function setPrivateFileHeaders(res: Response): void {
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('Referrer-Policy', 'no-referrer');
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('X-Frame-Options', 'DENY');
  res.setHeader('Accept-Ranges', 'bytes');
}

function safeContentDisposition(filename: string): string {
  const asciiFallback = filename
    .replace(/[\u0000-\u001f\u007f]/g, '')
    .replace(/[^\x20-\x7e]/g, '_')
    .replace(/[\\/";]/g, '_')
    .slice(0, 150) || 'download';
  const encoded = encodeURIComponent(filename).replace(/[!'()*]/g, (char) =>
    `%${char.charCodeAt(0).toString(16).toUpperCase()}`
  );
  return `attachment; filename="${asciiFallback}"; filename*=UTF-8''${encoded}`;
}

function safeContentType(mimeType: string): string {
  return /^[\w.+-]+\/[\w.+-]+$/.test(mimeType) && mimeType.length <= 128
    ? mimeType
    : 'application/octet-stream';
}

export function createPublicShareControllers(dependencies: PublicShareControllerDependencies) {
  const info: RequestHandler[] = [
    validateRequest({ params: publicParamsSchema }),
    asyncHandler(async (req, res) => {
      const share = await dependencies.service.findPublicShare(req.params.token!);
      await dependencies.storage.inspectFile(share.storageKey, share.sizeBytes);
      setPrivateFileHeaders(res);
      return sendSuccess(res, {
        file: { name: share.originalName, sizeBytes: share.sizeBytes },
        expiresAt: share.expiresAt,
        status: 'active' as const,
      }, 'Shared file is available');
    }),
  ];

  const download: RequestHandler[] = [
    validateRequest({ params: publicParamsSchema }),
    asyncHandler(async (req, res) => {
      // Authorization and expiry are checked before parsing Range or opening storage.
      const share = await dependencies.service.findPublicShare(req.params.token!);
      const range = parseByteRange(req.get('range'), share.sizeBytes);
      setPrivateFileHeaders(res);
      res.setHeader('ETag', `"${share.sha256}"`);

      if (range.kind === 'invalid') {
        res.setHeader('Content-Range', `bytes */${share.sizeBytes}`);
        return sendFailure(res, 416, 'Requested byte range is not satisfiable', [
          { code: 'RANGE_NOT_SATISFIABLE' },
        ]);
      }

      const selectedRange = range.kind === 'range' ? range.range : undefined;
      const selectedLength = selectedRange
        ? selectedRange.end - selectedRange.start + 1
        : share.sizeBytes;
      const stream = await dependencies.storage.openReadStream(
        share.storageKey,
        share.sizeBytes,
        selectedRange
      );

      res.status(selectedRange ? 206 : 200);
      res.setHeader('Content-Type', safeContentType(share.mimeType));
      res.setHeader('Content-Length', String(selectedLength));
      res.setHeader('Content-Disposition', safeContentDisposition(share.originalName));
      if (selectedRange) {
        res.setHeader('Content-Range', `bytes ${selectedRange.start}-${selectedRange.end}/${share.sizeBytes}`);
      }

      if (req.method === 'HEAD') {
        stream.destroy();
        res.end();
        return;
      }

      res.once('close', () => {
        if (!res.writableFinished) stream.destroy();
      });
      try {
        await pipeline(stream, res);
      } catch (error) {
        if (!res.destroyed && !res.headersSent) throw new AppError('Shared file is unavailable', 404, 'SHARE_UNAVAILABLE');
        const code = typeof error === 'object' && error !== null && 'code' in error
          ? String((error as { code: unknown }).code)
          : 'STREAM_INTERRUPTED';
        if (code !== 'ERR_STREAM_PREMATURE_CLOSE' && code !== 'ECONNRESET' && code !== 'EPIPE') {
          console.error('[downloads] File stream failed', code);
        }
      }
      return;
    }),
  ];

  return { info, download };
}
