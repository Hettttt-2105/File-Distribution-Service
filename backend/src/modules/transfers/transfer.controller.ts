import Busboy from 'busboy';
import type { RequestHandler } from 'express';
import type { TransferService } from './transfer.service';
import type { UploadStream } from '../../storage/storage.interface';
import { AppError } from '../../utils/app-error';
import { sendSuccess } from '../../utils/api-response';
import { uploadFileFieldSchema, uploadFilenameSchema } from './transfer.schema';

export interface UploadControllerDependencies {
  readonly service: TransferService;
  readonly maxUploadBytes: number;
}

export function createUploadController(dependencies: UploadControllerDependencies): RequestHandler {
  return (req, res, next) => {
    let parser: ReturnType<typeof Busboy>;
    try {
      parser = Busboy({
        headers: req.headers,
        preservePath: true,
        limits: {
          // Busboy emits `limit` as soon as the configured count is reached.
          // Permit one sentinel byte so an exactly-at-limit file is accepted;
          // TransferService still rejects any byte beyond maxUploadBytes.
          fileSize: dependencies.maxUploadBytes + 1,
          files: 1,
          fields: 0,
          parts: 2,
        },
      });
    } catch {
      next(new AppError('Expected a valid multipart/form-data upload', 400, 'INVALID_MULTIPART'));
      return;
    }

    let fileCount = 0;
    let uploadError: unknown;
    let parseError: unknown;
    let uploadPromise: Promise<Awaited<ReturnType<TransferService['uploadFile']>> | null> | undefined;
    let completedUpload: Awaited<ReturnType<TransferService['uploadFile']>> | null = null;
    let responded = false;

    const fail = (error: unknown): void => {
      if (parseError === undefined) parseError = error;
    };

    parser.on('file', (fieldName, file, info) => {
      fileCount += 1;
      if (fileCount > 1 || !uploadFileFieldSchema.safeParse(fieldName).success) {
        fail(new AppError('Upload exactly one file using the "file" field', 400, 'INVALID_FILE_FIELD'));
        file.resume();
        return;
      }

      const filename = uploadFilenameSchema.safeParse(info.filename ?? '');
      if (!filename.success) {
        fail(new AppError(
          'The uploaded filename is invalid',
          400,
          'INVALID_FILENAME',
          true,
          filename.error.issues.map((issue) => ({
            field: 'file.filename',
            code: 'INVALID_FILENAME',
            message: issue.message,
          }))
        ));
        file.resume();
        return;
      }

      const mimeType = /^[\w.+-]+\/[\w.+-]+$/.test(info.mimeType) && info.mimeType.length <= 128
        ? info.mimeType
        : 'application/octet-stream';
      uploadPromise = dependencies.service.uploadFile(file as UploadStream, {
        originalName: filename.data,
        mimeType,
      }).then((result) => {
        completedUpload = result;
        return result;
      }).catch((error: unknown) => {
        uploadError = error;
        file.resume();
        return null;
      });
    });

    parser.on('field', () => fail(new AppError('Unexpected multipart form field', 400, 'UNEXPECTED_FORM_FIELD')));
    parser.on('filesLimit', () => fail(new AppError('Only one file is allowed per upload', 400, 'TOO_MANY_FILES')));
    parser.on('fieldsLimit', () => fail(new AppError('Multipart form fields are not accepted', 400, 'UNEXPECTED_FORM_FIELD')));
    parser.on('partsLimit', () => fail(new AppError('Only one file part is allowed per upload', 400, 'TOO_MANY_PARTS')));
    parser.on('error', () => fail(new AppError('The multipart upload could not be parsed', 400, 'INVALID_MULTIPART')));
    req.once('aborted', () => {
      fail(new AppError('Upload request was interrupted', 400, 'UPLOAD_INTERRUPTED'));
      parser.destroy();
    });

    parser.once('close', () => {
      void (async () => {
        if (uploadPromise) await uploadPromise;
        if (parseError !== undefined) {
          if (completedUpload) {
            await dependencies.service.failCompletedUpload(completedUpload).catch((error: unknown) => {
              console.error('[transfers] Failed to compensate for an invalid multipart request', error);
            });
          }
          if (!req.aborted) {
            responded = true;
            next(uploadError ?? parseError);
          }
          return;
        }
        if (uploadError !== undefined) {
          responded = true;
          next(uploadError);
          return;
        }
        if (!completedUpload || fileCount !== 1) {
          responded = true;
          next(new AppError('A file is required', 400, 'MISSING_FILE'));
          return;
        }

        const { storageKey: _storageKey, ...publicUpload } = completedUpload;
        responded = true;
        sendSuccess(res, publicUpload, 'File uploaded and verified', 201);
      })().catch((error: unknown) => {
        if (!responded && !req.aborted) next(error);
      });
    });

    req.pipe(parser);
  };
}
