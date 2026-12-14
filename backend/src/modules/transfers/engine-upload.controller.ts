import Busboy from 'busboy';
import type { RequestHandler } from 'express';
import type { EngineSupervisor } from '../../engine/engine-supervisor';
import { EngineClientError } from '../../engine/engine-protocol';
import { AppError } from '../../utils/app-error';
import { sendSuccess } from '../../utils/api-response';
import type { UploadStream } from '../../storage/storage.interface';
import { uploadFileFieldSchema, uploadFilenameSchema } from './transfer.schema';
import { EngineUploadService, ENGINE_CHUNK_BYTES, type MultipartCompletion } from './engine-upload.service';
import type { EnginePublicationService } from './engine-publication.service';

export interface EngineUploadControllerDependencies {
  readonly enabled: boolean;
  readonly maxUploadBytes: number;
  readonly uploadTimeoutMs?: number;
  readonly service: EngineUploadService;
  readonly publication: EnginePublicationService;
  readonly supervisor: EngineSupervisor;
}

export function createEngineUploadController(dependencies: EngineUploadControllerDependencies): RequestHandler {
  return (req, res, next) => {
    if (!dependencies.enabled) { res.setHeader('Connection', 'close'); next(new AppError('Engine-backed uploads are disabled', 503, 'ENGINE_UPLOADS_DISABLED')); return; }
    const sizeHeader = req.header('x-file-size') ?? '';
    const digestHeader = req.header('x-file-sha256') ?? '';
    if (!/^[1-9][0-9]*$/.test(sizeHeader) || !/^[a-f0-9]{64}$/i.test(digestHeader)) {
      res.setHeader('Connection', 'close');
      next(new AppError('X-File-Size and X-File-SHA256 headers are required and must be valid', 400, 'INVALID_UPLOAD_METADATA'));
      return;
    }
    const size = Number(sizeHeader);
    if (!Number.isSafeInteger(size) || size > dependencies.maxUploadBytes) {
      res.setHeader('Connection', 'close');
      next(new AppError('The declared upload size exceeds the configured limit', 413, 'UPLOAD_TOO_LARGE'));
      return;
    }
    if (Math.ceil(size / ENGINE_CHUNK_BYTES) > 20_480) {
      res.setHeader('Connection', 'close');
      next(new AppError('The declared upload requires too many chunks', 413, 'UPLOAD_SIZE_UNSUPPORTED'));
      return;
    }
    let lease;
    try { lease = dependencies.supervisor.acquireUploadLease(); }
    catch (error) {
      res.setHeader('Connection', 'close');
      res.setHeader('Retry-After', '1');
      const code = error instanceof EngineClientError && error.code === 'REQUEST_IN_PROGRESS' ? 'ENGINE_UPLOAD_BUSY' : 'ENGINE_UNAVAILABLE';
      next(new AppError(code === 'ENGINE_UPLOAD_BUSY' ? 'The transfer engine is busy' : 'The transfer engine is unavailable', 503, code));
      return;
    }

    let parser: ReturnType<typeof Busboy>;
    try {
      parser = Busboy({ headers: req.headers, preservePath: true,
        // Busboy marks a stream truncated when it reaches fileSize exactly.
        // The service enforces the declared cap, so one sentinel byte avoids
        // rejecting a valid upload whose size equals the configured maximum.
        limits: { fileSize: dependencies.maxUploadBytes + 1, files: 1, fields: 0, parts: 2 } });
    } catch {
      res.setHeader('Connection', 'close');
      lease.release();
      next(new AppError('Expected a valid multipart/form-data upload', 400, 'INVALID_MULTIPART'));
      return;
    }

    let fileCount = 0;
    let uploadError: unknown;
    let parseError: unknown;
    let responded = false;
    let completionResolve!: (value: MultipartCompletion) => void;
    const multipartCompletion = new Promise<MultipartCompletion>((resolve) => { completionResolve = resolve; });
    let uploadPromise: Promise<Awaited<ReturnType<EngineUploadService['upload']>> | null> | undefined;
    let completedUpload: Awaited<ReturnType<EngineUploadService['upload']>> | null = null;
    let activeFile: NodeJS.ReadableStream & { destroy(error?: Error): void } | undefined;
    const deadlineTimer = setTimeout(() => {
      const timeout = new AppError('The upload exceeded its allowed time', 408, 'UPLOAD_TIMEOUT');
      fail(timeout);
      req.unpipe(parser);
      activeFile?.destroy(timeout);
      parser.destroy();
    }, dependencies.uploadTimeoutMs ?? 900_000);
    const fail = (error: unknown): void => { parseError ??= error; };

    parser.on('file', (fieldName, file, info) => {
      activeFile = file;
      fileCount++;
      if (fileCount > 1 || !uploadFileFieldSchema.safeParse(fieldName).success) {
        fail(new AppError('Upload exactly one file using the "file" field', 400, 'INVALID_FILE_FIELD')); file.resume(); return;
      }
      const filename = uploadFilenameSchema.safeParse(info.filename ?? '');
      if (!filename.success) {
        fail(new AppError('The uploaded filename is invalid', 400, 'INVALID_FILENAME')); file.resume(); return;
      }
      const mimeType = /^[\w.+-]+\/[\w.+-]+$/.test(info.mimeType) && info.mimeType.length <= 128 ? info.mimeType : 'application/octet-stream';
      uploadPromise = dependencies.service.upload(file as UploadStream, {
        originalName: filename.data, mimeType, declaredSize: size, sha256: digestHeader.toLowerCase(),
      }, multipartCompletion, lease).then((result) => { completedUpload = result; return result; }).catch((error: unknown) => {
        uploadError = error; file.resume(); return null;
      });
      file.once('limit', () => fail(new AppError('The uploaded file exceeds the configured limit', 413, 'UPLOAD_TOO_LARGE')));
    });
    parser.on('field', () => fail(new AppError('Unexpected multipart form field', 400, 'UNEXPECTED_FORM_FIELD')));
    parser.on('filesLimit', () => fail(new AppError('Only one file is allowed per upload', 400, 'TOO_MANY_FILES')));
    parser.on('fieldsLimit', () => fail(new AppError('Multipart form fields are not accepted', 400, 'UNEXPECTED_FORM_FIELD')));
    parser.on('partsLimit', () => fail(new AppError('Only one file part is allowed per upload', 400, 'TOO_MANY_PARTS')));
    parser.on('error', () => fail(new AppError('The multipart upload could not be parsed', 400, 'INVALID_MULTIPART')));
    req.once('aborted', () => {
      fail(new AppError('Upload request was interrupted', 400, 'UPLOAD_INTERRUPTED'));
      activeFile?.destroy(new Error('upload request interrupted'));
      parser.destroy();
    });
    res.once('close', () => {
      if (res.writableEnded) return;
      fail(new AppError('Upload client disconnected', 400, 'UPLOAD_INTERRUPTED'));
      req.unpipe(parser);
      activeFile?.destroy(new Error('upload client disconnected'));
      parser.destroy();
    });
    parser.once('close', () => {
      completionResolve(parseError === undefined && fileCount === 1
        ? { valid: true }
        : { valid: false, error: parseError ?? new AppError('A file is required', 400, 'MISSING_FILE') });
      void (async () => {
        try {
          if (uploadPromise) await uploadPromise;
          if (req.aborted) return;
          if (uploadError !== undefined) { responded = true; next(uploadError); return; }
          if (parseError !== undefined) { responded = true; next(parseError); return; }
          if (!completedUpload) { responded = true; next(new AppError('A file is required', 400, 'MISSING_FILE')); return; }
          const published = await dependencies.publication.publish(completedUpload.transferId, completedUpload.fileId, lease);
          responded = true;
          sendSuccess(res, { transferId: published.transferId, fileId: published.fileId,
            originalName: published.originalName, mimeType: published.mimeType, sizeBytes: published.sizeBytes,
            sha256: published.sha256, createdAt: published.createdAt, expiresAt: published.expiresAt,
            state: 'READY', published: true, managementToken: completedUpload.managementToken }, 'File uploaded and ready', 201);
        } catch (error) {
          if (!responded && !req.aborted) { responded = true; next(error); }
        } finally { clearTimeout(deadlineTimer); lease.release(); }
      })();
    });
    req.pipe(parser);
  };
}
