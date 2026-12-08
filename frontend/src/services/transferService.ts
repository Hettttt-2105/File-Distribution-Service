import type { ApiErrorResponse, TransferUploadResult } from '../types/transfer';

const UPLOAD_ENDPOINT = '/api/transfers/upload';

function isUploadResult(value: unknown): value is TransferUploadResult {
  if (typeof value !== 'object' || value === null) return false;
  const data = value as Record<string, unknown>;
  return (
    typeof data.transferId === 'string' &&
    typeof data.fileId === 'string' &&
    typeof data.originalName === 'string' &&
    typeof data.mimeType === 'string' &&
    typeof data.sizeBytes === 'number' &&
    typeof data.sha256 === 'string' &&
    typeof data.createdAt === 'string' &&
    typeof data.expiresAt === 'string'
    && typeof data.managementToken === 'string'
  );
}

function parseResponse(text: string): unknown {
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return null;
  }
}

export function uploadFile(
  file: File,
  onProgress: (percent: number) => void
): { readonly promise: Promise<TransferUploadResult>; readonly cancel: () => void } {
  const xhr = new XMLHttpRequest();
  const form = new FormData();
  form.append('file', file, file.name);

  const promise = new Promise<TransferUploadResult>((resolve, reject) => {
    xhr.open('POST', UPLOAD_ENDPOINT);
    xhr.upload.addEventListener('progress', (event) => {
      if (event.lengthComputable) {
        onProgress(Math.min(100, Math.round((event.loaded / event.total) * 100)));
      }
    });
    xhr.addEventListener('load', () => {
      const payload = parseResponse(xhr.responseText) as Record<string, unknown> | null;
      if (xhr.status >= 200 && xhr.status < 300 && payload?.success === true && isUploadResult(payload.data)) {
        resolve(payload.data);
        return;
      }
      const failure = payload as Partial<ApiErrorResponse> | null;
      reject(new Error(typeof failure?.message === 'string' ? failure.message : `Upload failed (${xhr.status || 'network error'})`));
    });
    xhr.addEventListener('error', () => reject(new Error('Could not connect to the Relay upload service')));
    xhr.addEventListener('timeout', () => reject(new Error('Upload timed out. Please try again.')));
    xhr.addEventListener('abort', () => reject(new Error('Upload canceled.')));
    xhr.timeout = 15 * 60 * 1000;
    xhr.send(form);
  });

  return { promise, cancel: () => xhr.abort() };
}
