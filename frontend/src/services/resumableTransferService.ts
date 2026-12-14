import type { ApiErrorResponse, ResumableUploadRecord, ResumableUploadStatus, TransferUploadResult } from '../types/transfer';

const BASE = '/api/transfers/upload/engine';
type Envelope<T> = { success: true; data: T };

async function request<T>(url: string, init: RequestInit = {}): Promise<T> {
  const response = await fetch(url, { ...init, credentials: 'omit', cache: 'no-store',
    headers: { ...(init.headers ?? {}), 'Cache-Control': 'no-store' } });
  const value: unknown = await response.json().catch(() => null);
  if (!response.ok) {
    const error = value as Partial<ApiErrorResponse> | null;
    throw new Error(typeof error?.message === 'string' ? error.message : `Upload request failed (${response.status})`);
  }
  if (!value || typeof value !== 'object' || !('success' in value) || value.success !== true || !('data' in value))
    throw new Error('The upload service returned an invalid response');
  return (value as Envelope<T>).data;
}

function newCapability(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(32));
  let binary = '';
  for (const value of bytes) binary += String.fromCharCode(value);
  return btoa(binary).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '');
}

export function createUploadRecord(file: File, sha256: string): ResumableUploadRecord {
  return { transferId: crypto.randomUUID(), fileId: crypto.randomUUID(), managementToken: newCapability(),
    originalName: file.name, sizeBytes: file.size, lastModified: file.lastModified, sha256, createdAt: new Date().toISOString() };
}

export async function initiateResumableUpload(record: ResumableUploadRecord, mimeType: string): Promise<void> {
  await request(`${BASE}/resumable`, { method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ transferId: record.transferId, fileId: record.fileId, managementToken: record.managementToken,
      originalName: record.originalName, sizeBytes: record.sizeBytes, sha256: record.sha256, mimeType }) });
}

export function fetchResumableStatus(record: ResumableUploadRecord): Promise<ResumableUploadStatus> {
  return request(`${BASE}/${encodeURIComponent(record.transferId)}/${encodeURIComponent(record.fileId)}/status`, {
    headers: { Authorization: `Bearer ${record.managementToken}` },
  });
}

export async function putResumableChunk(record: ResumableUploadRecord, index: number, chunk: Blob, digest: string,
  onProgress: (loaded: number) => void, signal: AbortSignal): Promise<{ acceptedChunks: number; totalChunks: number }> {
  if (!/^[a-f0-9]{64}$/i.test(digest)) throw new Error('The chunk SHA-256 digest is invalid.');
  return await new Promise((resolve, reject) => {
    if (signal.aborted) { reject(new DOMException('Upload cancelled', 'AbortError')); return; }
    const xhr = new XMLHttpRequest();
    xhr.withCredentials = false;
    const url = `${BASE}/${encodeURIComponent(record.transferId)}/${encodeURIComponent(record.fileId)}/chunks/${index}`;
    const abort = (): void => xhr.abort();
    signal.addEventListener('abort', abort, { once: true });
    const cleanup = (): void => signal.removeEventListener('abort', abort);
    xhr.open('PUT', url);
    xhr.setRequestHeader('Authorization', `Bearer ${record.managementToken}`);
    xhr.setRequestHeader('X-Chunk-SHA256', digest);
    xhr.upload.addEventListener('progress', (event) => onProgress(Math.min(chunk.size, event.loaded)));
    xhr.addEventListener('load', () => {
      cleanup();
      let body: { success?: boolean; data?: { acceptedChunks?: number; totalChunks?: number }; message?: string } | null;
      try { body = JSON.parse(xhr.responseText || 'null') as typeof body; }
      catch { body = null; }
      if (xhr.status >= 200 && xhr.status < 300 && body?.success && Number.isSafeInteger(body.data?.acceptedChunks) && Number.isSafeInteger(body.data?.totalChunks))
        resolve(body.data as { acceptedChunks: number; totalChunks: number });
      else reject(new Error(body?.message ?? `Chunk upload failed (${xhr.status || 'network error'})`));
    });
    xhr.addEventListener('error', () => { cleanup(); reject(new Error('Network lost during chunk upload')); });
    xhr.addEventListener('abort', () => { cleanup(); reject(new DOMException('Upload cancelled', 'AbortError')); });
    xhr.timeout = 120_000;
    xhr.addEventListener('timeout', () => { cleanup(); reject(new Error('Chunk request timed out; retrying is safe')); });
    xhr.send(chunk);
  });
}

export function finalizeResumableUpload(record: ResumableUploadRecord): Promise<TransferUploadResult> {
  return request(`${BASE}/${encodeURIComponent(record.transferId)}/${encodeURIComponent(record.fileId)}/finalize`, {
    method: 'POST', headers: { Authorization: `Bearer ${record.managementToken}` },
  });
}

export function cancelResumableUpload(record: ResumableUploadRecord): Promise<unknown> {
  return request(`${BASE}/${encodeURIComponent(record.transferId)}/${encodeURIComponent(record.fileId)}`, {
    method: 'DELETE', headers: { Authorization: `Bearer ${record.managementToken}` },
  });
}
