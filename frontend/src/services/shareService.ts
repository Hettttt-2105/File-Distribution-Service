import type { CreatedShareLink, ShareLinkRecord, SharedFileInfo } from '../types/transfer';

async function request<T>(url: string, init?: RequestInit): Promise<T> {
  const response = await fetch(url, { ...init, headers: { Accept: 'application/json', ...init?.headers } });
  let body: unknown;
  try { body = await response.json(); } catch { throw new Error('Relay returned an unreadable response'); }
  const envelope = body as { success?: unknown; data?: unknown; message?: unknown };
  if (!response.ok || envelope?.success !== true) {
    throw new Error(typeof envelope?.message === 'string' ? envelope.message : `Request failed (${response.status})`);
  }
  return envelope.data as T;
}

function auth(token: string): HeadersInit { return { Authorization: `Bearer ${token}` }; }

export function createShareLink(transferId: string, token: string): Promise<CreatedShareLink> {
  return request(`/api/transfers/${encodeURIComponent(transferId)}/share-links`, { method: 'POST', headers: auth(token) });
}

export function listShareLinks(transferId: string, token: string): Promise<readonly ShareLinkRecord[]> {
  return request(`/api/transfers/${encodeURIComponent(transferId)}/share-links`, { headers: auth(token) });
}

export function revokeShareLink(transferId: string, shareLinkId: string, token: string): Promise<ShareLinkRecord> {
  return request(`/api/transfers/${encodeURIComponent(transferId)}/share-links/${encodeURIComponent(shareLinkId)}`, {
    method: 'DELETE', headers: auth(token),
  });
}

export function fetchSharedFile(token: string): Promise<SharedFileInfo> {
  return request(`/api/share/${encodeURIComponent(token)}/info`);
}
