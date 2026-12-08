export interface TransferUploadResult {
  readonly transferId: string;
  readonly fileId: string;
  readonly originalName: string;
  readonly mimeType: string;
  readonly sizeBytes: number;
  readonly sha256: string;
  readonly createdAt: string;
  readonly expiresAt: string;
  readonly managementToken: string;
}

export type ShareLinkStatus = 'active' | 'expired' | 'revoked';

export interface ShareLinkRecord {
  readonly id: string;
  readonly transferId: string;
  readonly createdAt: string;
  readonly expiresAt: string;
  readonly revokedAt: string | null;
  readonly status: ShareLinkStatus;
}

export interface CreatedShareLink extends ShareLinkRecord {
  readonly url: string;
}

export interface SharedFileInfo {
  readonly file: {
    readonly name: string;
    readonly sizeBytes: number;
  };
  readonly expiresAt: string;
  readonly status: 'active';
}

export interface ApiErrorResponse {
  readonly success: false;
  readonly message: string;
  readonly errors: readonly { readonly field?: string; readonly code?: string; readonly message?: string }[];
}
