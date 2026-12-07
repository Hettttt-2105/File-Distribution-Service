export interface TransferUploadResult {
  readonly transferId: string;
  readonly fileId: string;
  readonly originalName: string;
  readonly mimeType: string;
  readonly sizeBytes: number;
  readonly sha256: string;
  readonly createdAt: string;
  readonly expiresAt: string;
}

export interface ApiErrorResponse {
  readonly success: false;
  readonly message: string;
  readonly errors: readonly { readonly field?: string; readonly code?: string; readonly message?: string }[];
}
