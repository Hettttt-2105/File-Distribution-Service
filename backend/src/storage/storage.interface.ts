import type { Readable } from 'node:stream';

export interface UploadStream extends Readable {
  readonly truncated?: boolean;
}

export interface StoreUploadOptions {
  readonly storageKey: string;
  readonly maxBytes: number;
  readonly onWritten: (sizeBytes: number) => Promise<void>;
  readonly onActivity?: () => Promise<void> | undefined;
}

export interface StoredUpload {
  readonly storageKey: string;
  readonly sizeBytes: number;
  readonly sha256: string;
}

export interface ReadRange {
  readonly start: number;
  readonly end: number;
}

export interface StorageArtifact {
  readonly storageKey: string;
  readonly kind: 'temporary' | 'final';
  readonly modifiedAt: Date;
}

export interface StorageInventory {
  readonly artifacts: readonly StorageArtifact[];
  readonly ignoredEntries: number;
}

export interface StorageAdapter {
  writeAndVerify(stream: UploadStream, options: StoreUploadOptions): Promise<StoredUpload>;
  publishExport(storageKey: string, expectedSize: number, expectedSha256: string,
    produce: (writeChunk: (chunk: Buffer) => Promise<void>) => Promise<void>): Promise<void>;
  inspectFile(storageKey: string, expectedSize: number): Promise<void>;
  checkFile(storageKey: string, expectedSize: number): Promise<'available' | 'missing' | 'invalid'>;
  verifyFile(storageKey: string, expectedSize: number, expectedSha256: string): Promise<'available' | 'missing' | 'invalid'>;
  openReadStream(storageKey: string, expectedSize: number, range?: ReadRange): Promise<Readable>;
  delete(storageKey: string): Promise<void>;
  listArtifacts(): Promise<StorageInventory>;
}
