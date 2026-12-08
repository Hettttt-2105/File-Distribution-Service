import type { Readable } from 'node:stream';

export interface UploadStream extends Readable {
  readonly truncated?: boolean;
}

export interface StoreUploadOptions {
  readonly storageKey: string;
  readonly maxBytes: number;
  readonly onWritten: (sizeBytes: number) => Promise<void>;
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

export interface StorageAdapter {
  writeAndVerify(stream: UploadStream, options: StoreUploadOptions): Promise<StoredUpload>;
  inspectFile(storageKey: string, expectedSize: number): Promise<void>;
  openReadStream(storageKey: string, expectedSize: number, range?: ReadRange): Promise<Readable>;
  delete(storageKey: string): Promise<void>;
}
