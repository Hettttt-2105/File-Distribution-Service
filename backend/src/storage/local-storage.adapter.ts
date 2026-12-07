import { createHash } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { mkdir, rename, unlink } from 'node:fs/promises';
import path from 'node:path';
import { Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import type { StorageAdapter, StoreUploadOptions, StoredUpload, UploadStream } from './storage.interface';
import { AppError } from '../utils/app-error';

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

export class LocalStorageAdapter implements StorageAdapter {
  constructor(private readonly rootDirectory: string) {}

  async writeAndVerify(stream: UploadStream, options: StoreUploadOptions): Promise<StoredUpload> {
    this.assertStorageKey(options.storageKey);
    const temporaryDirectory = path.join(this.rootDirectory, 'tmp');
    const finalDirectory = path.join(this.rootDirectory, 'final');
    const temporaryPath = path.join(temporaryDirectory, `${options.storageKey}.part`);
    const finalPath = path.join(finalDirectory, options.storageKey);
    const incomingHash = createHash('sha256');
    let sizeBytes = 0;

    try {
      await mkdir(temporaryDirectory, { recursive: true, mode: 0o700 });
      const meter = new Transform({
        transform(chunk: Buffer, _encoding, callback) {
          sizeBytes += chunk.length;
          if (sizeBytes > options.maxBytes) {
            callback(new AppError('File exceeds the configured upload size limit', 413, 'FILE_TOO_LARGE'));
            return;
          }
          incomingHash.update(chunk);
          callback(null, chunk);
        },
      });

      await pipeline(stream, meter, createWriteStream(temporaryPath, { flags: 'wx', mode: 0o600 }));
      if (stream.truncated) {
        throw new AppError('File exceeds the configured upload size limit', 413, 'FILE_TOO_LARGE');
      }

      const incomingDigest = incomingHash.digest('hex');
      await options.onWritten(sizeBytes);
      const stored = await this.hashFile(temporaryPath);
      if (stored.sizeBytes !== sizeBytes || stored.sha256 !== incomingDigest) {
        throw new AppError('Stored file integrity verification failed', 500, 'INTEGRITY_CHECK_FAILED', false);
      }

      await mkdir(finalDirectory, { recursive: true, mode: 0o700 });
      await rename(temporaryPath, finalPath);
      return { storageKey: options.storageKey, sizeBytes, sha256: incomingDigest };
    } catch (error) {
      await this.removeIfExists(temporaryPath);
      throw error;
    }
  }

  async delete(storageKey: string): Promise<void> {
    this.assertStorageKey(storageKey);
    await Promise.all([
      this.removeIfExists(path.join(this.rootDirectory, 'tmp', `${storageKey}.part`)),
      this.removeIfExists(path.join(this.rootDirectory, 'final', storageKey)),
    ]);
  }

  private async hashFile(filePath: string): Promise<{ sizeBytes: number; sha256: string }> {
    const hash = createHash('sha256');
    let sizeBytes = 0;
    for await (const chunk of createReadStream(filePath)) {
      const bytes = chunk as Buffer;
      sizeBytes += bytes.length;
      hash.update(bytes);
    }
    return { sizeBytes, sha256: hash.digest('hex') };
  }

  private assertStorageKey(storageKey: string): void {
    if (!UUID_PATTERN.test(storageKey)) {
      throw new AppError('Invalid internal storage identifier', 400, 'INVALID_STORAGE_KEY');
    }
  }

  private async removeIfExists(filePath: string): Promise<void> {
    try {
      await unlink(filePath);
    } catch (error) {
      if (typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT') return;
      throw error;
    }
  }
}
