import { createHash, randomUUID } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { link, lstat, mkdir, open, readdir, realpath, rename, unlink } from 'node:fs/promises';
import path from 'node:path';
import { Transform } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import type { ReadRange, StorageAdapter, StorageArtifact, StorageInventory, StoreUploadOptions, StoredUpload, UploadStream } from './storage.interface';
import { AppError } from '../utils/app-error';

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

export class LocalStorageAdapter implements StorageAdapter {
  constructor(private readonly rootDirectory: string) {}

  async publishExport(storageKey: string, expectedSize: number, expectedSha256: string,
    produce: (writeChunk: (chunk: Buffer) => Promise<void>) => Promise<void>): Promise<void> {
    this.assertStorageKey(storageKey);
    if (!Number.isSafeInteger(expectedSize) || expectedSize <= 0 || !/^[a-f0-9]{64}$/i.test(expectedSha256))
      throw new AppError('Engine export metadata is invalid', 502, 'ENGINE_PROTOCOL_ERROR', false);
    const temporaryDirectory = await this.storageDirectory('tmp', true);
    const temporaryName = `${randomUUID()}.part`;
    const temporaryPath = path.join(temporaryDirectory, temporaryName);
    const hash = createHash('sha256');
    let size = 0;
    let handle: Awaited<ReturnType<typeof open>> | undefined;
    let finalInstalled = false;
    try {
      handle = await open(temporaryPath, 'wx', 0o600);
      await produce(async (chunk) => {
        if (chunk.length === 0 || chunk.length > expectedSize - size)
          throw new AppError('Engine export exceeded its declared size', 502, 'ENGINE_EXPORT_INVALID', false);
        size += chunk.length;
        hash.update(chunk);
        let written = 0;
        while (written < chunk.length) {
          const result = await handle!.write(chunk, written, chunk.length - written);
          if (result.bytesWritten <= 0) throw new Error('short write while storing engine export');
          written += result.bytesWritten;
        }
      });
      const actual = hash.digest('hex');
      if (size !== expectedSize || actual !== expectedSha256.toLowerCase())
        throw new AppError('Engine export failed independent size or SHA-256 verification', 502, 'ENGINE_EXPORT_INTEGRITY_FAILED', false);
      await handle.sync();
      await handle.close(); handle = undefined;
      const finalDirectory = await this.storageDirectory('final', true);
      const finalPath = path.join(finalDirectory, storageKey);
      // Hard-link installation is atomic and fails if an unrelated final key already exists.
      await link(temporaryPath, finalPath);
      finalInstalled = true;
      await unlink(temporaryPath).catch(() => undefined);
      try {
        const directoryHandle = await open(finalDirectory, 'r');
        try { await directoryHandle.sync(); } finally { await directoryHandle.close(); }
      } catch { /* Windows does not expose directory fsync through Node; file data was flushed before install. */ }
    } catch (error) {
      if (!finalInstalled) await unlink(temporaryPath).catch(() => undefined);
      throw error;
    } finally {
      await handle?.close().catch(() => undefined);
    }
  }

  async writeAndVerify(stream: UploadStream, options: StoreUploadOptions): Promise<StoredUpload> {
    this.assertStorageKey(options.storageKey);
    const temporaryDirectory = await this.storageDirectory('tmp', true);
    const temporaryPath = path.join(temporaryDirectory, `${options.storageKey}.part`);
    const incomingHash = createHash('sha256');
    let sizeBytes = 0;

    try {
      const meter = new Transform({
        transform(chunk: Buffer, _encoding, callback) {
          sizeBytes += chunk.length;
          if (sizeBytes > options.maxBytes) {
            callback(new AppError('File exceeds the configured upload size limit', 413, 'FILE_TOO_LARGE'));
            return;
          }
          incomingHash.update(chunk);
          const activity = options.onActivity?.();
          if (activity) {
            void activity.then(() => callback(null, chunk), callback);
            return;
          }
          callback(null, chunk);
        },
      });

      await pipeline(stream, meter, createWriteStream(temporaryPath, { flags: 'wx', mode: 0o600 }));
      if (stream.truncated) {
        throw new AppError('File exceeds the configured upload size limit', 413, 'FILE_TOO_LARGE');
      }

      const incomingDigest = incomingHash.digest('hex');
      await options.onWritten(sizeBytes);
      const stored = await this.hashFile(temporaryPath, options.onActivity);
      if (stored.sizeBytes !== sizeBytes || stored.sha256 !== incomingDigest) {
        throw new AppError('Stored file integrity verification failed', 500, 'INTEGRITY_CHECK_FAILED', false);
      }

      const safeFinalDirectory = await this.storageDirectory('final', true);
      await rename(temporaryPath, path.join(safeFinalDirectory, options.storageKey));
      return { storageKey: options.storageKey, sizeBytes, sha256: incomingDigest };
    } catch (error) {
      await this.removeManagedFile('tmp', `${options.storageKey}.part`).catch(() => undefined);
      throw error;
    }
  }

  async delete(storageKey: string): Promise<void> {
    this.assertStorageKey(storageKey);
    await Promise.all([
      this.removeManagedFile('tmp', `${storageKey}.part`),
      this.removeManagedFile('final', storageKey),
    ]);
  }

  async listArtifacts(): Promise<StorageInventory> {
    const artifacts: StorageArtifact[] = [];
    let ignoredEntries = 0;
    for (const [directory, kind] of [['tmp', 'temporary'], ['final', 'final']] as const) {
      const safeDirectory = await this.storageDirectory(directory, false);
      if (!safeDirectory) continue;
      let entries;
      try {
        entries = await readdir(safeDirectory, { withFileTypes: true });
      } catch {
        throw new Error('Unable to inspect Relay storage directory');
      }
      for (const entry of entries) {
        const key = kind === 'temporary' && entry.name.endsWith('.part')
          ? entry.name.slice(0, -'.part'.length)
          : entry.name;
        if (!entry.isFile() || !UUID_PATTERN.test(key)) {
          ignoredEntries += 1;
          continue;
        }
        try {
          const info = await lstat(path.join(safeDirectory, entry.name));
          if (!info.isFile() || info.isSymbolicLink()) {
            ignoredEntries += 1;
            continue;
          }
          artifacts.push({ storageKey: key, kind, modifiedAt: info.mtime });
        } catch {
          // A file may disappear while the inventory is being read; a later pass can reconcile it.
          ignoredEntries += 1;
        }
      }
    }
    return { artifacts, ignoredEntries };
  }

  async inspectFile(storageKey: string, expectedSize: number): Promise<void> {
    if (await this.checkFile(storageKey, expectedSize) !== 'available') this.throwUnavailable();
  }

  async checkFile(storageKey: string, expectedSize: number): Promise<'available' | 'missing' | 'invalid'> {
    if (!UUID_PATTERN.test(storageKey)) return 'invalid';
    const finalDirectory = await this.storageDirectory('final', false);
    if (!finalDirectory) return 'missing';
    let info;
    try {
      info = await lstat(path.join(finalDirectory, storageKey));
    } catch (error) {
      if (this.isNotFound(error)) return 'missing';
      throw error;
    }
    if (!info.isFile() || info.isSymbolicLink() || info.size !== expectedSize) return 'invalid';
    return 'available';
  }

  async verifyFile(storageKey: string, expectedSize: number, expectedSha256: string): Promise<'available' | 'missing' | 'invalid'> {
    if (!/^[a-f0-9]{64}$/i.test(expectedSha256)) return 'invalid';
    const state = await this.checkFile(storageKey, expectedSize);
    if (state !== 'available') return state;
    let handle: Awaited<ReturnType<typeof open>> | undefined;
    try {
      const filePath = await this.resolveSafeFilePath(storageKey);
      const before = await lstat(filePath);
      if (!before.isFile() || before.isSymbolicLink()) return 'invalid';
      handle = await open(filePath, 'r');
      const opened = await handle.stat();
      const sameFile = before.ino === opened.ino && (process.platform === 'win32' || before.dev === opened.dev);
      if (!opened.isFile() || opened.size !== expectedSize || !sameFile)
        return 'invalid';
      const hash = createHash('sha256');
      let sizeBytes = 0;
      for await (const chunk of handle.createReadStream({ autoClose: false })) {
        const bytes = chunk as Buffer;
        sizeBytes += bytes.length;
        hash.update(bytes);
      }
      const after = await handle.stat();
      const pathAfter = await lstat(filePath);
      const pathStillMatches = pathAfter.isFile() && !pathAfter.isSymbolicLink() &&
        pathAfter.ino === after.ino && (process.platform === 'win32' || pathAfter.dev === after.dev);
      return sizeBytes === expectedSize && after.size === expectedSize &&
        after.dev === opened.dev && after.ino === opened.ino && pathStillMatches && hash.digest('hex') === expectedSha256.toLowerCase()
        ? 'available' : 'invalid';
    } catch (error) {
      if (this.isNotFound(error)) return 'missing';
      throw error;
    } finally {
      await handle?.close().catch(() => undefined);
    }
  }

  async openReadStream(storageKey: string, expectedSize: number, range?: ReadRange) {
    const filePath = await this.resolveSafeFilePath(storageKey);
    let handle;
    try {
      const before = await lstat(filePath);
      if (!before.isFile() || before.isSymbolicLink()) this.throwUnavailable();
      handle = await open(filePath, 'r');
      const info = await handle.stat();
      const after = await lstat(filePath);
      const samePath = after.isFile() && !after.isSymbolicLink() && after.ino === info.ino &&
        (process.platform === 'win32' || after.dev === info.dev);
      if (!info.isFile() || info.size !== expectedSize || before.ino !== info.ino ||
          (process.platform !== 'win32' && before.dev !== info.dev) || !samePath) this.throwUnavailable();
      const options = range
        ? { autoClose: true, start: range.start, end: range.end }
        : { autoClose: true };
      return handle.createReadStream(options);
    } catch {
      await handle?.close().catch(() => undefined);
      this.throwUnavailable();
    }
  }

  private async hashFile(
    filePath: string,
    onActivity?: () => Promise<void> | undefined
  ): Promise<{ sizeBytes: number; sha256: string }> {
    const hash = createHash('sha256');
    let sizeBytes = 0;
    for await (const chunk of createReadStream(filePath)) {
      const bytes = chunk as Buffer;
      sizeBytes += bytes.length;
      hash.update(bytes);
      await onActivity?.();
    }
    return { sizeBytes, sha256: hash.digest('hex') };
  }

  private assertStorageKey(storageKey: string): void {
    if (!UUID_PATTERN.test(storageKey)) {
      this.throwUnavailable();
    }
  }

  private async resolveSafeFilePath(storageKey: string): Promise<string> {
    this.assertStorageKey(storageKey);
    try {
      const finalDirectory = await this.storageDirectory('final', false);
      if (!finalDirectory) this.throwUnavailable();
      const candidate = path.join(finalDirectory, storageKey);
      const entry = await lstat(candidate);
      if (!entry.isFile() || entry.isSymbolicLink()) this.throwUnavailable();

      const resolved = await realpath(candidate);
      const relative = path.relative(finalDirectory, resolved);
      if (relative === '..' || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative)) {
        this.throwUnavailable();
      }
      return resolved;
    } catch {
      this.throwUnavailable();
    }
  }

  private async storageDirectory(name: 'tmp' | 'final', create: true): Promise<string>;
  private async storageDirectory(name: 'tmp' | 'final', create: false): Promise<string | null>;
  private async storageDirectory(name: 'tmp' | 'final', create: boolean): Promise<string | null> {
    try {
      const configuredRoot = path.resolve(this.rootDirectory);
      if (create) await mkdir(configuredRoot, { recursive: true, mode: 0o700 });
      const rootEntry = await lstat(configuredRoot);
      if (!rootEntry.isDirectory() || rootEntry.isSymbolicLink()) throw new Error('Relay storage root is unsafe');
      const realRoot = await realpath(configuredRoot);
      const normalizedPath = (value: string): string => {
        const resolved = path.resolve(value);
        return process.platform === 'win32' ? resolved.toLowerCase() : resolved;
      };
      if (normalizedPath(realRoot) !== normalizedPath(configuredRoot)) throw new Error('Relay storage root resolves through a link');
      const candidate = path.join(realRoot, name);
      try {
        await lstat(candidate);
      } catch (error) {
        if (this.isNotFound(error)) {
          if (!create) return null;
          try {
            await mkdir(candidate, { mode: 0o700 });
          } catch (mkdirError) {
            if (typeof mkdirError !== 'object' || mkdirError === null || !('code' in mkdirError) || mkdirError.code !== 'EEXIST') {
              throw mkdirError;
            }
          }
        } else {
          throw error;
        }
      }
      const entry = await lstat(candidate);
      if (!entry.isDirectory() || entry.isSymbolicLink()) throw new Error('Unsafe Relay storage directory');
      const resolved = await realpath(candidate);
      const relative = path.relative(realRoot, resolved);
      if (relative !== name || path.isAbsolute(relative)) throw new Error('Storage directory escaped Relay root');
      return resolved;
    } catch (error) {
      if (!create && this.isNotFound(error)) return null;
      throw new Error('Relay storage directory is unavailable');
    }
  }

  private async removeManagedFile(directory: 'tmp' | 'final', name: string): Promise<void> {
    const safeDirectory = await this.storageDirectory(directory, false);
    if (!safeDirectory) return;
    const filePath = path.join(safeDirectory, name);
    try {
      const info = await lstat(filePath);
      if (!info.isFile() || info.isSymbolicLink()) throw new Error('Unsafe Relay storage artifact');
      await unlink(filePath);
    } catch (error) {
      if (this.isNotFound(error)) return;
      throw error;
    }
  }

  private isNotFound(error: unknown): boolean {
    return typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT';
  }

  private throwUnavailable(): never {
    throw new AppError('Shared file is unavailable', 404, 'SHARE_UNAVAILABLE');
  }

}
