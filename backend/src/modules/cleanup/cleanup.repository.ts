import type { Pool, PoolClient } from 'pg';
import { pool } from '../../config/database';

const CLEANUP_ADVISORY_LOCK_ID = '726569617902';

export interface CleanupStorageRecord {
  readonly transferId: string;
  readonly transferStatus: string;
  readonly transferUpdatedAt: Date;
  readonly expiresAt: Date | null;
  readonly fileId: string | null;
  readonly fileStatus: string | null;
  readonly storageKey: string | null;
  readonly sizeBytes: number | null;
  readonly sha256: string | null;
  readonly originalName: string | null;
  readonly mimeType: string | null;
  readonly engineReleasePending: boolean;
}

export interface ExpiredCleanupRecord {
  readonly transferId: string;
  readonly fileId: string | null;
  readonly storageKey: string | null;
  readonly engineReleasePending: boolean;
}

export interface RecoveredTransfer {
  readonly transferId: string;
  readonly storageKeys: readonly string[];
}

export interface CleanupSession {
  recoverStaleTransfers(cutoff: Date): Promise<readonly RecoveredTransfer[]>;
  listExpiredTransfers(limit: number, afterId?: string): Promise<readonly string[]>;
  getExpiredStorageKeys(transferId: string): Promise<readonly string[]>;
  getExpiredCleanupRecord(transferId: string): Promise<ExpiredCleanupRecord | null>;
  deleteExpiredTransfer(transferId: string): Promise<boolean>;
  listStorageRecords(): Promise<readonly CleanupStorageRecord[]>;
  markReadyTransferUnavailable(transferId: string, fileId: string | null): Promise<boolean>;
  markRecoveredEnginePublicationReady(record: CleanupStorageRecord): Promise<boolean>;
  beginEnginePublicationRecovery(record: CleanupStorageRecord): Promise<boolean>;
  markEngineReleasePending(transferId: string, fileId: string): Promise<void>;
  clearEngineReleasePending(transferId: string, fileId: string): Promise<void>;
}

export type CleanupLockResult<T> = { readonly acquired: false } | { readonly acquired: true; readonly value: T };

export interface CleanupRepository {
  withCleanupLock<T>(operation: (session: CleanupSession) => Promise<T>): Promise<CleanupLockResult<T>>;
}

async function inTransaction<T>(client: PoolClient, operation: () => Promise<T>): Promise<T> {
  await client.query('BEGIN');
  try {
    const result = await operation();
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw error;
  }
}

class PostgresCleanupSession implements CleanupSession {
  constructor(private readonly client: PoolClient) {}

  async recoverStaleTransfers(cutoff: Date): Promise<readonly RecoveredTransfer[]> {
    return inTransaction(this.client, async () => {
      const candidates = await this.client.query<{ id: string }>(
        `SELECT id FROM transfers
         WHERE status IN ('UPLOADING', 'VERIFYING') AND updated_at < $1
         ORDER BY updated_at FOR UPDATE SKIP LOCKED`,
        [cutoff]
      );
      const ids = candidates.rows.map((row) => row.id);
      if (ids.length === 0) return [];

      const fileRows = await this.client.query<{ transfer_id: string; storage_key: string }>(
        'SELECT transfer_id, storage_key FROM transfer_files WHERE transfer_id = ANY($1::uuid[])',
        [ids]
      );
      const changed = await this.client.query<{ id: string }>(
        `UPDATE transfers SET status = 'FAILED', failure_code = 'ABANDONED_UPLOAD', updated_at = NOW()
         WHERE id = ANY($1::uuid[]) AND status IN ('UPLOADING', 'VERIFYING') AND updated_at < $2
         RETURNING id`,
        [ids, cutoff]
      );
      const recoveredIds = changed.rows.map((row) => row.id);
      if (recoveredIds.length === 0) return [];
      await this.client.query(
        `UPDATE transfer_files SET status = 'FAILED', updated_at = NOW()
         WHERE transfer_id = ANY($1::uuid[]) AND status IN ('PENDING', 'VERIFYING')`,
        [recoveredIds]
      );
      const keysByTransfer = new Map<string, string[]>();
      for (const row of fileRows.rows) {
        if (!recoveredIds.includes(row.transfer_id)) continue;
        const keys = keysByTransfer.get(row.transfer_id) ?? [];
        keys.push(row.storage_key);
        keysByTransfer.set(row.transfer_id, keys);
      }
      return recoveredIds.map((transferId) => ({
        transferId,
        storageKeys: keysByTransfer.get(transferId) ?? [],
      }));
    });
  }

  async listExpiredTransfers(limit: number, afterId?: string): Promise<readonly string[]> {
    const result = await this.client.query<{ id: string }>(
      `SELECT id FROM transfers WHERE status IN ('READY', 'ENGINE_READY', 'EXPORTING')
         AND COALESCE(expires_at, CASE WHEN status IN ('ENGINE_READY', 'EXPORTING')
           THEN updated_at + ttl_seconds * INTERVAL '1 second' ELSE NULL END) <= NOW()
         AND ($2::uuid IS NULL OR id > $2::uuid)
       ORDER BY id LIMIT $1`,
      [limit, afterId ?? null]
    );
    return result.rows.map((row) => row.id);
  }

  async getExpiredStorageKeys(transferId: string): Promise<readonly string[]> {
    const result = await this.client.query<{ storage_key: string }>(
      `SELECT f.storage_key FROM transfers t
       JOIN transfer_files f ON f.transfer_id = t.id
       WHERE t.id = $1 AND t.status IN ('READY', 'ENGINE_READY', 'EXPORTING')
         AND COALESCE(t.expires_at, CASE WHEN t.status IN ('ENGINE_READY', 'EXPORTING')
           THEN t.updated_at + t.ttl_seconds * INTERVAL '1 second' ELSE NULL END) <= NOW()`,
      [transferId]
    );
    return result.rows.map((row) => row.storage_key);
  }

  async getExpiredCleanupRecord(transferId: string): Promise<ExpiredCleanupRecord | null> {
    const result = await this.client.query<{ transfer_id: string; file_id: string | null; storage_key: string | null; engine_release_pending: boolean }>(
      `SELECT t.id AS transfer_id, f.id AS file_id, f.storage_key,
         (t.engine_release_pending OR t.status IN ('ENGINE_READY', 'EXPORTING')) AS engine_release_pending
       FROM transfers t LEFT JOIN transfer_files f ON f.transfer_id = t.id
       WHERE t.id = $1 AND t.status IN ('READY', 'ENGINE_READY', 'EXPORTING')
         AND COALESCE(t.expires_at, CASE WHEN t.status IN ('ENGINE_READY', 'EXPORTING')
           THEN t.updated_at + t.ttl_seconds * INTERVAL '1 second' ELSE NULL END) <= NOW()`, [transferId]);
    const row = result.rows[0];
    return row ? { transferId: row.transfer_id, fileId: row.file_id, storageKey: row.storage_key,
      engineReleasePending: row.engine_release_pending } : null;
  }

  async deleteExpiredTransfer(transferId: string): Promise<boolean> {
    const result = await this.client.query(
      `DELETE FROM transfers WHERE id = $1 AND status IN ('READY', 'ENGINE_READY', 'EXPORTING')
         AND COALESCE(expires_at, CASE WHEN status IN ('ENGINE_READY', 'EXPORTING')
           THEN updated_at + ttl_seconds * INTERVAL '1 second' ELSE NULL END) <= NOW()
         AND engine_release_pending = false`,
      [transferId]
    );
    return result.rowCount === 1;
  }

  async listStorageRecords(): Promise<readonly CleanupStorageRecord[]> {
    const result = await this.client.query<{
      transfer_id: string;
      transfer_status: string;
      transfer_updated_at: Date;
      expires_at: Date | null;
      file_id: string | null;
      file_status: string | null;
      storage_key: string | null;
      size_bytes: string | null;
      sha256: string | null;
      original_name: string | null;
      mime_type: string | null;
      engine_release_pending: boolean;
    }>(
      `SELECT t.id AS transfer_id, t.status AS transfer_status, t.updated_at AS transfer_updated_at,
         COALESCE(t.expires_at, CASE WHEN t.status IN ('ENGINE_READY', 'EXPORTING')
           THEN t.updated_at + t.ttl_seconds * INTERVAL '1 second' ELSE NULL END) AS expires_at,
         f.id AS file_id, f.status AS file_status, f.storage_key, f.size_bytes::text AS size_bytes,
         f.sha256, f.original_name, f.mime_type,
         (t.engine_release_pending OR t.status IN ('ENGINE_READY', 'EXPORTING')) AS engine_release_pending
       FROM transfers t LEFT JOIN transfer_files f ON f.transfer_id = t.id
       ORDER BY t.created_at`
    );
    return result.rows.map((row) => ({
      transferId: row.transfer_id,
      transferStatus: row.transfer_status,
      transferUpdatedAt: row.transfer_updated_at,
      expiresAt: row.expires_at,
      fileId: row.file_id,
      fileStatus: row.file_status,
      storageKey: row.storage_key,
      sizeBytes: row.size_bytes === null ? null : Number(row.size_bytes),
      sha256: row.sha256,
      originalName: row.original_name,
      mimeType: row.mime_type,
      engineReleasePending: row.engine_release_pending,
    }));
  }

  async markReadyTransferUnavailable(transferId: string, fileId: string | null): Promise<boolean> {
    return inTransaction(this.client, async () => {
      const changed = await this.client.query(
        `UPDATE transfers SET status = 'FAILED', failure_code = 'STORAGE_FILE_UNAVAILABLE', updated_at = NOW()
         WHERE id = $1 AND status = 'READY' AND expires_at > NOW() RETURNING id`,
        [transferId]
      );
      if (changed.rowCount !== 1) return false;
      if (fileId) {
        await this.client.query(
          `UPDATE transfer_files SET status = 'FAILED', updated_at = NOW()
           WHERE id = $1 AND transfer_id = $2 AND status = 'COMPLETED'`,
          [fileId, transferId]
        );
      }
      return true;
    });
  }

  async markRecoveredEnginePublicationReady(record: CleanupStorageRecord): Promise<boolean> {
    if (!record.fileId || !record.storageKey || !Number.isSafeInteger(record.sizeBytes) ||
        record.sizeBytes === null || record.sizeBytes <= 0 || !record.sha256 || !/^[a-f0-9]{64}$/i.test(record.sha256)) return false;
    return inTransaction(this.client, async () => {
      const file = await this.client.query(
        `UPDATE transfer_files SET status = 'COMPLETED', updated_at = NOW()
         WHERE id = $1 AND transfer_id = $2 AND storage_key = $3 AND size_bytes = $4 AND sha256 = $5
           AND status IN ('ENGINE_READY', 'EXPORTING')`,
        [record.fileId, record.transferId, record.storageKey, record.sizeBytes, record.sha256]
      );
      const transfer = await this.client.query(
        `UPDATE transfers SET status = 'READY', verified_at = NOW(),
           expires_at = COALESCE(expires_at, $2)
         WHERE id = $1 AND status IN ('ENGINE_READY', 'EXPORTING')
           AND (expires_at IS NULL OR expires_at > NOW())`, [record.transferId, record.expiresAt]);
      if (file.rowCount !== 1 || transfer.rowCount !== 1) throw new Error('Recovered publication state transition failed');
      return true;
    });
  }

  async beginEnginePublicationRecovery(record: CleanupStorageRecord): Promise<boolean> {
    if (!record.fileId || !record.storageKey || !Number.isSafeInteger(record.sizeBytes) ||
        record.sizeBytes === null || record.sizeBytes <= 0 || !record.sha256 || !/^[a-f0-9]{64}$/i.test(record.sha256)) return false;
    return inTransaction(this.client, async () => {
      const file = await this.client.query(
        `UPDATE transfer_files SET status = 'EXPORTING', updated_at = NOW()
         WHERE id = $1 AND transfer_id = $2 AND storage_key = $3 AND size_bytes = $4 AND sha256 = $5
           AND status = 'COMPLETED'`,
        [record.fileId, record.transferId, record.storageKey, record.sizeBytes, record.sha256]);
      const transfer = await this.client.query(
        `UPDATE transfers SET status = 'EXPORTING', updated_at = NOW()
         WHERE id = $1 AND status = 'READY' AND engine_release_pending = true AND expires_at > NOW()`,
        [record.transferId]);
      if (file.rowCount !== 1 || transfer.rowCount !== 1) throw new Error('READY recovery transition failed');
      return true;
    });
  }

  async markEngineReleasePending(transferId: string, fileId: string): Promise<void> {
    const result = await this.client.query(
      `UPDATE transfers t SET engine_release_pending = true
       FROM transfer_files f WHERE t.id = $1 AND t.status IN ('READY', 'ENGINE_READY', 'EXPORTING', 'FAILED')
         AND f.id = $2 AND f.transfer_id = t.id AND t.engine_release_pending = false`,
      [transferId, fileId]);
    if (result.rowCount !== 1) {
      const check = await this.client.query(
        `SELECT 1 FROM transfers t JOIN transfer_files f ON f.transfer_id = t.id
         WHERE t.id = $1 AND f.id = $2 AND t.status IN ('READY', 'ENGINE_READY', 'EXPORTING', 'FAILED')
           AND t.engine_release_pending = true`, [transferId, fileId]);
      if (check.rowCount !== 1) throw new Error('Engine release intent could not be persisted');
    }
  }

  async clearEngineReleasePending(transferId: string, fileId: string): Promise<void> {
    const result = await this.client.query(
      `UPDATE transfers t SET engine_release_pending = false
       FROM transfer_files f WHERE t.id = $1 AND t.engine_release_pending = true
         AND t.status IN ('READY', 'ENGINE_READY', 'EXPORTING', 'FAILED') AND f.id = $2 AND f.transfer_id = t.id`,
      [transferId, fileId]);
    if (result.rowCount !== 1) {
      const check = await this.client.query(
        `SELECT 1 FROM transfers t JOIN transfer_files f ON f.transfer_id = t.id
         WHERE t.id = $1 AND f.id = $2 AND t.status IN ('READY', 'ENGINE_READY', 'EXPORTING', 'FAILED')
           AND t.engine_release_pending = false`, [transferId, fileId]);
      if (check.rowCount !== 1) throw new Error('Engine release state could not be persisted');
    }
  }
}

export class PostgresCleanupRepository implements CleanupRepository {
  constructor(private readonly database: Pool = pool) {}

  async withCleanupLock<T>(operation: (session: CleanupSession) => Promise<T>): Promise<CleanupLockResult<T>> {
    const client = await this.database.connect();
    let acquired = false;
    let broken = false;
    try {
      const result = await client.query<{ locked: boolean }>(
        'SELECT pg_try_advisory_lock($1::bigint) AS locked',
        [CLEANUP_ADVISORY_LOCK_ID]
      );
      acquired = result.rows[0]?.locked === true;
      if (!acquired) return { acquired: false };
      const value = await operation(new PostgresCleanupSession(client));
      return { acquired: true, value };
    } finally {
      if (acquired) {
        try {
          await client.query('SELECT pg_advisory_unlock($1::bigint)', [CLEANUP_ADVISORY_LOCK_ID]);
        } catch {
          broken = true;
          console.error('[cleanup] Advisory lock release failed');
        }
      }
      client.release(broken);
    }
  }
}
