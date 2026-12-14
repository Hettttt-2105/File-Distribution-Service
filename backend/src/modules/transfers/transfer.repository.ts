import type { Pool, PoolClient } from 'pg';
import { pool } from '../../config/database';

export interface PendingTransferInput {
  readonly transferId: string;
  readonly fileId: string;
  readonly originalName: string;
  readonly storageKey: string;
  readonly mimeType: string;
  readonly managementTokenHash: string;
  readonly sizeBytes?: number;
  readonly sha256?: string;
}

export interface ResumableUploadMetadata {
  readonly transferId: string; readonly fileId: string; readonly originalName: string;
  readonly storageKey: string; readonly mimeType: string; readonly sizeBytes: number; readonly sha256: string;
  readonly transferStatus: string; readonly fileStatus: string; readonly expiresAt: string | null;
  readonly createdAt: string;
}

export interface CompletedTransferInput extends PendingTransferInput {
  readonly sizeBytes: number;
  readonly sha256: string;
}
export interface EngineReadyTransferInput extends CompletedTransferInput {}
export interface EnginePublicationRecord extends Omit<EngineReadyTransferInput, 'managementTokenHash'> {}

export interface CompletedTransfer {
  readonly transferId: string;
  readonly fileId: string;
  readonly storageKey: string;
  readonly originalName: string;
  readonly mimeType: string;
  readonly sizeBytes: number;
  readonly sha256: string;
  readonly createdAt: string;
  readonly expiresAt: string;
}

async function inTransaction<T>(client: PoolClient, work: () => Promise<T>): Promise<T> {
  await client.query('BEGIN');
  try {
    const result = await work();
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw error;
  }
}

export interface TransferRepository {
  createPending(input: PendingTransferInput): Promise<void>;
  getResumableUpload(transferId: string, fileId: string, managementTokenHash: string): Promise<ResumableUploadMetadata | null>;
  touchActive(transferId: string): Promise<void>;
  markVerifying(transferId: string, fileId: string, sizeBytes: number): Promise<void>;
  markCompleted(input: CompletedTransferInput): Promise<CompletedTransfer>;
  markEngineReady(input: EngineReadyTransferInput): Promise<void>;
  beginEnginePublication(transferId: string, fileId: string): Promise<EnginePublicationRecord>;
  revertEnginePublication(transferId: string, fileId: string): Promise<void>;
  markEnginePublished(input: EnginePublicationRecord): Promise<CompletedTransfer>;
  markEngineReleased(transferId: string, fileId: string): Promise<void>;
  markFailed(transferId: string, fileId: string, failureCode: string): Promise<void>;
}

export class PostgresTransferRepository implements TransferRepository {
  constructor(private readonly database: Pool = pool) {}

  async createPending(input: PendingTransferInput): Promise<void> {
    const client = await this.database.connect();
    try {
      await inTransaction(client, async () => {
        await client.query(
          `INSERT INTO transfers (id, status, total_size_bytes, file_count, manage_token_hash)
           VALUES ($1, 'UPLOADING', $3, 1, $2)`,
          [input.transferId, input.managementTokenHash, input.sizeBytes ?? 0]
        );
        await client.query(
          `INSERT INTO transfer_files
             (id, transfer_id, original_name, storage_key, mime_type, size_bytes, sha256, status)
           VALUES ($1, $2, $3, $4, $5, $6, $7, 'PENDING')`,
          [input.fileId, input.transferId, input.originalName, input.storageKey, input.mimeType, input.sizeBytes ?? 0, input.sha256 ?? null]
        );
      });
    } finally {
      client.release();
    }
  }

  async getResumableUpload(transferId: string, fileId: string, managementTokenHash: string): Promise<ResumableUploadMetadata | null> {
    const result = await this.database.query<{ transfer_id: string; file_id: string; original_name: string; storage_key: string; mime_type: string; size_bytes: string; sha256: string | null; transfer_status: string; file_status: string; expires_at: Date | null; created_at: Date }>(
      `SELECT t.id AS transfer_id, f.id AS file_id, f.original_name, f.storage_key, f.mime_type,
         f.size_bytes::text AS size_bytes, f.sha256, t.status AS transfer_status, f.status AS file_status, t.expires_at, f.created_at
       FROM transfers t JOIN transfer_files f ON f.transfer_id = t.id
       WHERE t.id = $1 AND f.id = $2 AND t.manage_token_hash = $3
         AND t.status IN ('UPLOADING', 'VERIFYING', 'ENGINE_READY', 'EXPORTING', 'READY')
         AND f.status IN ('PENDING', 'VERIFYING', 'ENGINE_READY', 'EXPORTING', 'COMPLETED')`,
      [transferId, fileId, managementTokenHash]);
    if (result.rowCount !== 1) return null;
    const row = result.rows[0]!;
    const sizeBytes = Number(row.size_bytes);
    if (!Number.isSafeInteger(sizeBytes) || sizeBytes <= 0 || !row.sha256) return null;
    return { transferId: row.transfer_id, fileId: row.file_id, originalName: row.original_name, storageKey: row.storage_key,
      mimeType: row.mime_type, sizeBytes, sha256: row.sha256, transferStatus: row.transfer_status,
      fileStatus: row.file_status, expiresAt: row.expires_at?.toISOString() ?? null, createdAt: row.created_at.toISOString() };
  }

  async touchActive(transferId: string): Promise<void> {
    const result = await this.database.query(
      `UPDATE transfers SET updated_at = NOW()
       WHERE id = $1 AND status IN ('UPLOADING', 'VERIFYING')`,
      [transferId]
    );
    if (result.rowCount !== 1) throw new Error('Transfer is no longer active');
  }

  async markVerifying(transferId: string, fileId: string, sizeBytes: number): Promise<void> {
    const client = await this.database.connect();
    try {
      await inTransaction(client, async () => {
        const transfer = await client.query(
          `UPDATE transfers SET status = 'VERIFYING', total_size_bytes = $2, updated_at = NOW()
           WHERE id = $1 AND status = 'UPLOADING'`,
          [transferId, sizeBytes]
        );
        const file = await client.query(
          `UPDATE transfer_files SET status = 'VERIFYING', size_bytes = $2, updated_at = NOW()
           WHERE id = $1 AND transfer_id = $3 AND status = 'PENDING'`,
          [fileId, sizeBytes, transferId]
        );
        if (transfer.rowCount !== 1 || file.rowCount !== 1) throw new Error('Transfer state transition failed');
      });
    } finally {
      client.release();
    }
  }

  async markCompleted(input: CompletedTransferInput): Promise<CompletedTransfer> {
    const client = await this.database.connect();
    try {
      return await inTransaction(client, async () => {
        const file = await client.query(
          `UPDATE transfer_files SET status = 'COMPLETED', sha256 = $3, updated_at = NOW()
           WHERE id = $1 AND transfer_id = $2 AND status = 'VERIFYING'
           RETURNING created_at`,
          [input.fileId, input.transferId, input.sha256]
        );
        const transfer = await client.query(
          `UPDATE transfers SET status = 'READY', verified_at = NOW(),
             expires_at = NOW() + ttl_seconds * INTERVAL '1 second', updated_at = NOW()
           WHERE id = $1 AND status = 'VERIFYING'
           RETURNING expires_at, verified_at`,
          [input.transferId]
        );
        if (file.rowCount !== 1 || transfer.rowCount !== 1) throw new Error('Transfer state transition failed');
        const fileRow = file.rows[0] as { created_at: Date };
        const transferRow = transfer.rows[0] as { expires_at: Date };
        return {
          transferId: input.transferId,
          fileId: input.fileId,
          storageKey: input.storageKey,
          originalName: input.originalName,
          mimeType: input.mimeType,
          sizeBytes: input.sizeBytes,
          sha256: input.sha256,
          createdAt: fileRow.created_at.toISOString(),
          expiresAt: transferRow.expires_at.toISOString(),
        };
      });
    } finally {
      client.release();
    }
  }

  async markEngineReady(input: EngineReadyTransferInput): Promise<void> {
    const client = await this.database.connect();
    try {
      await inTransaction(client, async () => {
        const file = await client.query(
          `UPDATE transfer_files SET status = 'ENGINE_READY', size_bytes = $3, sha256 = $4, updated_at = NOW()
           WHERE id = $1 AND transfer_id = $2 AND status = 'VERIFYING'`,
          [input.fileId, input.transferId, input.sizeBytes, input.sha256]
        );
        const transfer = await client.query(
          `UPDATE transfers SET status = 'ENGINE_READY', total_size_bytes = $2, engine_release_pending = true,
             expires_at = NOW() + ttl_seconds * INTERVAL '1 second', updated_at = NOW()
           WHERE id = $1 AND status = 'VERIFYING' AND expires_at IS NULL`,
          [input.transferId, input.sizeBytes]
        );
        if (file.rowCount !== 1 || transfer.rowCount !== 1) throw new Error('Engine transfer state transition failed');
      });
    } finally { client.release(); }
  }

  async beginEnginePublication(transferId: string, fileId: string): Promise<EnginePublicationRecord> {
    const client = await this.database.connect();
    try {
      return await inTransaction(client, async () => {
        const transfer = await client.query(`UPDATE transfers SET status = 'EXPORTING', updated_at = NOW()
          WHERE id = $1 AND status = 'ENGINE_READY' AND expires_at > NOW()`, [transferId]);
        const file = await client.query<{ original_name: string; storage_key: string; mime_type: string; size_bytes: string; sha256: string }>(
          `UPDATE transfer_files SET status = 'EXPORTING', updated_at = NOW()
           WHERE id = $1 AND transfer_id = $2 AND status = 'ENGINE_READY'
           RETURNING original_name, storage_key, mime_type, size_bytes::text AS size_bytes, sha256`, [fileId, transferId]);
        if (transfer.rowCount !== 1 || file.rowCount !== 1) throw new Error('Engine publication state transition failed');
        const row = file.rows[0]!;
        const sizeBytes = Number(row.size_bytes);
        if (!Number.isSafeInteger(sizeBytes) || sizeBytes <= 0 || !row.sha256) throw new Error('Engine publication metadata is invalid');
        return { transferId, fileId, originalName: row.original_name, storageKey: row.storage_key,
          mimeType: row.mime_type, sizeBytes, sha256: row.sha256 };
      });
    } finally { client.release(); }
  }

  async revertEnginePublication(transferId: string, fileId: string): Promise<void> {
    const client = await this.database.connect();
    try {
      await inTransaction(client, async () => {
        const transfer = await client.query(`UPDATE transfers SET status = 'ENGINE_READY', updated_at = NOW()
          WHERE id = $1 AND status = 'EXPORTING'`, [transferId]);
        const file = await client.query(`UPDATE transfer_files SET status = 'ENGINE_READY', updated_at = NOW()
          WHERE id = $1 AND transfer_id = $2 AND status = 'EXPORTING'`, [fileId, transferId]);
        if (transfer.rowCount !== 1 || file.rowCount !== 1) throw new Error('Engine publication rollback transition failed');
      });
    } finally { client.release(); }
  }

  async markEnginePublished(input: EnginePublicationRecord): Promise<CompletedTransfer> {
    const client = await this.database.connect();
    try {
      return await inTransaction(client, async () => {
        const file = await client.query(`UPDATE transfer_files SET status = 'COMPLETED', updated_at = NOW()
          WHERE id = $1 AND transfer_id = $2 AND status = 'EXPORTING' AND size_bytes = $3 AND sha256 = $4
          RETURNING created_at`, [input.fileId, input.transferId, input.sizeBytes, input.sha256]);
        const transfer = await client.query<{ expires_at: Date }>(`UPDATE transfers SET status = 'READY', verified_at = NOW(), updated_at = NOW()
          WHERE id = $1 AND status = 'EXPORTING' AND engine_release_pending = true AND expires_at > NOW() RETURNING expires_at`, [input.transferId]);
        if (file.rowCount !== 1 || transfer.rowCount !== 1) throw new Error('Engine READY transition failed');
        return { transferId: input.transferId, fileId: input.fileId, storageKey: input.storageKey,
          originalName: input.originalName, mimeType: input.mimeType, sizeBytes: input.sizeBytes, sha256: input.sha256,
          createdAt: (file.rows[0] as { created_at: Date }).created_at.toISOString(),
          expiresAt: transfer.rows[0]!.expires_at.toISOString() };
      });
    } finally { client.release(); }
  }

  async markEngineReleased(transferId: string, fileId: string): Promise<void> {
    const result = await this.database.query(`UPDATE transfers t SET engine_release_pending = false, updated_at = NOW()
      FROM transfer_files f WHERE t.id = $1 AND t.status = 'READY' AND t.engine_release_pending = true
        AND f.id = $2 AND f.transfer_id = t.id`, [transferId, fileId]);
    if (result.rowCount !== 1) {
      const check = await this.database.query(`SELECT 1 FROM transfers t JOIN transfer_files f ON f.transfer_id = t.id
        WHERE t.id = $1 AND f.id = $2 AND t.status = 'READY' AND t.engine_release_pending = false`, [transferId, fileId]);
      if (check.rowCount !== 1) throw new Error('Engine release acknowledgement could not be persisted');
    }
  }

  async markFailed(transferId: string, fileId: string, failureCode: string): Promise<void> {
    const client = await this.database.connect();
    try {
      await inTransaction(client, async () => {
        await client.query(
          `UPDATE transfers SET status = 'FAILED', failure_code = $2, updated_at = NOW()
           WHERE id = $1 AND status <> 'FAILED'`,
          [transferId, failureCode]
        );
        await client.query(
          `UPDATE transfer_files SET status = 'FAILED', updated_at = NOW()
           WHERE id = $1 AND transfer_id = $2 AND status <> 'FAILED'`,
          [fileId, transferId]
        );
      });
    } finally {
      client.release();
    }
  }
}
