import type { Pool, PoolClient } from 'pg';
import { pool } from '../../config/database';

export interface PendingTransferInput {
  readonly transferId: string;
  readonly fileId: string;
  readonly originalName: string;
  readonly storageKey: string;
  readonly mimeType: string;
  readonly managementTokenHash: string;
}

export interface CompletedTransferInput extends PendingTransferInput {
  readonly sizeBytes: number;
  readonly sha256: string;
}
export interface EngineReadyTransferInput extends CompletedTransferInput {}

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
  touchActive(transferId: string): Promise<void>;
  markVerifying(transferId: string, fileId: string, sizeBytes: number): Promise<void>;
  markCompleted(input: CompletedTransferInput): Promise<CompletedTransfer>;
  markEngineReady(input: EngineReadyTransferInput): Promise<void>;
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
           VALUES ($1, 'UPLOADING', 0, 1, $2)`,
          [input.transferId, input.managementTokenHash]
        );
        await client.query(
          `INSERT INTO transfer_files
             (id, transfer_id, original_name, storage_key, mime_type, size_bytes, status)
           VALUES ($1, $2, $3, $4, $5, 0, 'PENDING')`,
          [input.fileId, input.transferId, input.originalName, input.storageKey, input.mimeType]
        );
      });
    } finally {
      client.release();
    }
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
          `UPDATE transfers SET status = 'ENGINE_READY', total_size_bytes = $2, verified_at = NOW(), updated_at = NOW()
           WHERE id = $1 AND status = 'VERIFYING' AND expires_at IS NULL`,
          [input.transferId, input.sizeBytes]
        );
        if (file.rowCount !== 1 || transfer.rowCount !== 1) throw new Error('Engine transfer state transition failed');
      });
    } finally { client.release(); }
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
