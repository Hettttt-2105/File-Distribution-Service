import { randomUUID } from 'node:crypto';
import type { Pool, PoolClient } from 'pg';
import { pool } from '../../config/database';
import { AppError } from '../../utils/app-error';

export type ShareLinkStatus = 'active' | 'expired' | 'revoked';

export interface ShareLinkRecord {
  readonly id: string;
  readonly transferId: string;
  readonly createdAt: string;
  readonly expiresAt: string;
  readonly revokedAt: string | null;
  readonly status: ShareLinkStatus;
}

export interface PublicShareFile {
  readonly shareLinkId: string;
  readonly fileId: string;
  readonly storageKey: string;
  readonly originalName: string;
  readonly mimeType: string;
  readonly sizeBytes: number;
  readonly sha256: string;
  readonly expiresAt: string;
}

export interface ShareLinkRepository {
  getManagementTokenHash(transferId: string): Promise<string | null>;
  createShareLink(transferId: string, tokenHash: string): Promise<ShareLinkRecord>;
  listShareLinks(transferId: string): Promise<readonly ShareLinkRecord[]>;
  revokeShareLink(transferId: string, shareLinkId: string): Promise<ShareLinkRecord | null>;
  findPublicShare(tokenHash: string): Promise<PublicShareFile | null>;
}

async function transaction<T>(client: PoolClient, callback: () => Promise<T>): Promise<T> {
  await client.query('BEGIN');
  try {
    const result = await callback();
    await client.query('COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw error;
  }
}

function toShareLink(row: {
  id: string;
  transfer_id: string;
  created_at: Date;
  expires_at: Date;
  revoked_at: Date | null;
  status: ShareLinkStatus;
}): ShareLinkRecord {
  return {
    id: row.id,
    transferId: row.transfer_id,
    createdAt: row.created_at.toISOString(),
    expiresAt: row.expires_at.toISOString(),
    revokedAt: row.revoked_at?.toISOString() ?? null,
    status: row.status,
  };
}

export class PostgresShareLinkRepository implements ShareLinkRepository {
  constructor(private readonly database: Pool = pool) {}

  async getManagementTokenHash(transferId: string): Promise<string | null> {
    const result = await this.database.query<{ manage_token_hash: string | null }>(
      'SELECT manage_token_hash FROM transfers WHERE id = $1',
      [transferId]
    );
    return result.rows[0]?.manage_token_hash ?? null;
  }

  async createShareLink(transferId: string, tokenHash: string): Promise<ShareLinkRecord> {
    const client = await this.database.connect();
    try {
      return await transaction(client, async () => {
        const transfer = await client.query<{
          status: string;
          expires_at: Date;
        }>(
          `SELECT status, expires_at
           FROM transfers WHERE id = $1 FOR UPDATE`,
          [transferId]
        );
        const transferRow = transfer.rows[0];
        if (!transferRow) throw new AppError('Transfer is unavailable for sharing', 404, 'TRANSFER_UNAVAILABLE');
        const expiry = await client.query<{ is_unexpired: boolean }>(
          'SELECT $1::timestamptz > clock_timestamp() AS is_unexpired', [transferRow.expires_at]
        );
        if (transferRow.status !== 'READY' || !expiry.rows[0]?.is_unexpired) {
          throw new AppError('Transfer is unavailable for sharing', 409, 'TRANSFER_NOT_SHAREABLE');
        }

        // Keep the partial unique index useful for concurrent/direct inserts by
        // archiving elapsed links before checking whether a live one exists.
        // The transfer row lock serializes all creates for this transfer.
        await client.query(
          `UPDATE share_links SET revoked_at = clock_timestamp(), updated_at = clock_timestamp()
           WHERE transfer_id = $1 AND revoked_at IS NULL AND expires_at <= clock_timestamp()`,
          [transferId]
        );
        const existing = await client.query(
          `SELECT 1 FROM share_links
           WHERE transfer_id = $1 AND revoked_at IS NULL AND expires_at > clock_timestamp() LIMIT 1`,
          [transferId]
        );
        if (existing.rowCount) {
          throw new AppError('This transfer already has an active share link', 409, 'ACTIVE_SHARE_EXISTS');
        }

        const inserted = await client.query<{
          id: string;
          transfer_id: string;
          created_at: Date;
          expires_at: Date;
          revoked_at: Date | null;
          status: ShareLinkStatus;
        }>(
          `INSERT INTO share_links (id, transfer_id, token_hash, expires_at)
           VALUES ($1, $2, $3, LEAST($4::timestamptz, clock_timestamp() + INTERVAL '7 days'))
           RETURNING id, transfer_id, created_at, expires_at, revoked_at, 'active'::text AS status`,
          [randomUUID(), transferId, tokenHash, transferRow.expires_at]
        );
        return toShareLink(inserted.rows[0]!);
      });
    } finally {
      client.release();
    }
  }

  async listShareLinks(transferId: string): Promise<readonly ShareLinkRecord[]> {
    const result = await this.database.query<{
      id: string;
      transfer_id: string;
      created_at: Date;
      expires_at: Date;
      revoked_at: Date | null;
      status: ShareLinkStatus;
    }>(
      `SELECT sl.id, sl.transfer_id, sl.created_at, sl.expires_at, sl.revoked_at,
         CASE WHEN sl.expires_at <= NOW() OR t.expires_at <= NOW() THEN 'expired'
              WHEN sl.revoked_at IS NOT NULL THEN 'revoked'
              ELSE 'active' END AS status
       FROM share_links sl JOIN transfers t ON t.id = sl.transfer_id
       WHERE sl.transfer_id = $1 ORDER BY sl.created_at DESC`,
      [transferId]
    );
    return result.rows.map(toShareLink);
  }

  async revokeShareLink(transferId: string, shareLinkId: string): Promise<ShareLinkRecord | null> {
    const result = await this.database.query<{
      id: string;
      transfer_id: string;
      created_at: Date;
      expires_at: Date;
      revoked_at: Date | null;
      status: ShareLinkStatus;
    }>(
      `UPDATE share_links sl
       SET revoked_at = COALESCE(sl.revoked_at, NOW()), updated_at = NOW()
       FROM transfers t
       WHERE sl.transfer_id = $1 AND sl.id = $2 AND t.id = sl.transfer_id
       RETURNING sl.id, sl.transfer_id, sl.created_at, sl.expires_at, sl.revoked_at,
         CASE WHEN sl.expires_at <= NOW() OR t.expires_at <= NOW() THEN 'expired'
              WHEN sl.revoked_at IS NOT NULL THEN 'revoked'
              ELSE 'active' END AS status`,
      [transferId, shareLinkId]
    );
    const row = result.rows[0];
    return row ? toShareLink(row) : null;
  }

  async findPublicShare(tokenHash: string): Promise<PublicShareFile | null> {
    const result = await this.database.query<{
      share_link_id: string;
      file_id: string;
      storage_key: string;
      original_name: string;
      mime_type: string;
      size_bytes: string;
      sha256: string;
      expires_at: Date;
    }>(
      `SELECT sl.id AS share_link_id, f.id AS file_id, f.storage_key, f.original_name,
         f.mime_type, f.size_bytes, f.sha256, LEAST(sl.expires_at, t.expires_at) AS expires_at
       FROM share_links sl
       JOIN transfers t ON t.id = sl.transfer_id
       JOIN transfer_files f ON f.transfer_id = t.id
       WHERE sl.token_hash = $1 AND sl.revoked_at IS NULL AND sl.expires_at > NOW()
         AND t.status = 'READY' AND t.expires_at > NOW()
         AND f.status = 'COMPLETED' AND f.sha256 IS NOT NULL
       LIMIT 1`,
      [tokenHash]
    );
    const row = result.rows[0];
    if (!row) return null;
    const sizeBytes = Number(row.size_bytes);
    if (!Number.isSafeInteger(sizeBytes) || sizeBytes < 0) {
      throw new Error('Stored file size is invalid');
    }
    return {
      shareLinkId: row.share_link_id,
      fileId: row.file_id,
      storageKey: row.storage_key,
      originalName: row.original_name,
      mimeType: row.mime_type,
      sizeBytes,
      sha256: row.sha256.trim(),
      expiresAt: row.expires_at.toISOString(),
    };
  }
}
