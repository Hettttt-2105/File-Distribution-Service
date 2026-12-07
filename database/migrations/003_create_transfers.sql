-- Phase 1 upload foundation: metadata for one-file transfers.
-- Uploads become READY only after local storage verification succeeds.

CREATE TABLE transfers (
  id UUID PRIMARY KEY,
  status VARCHAR(20) NOT NULL CHECK (status IN ('UPLOADING', 'VERIFYING', 'READY', 'FAILED')),
  total_size_bytes BIGINT NOT NULL DEFAULT 0 CHECK (total_size_bytes >= 0),
  file_count INTEGER NOT NULL DEFAULT 1 CHECK (file_count = 1),
  ttl_seconds INTEGER NOT NULL DEFAULT 604800 CHECK (ttl_seconds > 0),
  failure_code VARCHAR(64),
  verified_at TIMESTAMPTZ,
  expires_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CHECK (status <> 'READY' OR (verified_at IS NOT NULL AND expires_at IS NOT NULL))
);

CREATE INDEX idx_transfers_status_expires_at
  ON transfers (status, expires_at);

CREATE TABLE transfer_files (
  id UUID PRIMARY KEY,
  transfer_id UUID NOT NULL UNIQUE REFERENCES transfers(id) ON DELETE CASCADE,
  original_name VARCHAR(255) NOT NULL CHECK (length(btrim(original_name)) > 0),
  storage_key VARCHAR(512) NOT NULL UNIQUE,
  mime_type VARCHAR(128) NOT NULL,
  size_bytes BIGINT NOT NULL DEFAULT 0 CHECK (size_bytes >= 0),
  sha256 CHAR(64) CHECK (sha256 IS NULL OR sha256 ~ '^[a-f0-9]{64}$'),
  status VARCHAR(20) NOT NULL CHECK (status IN ('PENDING', 'VERIFYING', 'COMPLETED', 'FAILED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CHECK (status <> 'COMPLETED' OR sha256 IS NOT NULL)
);

CREATE INDEX idx_transfer_files_transfer_status
  ON transfer_files (transfer_id, status);
