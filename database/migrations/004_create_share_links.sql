-- Phase 2: capability-protected share links for verified one-file transfers.
-- Existing transfers remain unchanged and have no management capability.

ALTER TABLE transfers
  ADD COLUMN manage_token_hash VARCHAR(64),
  ADD CONSTRAINT chk_transfers_manage_token_hash
    CHECK (manage_token_hash IS NULL OR manage_token_hash ~ '^[a-f0-9]{64}$');

CREATE INDEX idx_transfers_manage_token
  ON transfers (id)
  WHERE manage_token_hash IS NOT NULL;

CREATE TABLE share_links (
  id UUID PRIMARY KEY,
  transfer_id UUID NOT NULL REFERENCES transfers(id) ON DELETE CASCADE,
  token_hash VARCHAR(64) NOT NULL UNIQUE CHECK (token_hash ~ '^[a-f0-9]{64}$'),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  expires_at TIMESTAMPTZ NOT NULL,
  revoked_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CHECK (expires_at > created_at),
  CHECK (revoked_at IS NULL OR revoked_at >= created_at)
);

-- One unrevoked share per transfer; revoked links remain as non-secret audit metadata.
CREATE UNIQUE INDEX uq_share_links_one_active_per_transfer
  ON share_links (transfer_id)
  WHERE revoked_at IS NULL;

CREATE INDEX idx_share_links_expiration
  ON share_links (expires_at)
  WHERE revoked_at IS NULL;
