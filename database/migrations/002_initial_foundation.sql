-- Migration 002: Minimal Phase 1 database foundation primitives
-- Creates shared updated_at trigger helper and minimal system_metadata table.
-- Domain tables (transfers, files, share_links, users, etc.) are intentionally deferred to later phases.

CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
  NEW.updated_at = NOW();
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE IF NOT EXISTS system_metadata (
  key VARCHAR(128) PRIMARY KEY,
  value JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1
    FROM pg_trigger
    WHERE tgname = 'trg_system_metadata_set_updated_at'
  ) THEN
    CREATE TRIGGER trg_system_metadata_set_updated_at
      BEFORE UPDATE ON system_metadata
      FOR EACH ROW
      EXECUTE FUNCTION set_updated_at();
  END IF;
END;
$$;

INSERT INTO system_metadata (key, value)
VALUES ('relay_foundation', '{"phase": 1, "initialized": true}'::jsonb)
ON CONFLICT (key) DO NOTHING;
