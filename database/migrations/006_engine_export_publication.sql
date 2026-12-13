-- EXPORTING remains private until Node has durably installed the verified application file.
ALTER TABLE transfers DROP CONSTRAINT transfers_status_check;
ALTER TABLE transfers ADD CONSTRAINT transfers_status_check
  CHECK (status IN ('UPLOADING', 'VERIFYING', 'ENGINE_READY', 'EXPORTING', 'READY', 'FAILED'));

ALTER TABLE transfer_files DROP CONSTRAINT transfer_files_status_check;
ALTER TABLE transfer_files ADD CONSTRAINT transfer_files_status_check
  CHECK (status IN ('PENDING', 'VERIFYING', 'ENGINE_READY', 'EXPORTING', 'COMPLETED', 'FAILED'));

ALTER TABLE transfers ADD COLUMN engine_release_pending BOOLEAN NOT NULL DEFAULT false;
