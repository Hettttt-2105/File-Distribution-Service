-- C++ finalized transfers remain private until Phase 4.6E publishes them to application storage.
ALTER TABLE transfers DROP CONSTRAINT transfers_status_check;
ALTER TABLE transfers ADD CONSTRAINT transfers_status_check
  CHECK (status IN ('UPLOADING', 'VERIFYING', 'ENGINE_READY', 'READY', 'FAILED'));

ALTER TABLE transfer_files DROP CONSTRAINT transfer_files_status_check;
ALTER TABLE transfer_files ADD CONSTRAINT transfer_files_status_check
  CHECK (status IN ('PENDING', 'VERIFYING', 'ENGINE_READY', 'COMPLETED', 'FAILED'));
