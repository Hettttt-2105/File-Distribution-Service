# Relay Phase 4.6F — Recovery and Cleanup

## Implemented behavior

The existing cleanup worker still uses its PostgreSQL advisory lock, in-process overlap guard, startup run, five-minute schedule, and configured grace period. Startup cleanup now completes before the HTTP listener begins accepting requests. Each reconciliation/release operation obtains the engine supervisor's single-operation lease; if an upload/export already owns engine admission or the engine is unavailable, the worker preserves the affected row and file and continues with unrelated work.

The worker reconciles database `ENGINE_READY` and `EXPORTING` records against authenticated engine status and the application storage copy:

- It hashes and counts an existing application file before treating it as published. `EXPORTING` with a valid copy can be moved to `READY`, including when an earlier engine release succeeded but its response was lost.
- If the engine reports `FINALIZED` and no valid application copy exists, Node retries the existing bounded export operation. The application adapter independently verifies bytes, flushes and installs the file without overwriting an existing destination. Only then can the repository move the record to `READY`.
- If the engine reports `NOT_FOUND` and no valid application copy exists, the private row is retained and recovery is reported. The worker does not infer that release or publication succeeded from a missing artifact alone.
- Unexpected engine states, corrupt files, collisions, I/O errors, and database errors leave the record private or pending for a later pass.

`READY` transfers with `engine_release_pending` are checked for their engine artifact. `FINALIZED` artifacts are released over the authenticated protocol; `NOT_FOUND` is treated as an idempotent completed release. Before deleting an expired application copy, the worker durably establishes `engine_release_pending` (including for legacy private rows created before migration 006). The flag is cleared only after release is confirmed. For expired engine-backed transfers, the worker verifies a releasable state, deletes the application file, releases the engine artifact, clears the pending flag, and only then deletes the database row. Missing files and already-released engine sessions are safe to retry. A failure preserves the row and any undeleted storage for a later pass.

The transfer TTL begins when the engine-backed upload reaches `ENGINE_READY`, and is retained through `EXPORTING` and `READY`. The existing `expires_at` and `engine_release_pending` columns are sufficient; no migration was added. For older private rows with a null expiry, cleanup derives an effective expiry from `updated_at + ttl_seconds`. Private engine states are treated as release-pending even if their `engine_release_pending` value predates migration 006's default.

Node application temporary export files use generated UUID names and remain private. The existing inventory sweep ignores invalid names and symlinks and only deletes UUID-shaped artifacts after the configured grace period. An active engine operation prevents cleanup from sweeping temporary artifacts it might still be using. Storage recovery verification hashes through an opened file handle and compares file identity to detect a pathname replacement during inspection.

## Database and public access

No schema state was added. Existing transitions remain `ENGINE_READY → EXPORTING → READY`; `ENGINE_READY` and `EXPORTING` remain excluded from share-link and download queries. The recovery transition checks transfer ID, file ID, storage key, size, digest, and current state in a database transaction. The transfer does not become public until the corresponding application file has passed full SHA-256 and size verification.

## Limits and conservative cases

The engine protocol does not expose an enumeration operation for finalized sessions. Accordingly, Node reconciles engine artifacts only for transfers still represented in PostgreSQL; it never scans or deletes unknown files inside the private C++ storage root. Normal application cleanup releases artifacts before deleting their rows, so this path should not create unreferenced finalized sessions. An artifact orphaned by manual database deletion or external filesystem changes requires operator investigation rather than an unsafe guess. The C++ engine itself fails recovery when it finds staging data without a durable checkpoint and does not automatically delete finalized artifacts based only on age.

The engine's temporary upload-session inactivity cleanup remains in C++; Node does not use filesystem access to infer or remove its files. Real Node-to-C++ recovery integration still requires a runnable Windows engine executable. Linux behavior has not been verified.
