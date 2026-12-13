# Relay Phase 4.6E — Engine Export and Application Publication

**Status:** Implemented as the synchronous publication path for engine-backed uploads. Startup reconciliation for ambiguous `EXPORTING` rows remains Phase 4.6F.

## Ownership and lifecycle

The C++ engine retains exclusive ownership of its private finalized artifact. Node requests the bytes over the existing mutually authenticated protocol-v2 connection; neither process opens the other's storage tree. Node owns the export temporary file and application final file. The browser receives neither storage key nor filesystem path.

The engine upload route now completes synchronously through:

`UPLOADING → VERIFYING → ENGINE_READY → EXPORTING → READY`

The existing Node-only upload route is unchanged. `ENGINE_READY` and `EXPORTING` remain excluded from public share/download queries. The engine endpoint returns success only after application publication and the conditional `READY` database transition succeed.

## Authenticated engine protocol additions

All messages use the existing v2 14-byte frame header and authenticated connection. String fields use the existing u16-length-prefixed UTF-8 format; integers are big-endian. A response stream uses the request ID from `EXPORT_REQUEST` for every frame.

| Opcode | Message | Payload |
| --- | --- | --- |
| `0x1B` | `EXPORT_REQUEST` | transfer UUID, file UUID |
| `0x1C` | `EXPORT_METADATA` | both UUIDs, u64 size, u32 maximum chunk size, SHA-256 string |
| `0x1D` | `EXPORT_CHUNK` | both UUIDs, u64 offset, u32 length, raw bounded bytes |
| `0x1E` | `EXPORT_COMPLETE` | both UUIDs, u64 total size, SHA-256 string |
| `0x1F` | `RELEASE_FINALIZED` | transfer UUID, file UUID |
| `0x20` | `RELEASE_FINALIZED_ACK` | both UUIDs, removed byte |
| `0x21` / `0x22` | `EXPORT_ACK` / `EXPORT_ACK_ACK` | both UUIDs, u64 total size, SHA-256 string |

Only authenticated service mode accepts export and release. The engine verifies exact session identifiers and `FINALIZED` state before acquiring an export lease. It emits bounded frames (at most the configured chunk limit, currently 512 KiB) and reads the artifact through positioned storage I/O. The lease is released by scope cleanup on completion, read/write failure, disconnect, or server shutdown. Release rejects an active lease. Before deleting an artifact, the engine persists a `RELEASING` checkpoint state. Recovery can distinguish an interrupted release from a missing artifact belonging to an exportable transfer; it resumes deletion if the file remains or removes the checkpoint if deletion had completed. Releasing an already-absent session is idempotent.

Node validates frame version, request ID, opcode, UUIDs, metadata, strict sequential offsets and chunk lengths, total byte count, completion metadata, and truncation. It acknowledges the exact completed identity, size, and digest, and waits for the engine's matching acknowledgement before allowing publication to continue. Extra or misordered frames fail the export. It processes one bounded frame at a time and writes each frame before consuming the next. Whole-file buffering is not used. The export operation has a 15-minute total deadline.

## Application storage publication

Node conditionally changes both database rows from `ENGINE_READY` to `EXPORTING` before export. It compares engine metadata to persisted UUIDs, expected size, and SHA-256. `LocalStorageAdapter` creates a unique exclusive temporary file in its managed `tmp` directory, computes a separate SHA-256 while writing, checks exact size, flushes the file, then atomically installs it into `final` with a same-filesystem hard link. The no-clobber link operation fails when the final key already exists. The temporary link is removed after installation. Filesystem paths and keys are internal only.

The `READY` transaction conditionally marks the file `COMPLETED`, marks the transfer `READY`, sets verification and expiration timestamps, and retains `engine_release_pending=true`. Thus public download eligibility begins only after Node has completed integrity verification and file installation.

If export or validation fails before final installation, Node removes its temporary file and attempts to revert `EXPORTING` to `ENGINE_READY`; the engine artifact remains untouched. If final installation succeeds but the database result is ambiguous, Node retains the final file and `EXPORTING` metadata. It never blindly removes the final file. Phase 4.6F must reconcile this state after process restart.

After `READY` is confirmed, Node requests authenticated `RELEASE_FINALIZED`. A confirmed release clears `engine_release_pending`; a failed or ambiguous release leaves the published application file usable and the pending flag intact for Phase 4.6F retry. Expiry cleanup may remove the application file after its public lifetime, but it cannot delete the transfer row while `engine_release_pending` is true, so release identifiers remain available for retry. Artifact cleanup is not a prerequisite for publication success.

## Cleanup and current limitations

The application cleanup worker protects `ENGINE_READY` and `EXPORTING` storage keys against orphan deletion. `EXPORTING` is not treated as a stale upload. Expired cleanup only selects `READY` rows.

Phase 4.6E does not implement startup reconciliation for a final file plus `EXPORTING` row, or retry of `engine_release_pending`; those are explicit Phase 4.6F responsibilities. Node can `fsync` file data before installation; Node's standard APIs do not provide a portable directory-entry flush on Windows, so power-loss durability of the final directory entry is not claimed. Linux behavior has not been verified unless separately stated by actual build results.

## Verification

The real-process integration test is `backend/tests/engine-upload.integration.test.ts`. It uploads more than one protocol frame, verifies the READY response and application-owned bytes, and confirms the engine session is absent after release. C++ unit tests cover finalized-only export, lease exclusion, positioned reads, release, and idempotency. See task verification results for the exact compiler/test outcome.
