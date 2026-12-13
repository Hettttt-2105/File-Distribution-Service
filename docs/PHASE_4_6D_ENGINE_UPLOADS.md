# Relay Phase 4.6D — Engine-backed upload orchestration

**Status:** Implemented in the Node backend; C++ transfer operations from Phases 4.3–4.5 are reused. Synchronous export and application publication are documented in [Phase 4.6E](PHASE_4_6E_PUBLICATION.md).

## Request flow and compatibility

The existing `POST /api/transfers/upload` route remains the Node-only compatibility path and keeps its existing multipart contract, including zero-byte support. The new `POST /api/transfers/upload/engine` route is explicitly opt-in through `ENGINE_UPLOADS_ENABLED=true`; it also requires `RELAY_ENGINE_ENABLED=true`, the existing executable and dedicated storage-root configuration, and migrations through `006_engine_export_publication.sql`.

Engine-backed requests provide `X-File-Size` (positive decimal byte count) and `X-File-SHA256` (64 hexadecimal characters), plus one multipart file part named `file`. Empty files are rejected by this route because the current C++ BEGIN protocol requires a non-zero file size. Limits are the configured `MAX_UPLOAD_BYTES`, C++'s 10 GiB file limit, 512 KiB chunks, and 20,480 chunks. The chunk payload adds 162 bytes of protocol metadata, remaining below the engine's 1 MiB application-payload limit.

The API validates metadata and obtains the engine's zero-queue upload admission lease before piping the HTTP body into Busboy. One active engine upload is admitted at a time because the service-mode C++ server processes one authenticated connection synchronously. Other uploads receive HTTP 503 and `Retry-After: 1`; there is no waiting queue. Status calls are rejected while the upload lease is held. The HTTP server caps accepted sockets at 256, each request has the configured total upload deadline, and an upload stream has a two-minute inactivity deadline. The request stream is consumed incrementally, with at most a partial chunk plus one full 512 KiB chunk in Node memory; Node waits for each engine acknowledgement before reading/sending the next chunk. Node does not create a temporary copy of the file.

## Identity, protocol, and durable acknowledgement

Node generates UUID transfer and file identities, persists them in PostgreSQL, and sends those same UUIDs in every C++ operation. The opaque database storage key remains reserved for the application-storage path and is never sent to C++ or used to locate the engine artifact. The C++ engine derives its own private paths from the transfer/file UUID pair.

The existing authenticated protocol-v2 connection is reused sequentially for all operations; requests are never concurrent on that socket. The operation payloads follow the C++ serializer in `relay-engine/src/transfer/protocol.cpp` (strings are u16-length-prefixed, integers are big-endian):

| Opcode | Request | Successful response |
| --- | --- | --- |
| `0x10` / `0x11` | BEGIN: transfer UUID, file UUID, u64 size, u32 chunk size, u64 chunk count, hash-present byte, length-prefixed SHA-256 | IDs, chunk size/count, CREATED status |
| `0x12` / `0x13` | CHUNK: IDs, u64 index/offset, u32 byte length, length-prefixed chunk SHA-256, bytes | IDs, index, accepted byte, error code |
| `0x14` / `0x15` | FINALIZE: IDs | IDs, finalized byte, missing count |
| `0x17` / `0x18` | ABORT: IDs | IDs, removed byte |
| `0x19` / `0x1A` | Existing read-only status request/response | UUID, state, file size, chunk size/count, accepted count, activity time |

Each operation has a bounded deadline (30 seconds for transfer operations, two seconds for status). A chunk is counted in Node's accepted progress only after a matching CHUNK_ACK, or after status proves that the durable accepted count advanced by exactly one. On ambiguous CHUNK outcome, Node queries status; if the count did not advance, it resends the exact same UUID, index, offset, bytes, and digest once. A conflicting or unexplained count is returned as an indeterminate retryable failure. The C++ duplicate-write logic verifies stored bytes before acknowledging. There is one in-flight chunk per upload.

Node calculates each chunk SHA-256 and a streaming whole-file SHA-256. It checks the actual byte count and complete digest against the declared headers before requesting finalization. BEGIN is never blindly retried: after a connection loss, status is checked; NOT_FOUND permits one retry, while matching CREATED establishes success. FINALIZE is reconciled by status: FINALIZED confirms success, READY_TO_FINALIZE permits one retry, and other outcomes remain indeterminate. The supervisor restarts the child after loss of its authenticated socket; the active lease waits for authenticated readiness before status reconciliation. There is no automatic unbounded retry or queue.

## Database lifecycle and failure handling

1. PostgreSQL transaction creates `transfers`/`transfer_files` as UPLOADING/PENDING, using the C++ transfer/file UUIDs and a hash of a newly generated management token. The token is not returned from this initial engine route.
2. C++ BEGIN creates the private staged session. Chunks are written and durably receipted by C++.
3. After the multipart parser confirms exactly one valid file and Node verifies declared size and whole-file SHA-256, PostgreSQL moves UPLOADING/PENDING to VERIFYING.
4. Node requests FINALIZE and independently confirms engine status FINALIZED with matching geometry and complete accepted count. C++ has verified the full digest and owns the private staging artifact.
5. A PostgreSQL transaction records transfer/file state ENGINE_READY and the verified size/hash. Expiration remains unset. Phase 4.6E then exports into Node application storage and returns only after a conditional READY transition.

ENGINE_READY is not READY. Existing share and download code remains restricted to public READY rows, which require expiration metadata. At the Phase 4.6D boundary no application storage file exists and Node does not directly open or write the engine artifact. Phase 4.6E transfers bytes over the authenticated protocol and publishes them in Node-owned storage; it does not expose storage keys or filesystem paths.

If a failure occurs after BEGIN and before confirmed FINALIZED, Node attempts authenticated ABORT. It marks the DB row FAILED only after removal is acknowledged or status confirms NOT_FOUND; otherwise UPLOADING/VERIFYING metadata is retained for stale-session recovery. If C++ is confirmed FINALIZED but the final DB transaction fails, Node leaves VERIFYING metadata and does not abort or expose the file. Recovery of that ambiguous pre-ENGINE_READY case is deferred to Phase 4.6F. Cleanup protects ENGINE_READY and EXPORTING application keys; the C++ engine retains its private staging ownership until authenticated release.

## Verification

Backend tests: `cd backend; npm test -- --pool=threads --maxWorkers=1`; backend TypeScript build: `npm run build`.

The real Node-to-C++ tests are `backend/tests/engine-upload.integration.test.ts`. Set `RELAY_ENGINE_EXECUTABLE` to the compiled executable before running that file; the test is skipped only when no executable is available. Example PowerShell:

```powershell
$env:RELAY_ENGINE_EXECUTABLE = (Resolve-Path ..\relay-engine\build\relay-engine.exe).Path
npm test -- --pool=threads --maxWorkers=1 tests/engine-upload.integration.test.ts
```

The test uses temporary engine and application storage roots, checks the published application bytes and post-release engine status, then shuts the supervisor down before removing the temporary directories.

## Boundaries and limitations

- No browser/frontend change: callers must calculate and send the required size and SHA-256 headers themselves.
- Export/publication is implemented in Phase 4.6E. Browser resume, parallel chunks, and multiple engine workers are not implemented.
- Only one active engine upload is admitted and overload is rejected instead of queued.
- The C++ storage root must be dedicated to this single supervised engine as in Phase 4.6B.
- Database migrations through `006_engine_export_publication.sql` must be applied before enabling engine uploads with publication.
- Linux has not been verified by this implementation task unless separately reported by its build results.
