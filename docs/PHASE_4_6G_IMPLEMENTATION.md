# Relay Phase 4.6G — Bounded Concurrency and Browser Resume

## Status and scope

Phase 4.6G adds bounded concurrent engine connections and a resumable browser upload path on top of the authenticated engine and the Phase 4.6E publication flow. The existing Node-only compatibility upload remains available. No schema migration or dependency was added. The original Part1/Part2 C++ prototypes are unchanged.

The C++ transfer engine has a connection worker cap; it is not a parallel chunk scheduler. Operations against `TransferSessionStore` remain serialized by its store mutex, including storage and checkpoint operations. Thus the implementation bounds concurrency safely but does not promise a throughput gain.

## Audited limits and behavior

| Area | Current behavior |
|---|---|
| Engine connections | `worker_threads` caps authenticated client connections and connection workers; default 4, configuration maximum 64. Excess connections are closed. Node starts one control connection plus the configured upload connections. |
| Node engine uploads | `ENGINE_MAX_CONCURRENT_UPLOADS`, default 2, allowed range 1–3. Admission is immediate; there is no waiting queue. A full pool returns retryable HTTP 503. |
| Engine sessions and staging | Existing defaults remain 8 active sessions, 4,096 retained staging files, 10 GiB maximum file and aggregate declared staging bytes. Existing receipt and checkpoint bounds remain in force. |
| Chunk and frame | Browser/Node chunks are 512 KiB, at most 20,480 chunks per transfer. Engine application/frame payload default is 1 MiB. Chunks in a transfer are sequential; independent transfers can use different engine connections. |
| HTTP requests | Backend request timeout remains `UPLOAD_TIMEOUT_MS` (default 15 minutes); HTTP connection cap remains in place. Resumable chunk requests require `Content-Length` between 1 and 512 KiB and have a 120-second inactivity deadline. |
| Storage durability | Engine persists staging bytes before durable chunk receipt/checkpoint ACK. Recovery checks checkpoint bounds, staging inventory, and accepted chunk bytes. Process-crash recovery is the primary guarantee; see the engine README for OS-crash and power-loss limits. |
| Browser persistence | IndexedDB stores transfer/file IDs, scoped capability, filename, size, last-modified metadata, SHA-256 and creation time. It does not store file bytes. After reload, the user reselects the file and it is rehashed before resume. |

## API and resume flow

The browser communicates only with Node. The capability is sent as `Authorization: Bearer …`; it is not placed in a URL. Responses set `Cache-Control: no-store`, `Referrer-Policy: no-referrer`, and `X-Content-Type-Options: nosniff`.

Routes are mounted under `/api/transfers`:

| Method and path | Purpose |
|---|---|
| `POST /upload/engine/resumable` | Create or idempotently recover a pending transfer from stable client-generated UUIDs, a random scoped capability, file metadata, and whole-file SHA-256. |
| `GET /upload/engine/:transferId/:fileId/status` | Authorize by the stored capability hash and reconcile status with the engine's durable accepted chunk count. Also resumes publication where necessary. |
| `PUT /upload/engine/:transferId/:fileId/chunks/:index` | Stream one bounded chunk, verify its size and digest, then rely on engine durable ACK. Sequential prefix and duplicate retry rules prevent out-of-order or conflicting writes. |
| `POST /upload/engine/:transferId/:fileId/finalize` | Idempotently verify/finalize and run the existing artifact publication path; returns READY only when published. |
| `DELETE /upload/engine/:transferId/:fileId` | Abort only an authorized incomplete transfer. The browser aborts its active request first and reports cancellation only after engine and backend cleanup confirm it. Finalized/READY transfers cannot be canceled here. |

After reload or an ambiguous chunk response, the browser asks the server for status. Engine checkpoint state is authoritative; local progress is presentation metadata only. A lost ACK is retried against the same chunk index and digest, so the engine's existing idempotent duplicate handling decides whether to accept it. The UI distinguishes bytes sent from bytes durably accepted and does not show 100% until READY. Publication state can be recovered through status polling. A zero-byte file uses the existing Node-only compatibility path because the C++ protocol requires positive size and chunk count.

The existing HTTP request lifecycle still applies. Connection loss is not treated as cancellation; the transfer can resume until expiration/cleanup. The backend rejects overlapping operations for the same transfer. Admission slots are released in `finally` paths, on disconnect/error, and during supervisor shutdown.

## C++ and Node concurrency model

The C++ server keeps a bounded vector of worker threads and active sockets. `stop()` shuts down active sockets so blocked frame I/O can exit, then joins workers. The worker cap is also the active-connection cap; this is deliberately conservative. Authentication remains mandatory in service mode and has a two-second deadline. The storage-root exclusive lock still permits only one engine process to recover or write that root.

Node's supervisor owns one authenticated control connection and a fixed pool of authenticated upload connections. Pool leases reserve an explicit slot, and no connection accepts concurrent protocol operations. Status uses the control connection so it does not need to queue behind a chunk transfer. Capacity exhaustion produces a controlled retryable 503. There is no queue, avoiding unbounded request accumulation.

`TransferSessionStore` has a global mutex. This protects sessions, receipts, accounting, checkpoints, finalization and cleanup against races, but currently includes slow storage/checkpoint work in the critical section. Consequently, multiple TCP connections are admitted and can serve independent clients, while state-changing engine work may serialize. Per-transfer locks or a bounded worker architecture that avoids long global critical sections may be considered later only with equivalent durability and race tests.

## Security and persistence notes

- The browser's 256-bit upload capability remains scoped to the transfer and is persisted only as resume metadata; the backend stores its hash. It is not logged or included in URLs.
- The Node-to-engine connection retains protocol-v2 mutual HMAC authentication. The startup secret is not exposed to the browser.
- All IDs, chunk positions, content lengths, digests, and server-side transfer state are validated. IndexedDB is treated as untrusted input; server authorization and engine status are checked on resume.
- The browser computes whole-file SHA-256 incrementally in 1 MiB slices and sends 512 KiB chunks, avoiding full-file buffering. Per-chunk requests are sequential, one at a time.
- No database migration is required: existing transfer/file metadata and capability hash columns are reused. The engine's private staging root and Node application publication root remain separate.
- Cancellation is distinct from a network pause. Engine abort must confirm cleanup before the browser displays canceled. If the transfer is already finalized/published, cancellation is rejected and does not remove the READY file.

## Tests and verification

The implementation adds Node service/controller tests for resumable initiation, authoritative status, ordered and duplicate chunks, conflicting data, same-transfer overlap rejection, cancellation, configuration bounds, and lease admission/reuse. A real Node-to-C++ integration test exercises concurrent independent uploads, status, chunk retry, finalization, publication and READY status. C++ integration coverage verifies multiple authenticated connections are admitted up to the limit, excess connections are rejected, and shutdown remains bounded.

Frontend validation includes the TypeScript/Vite production build and a standalone incremental SHA-256 vector test covering empty input and block/padding boundaries. There is no browser automation framework configured in the repository, so refresh/tab-close, UI interaction, and real browser-network fault scenarios were not end-to-end automated. The browser behavior was reviewed at source level; report this as a test limitation.

The concurrency benchmark is a manual, non-gating harness at `backend/scripts/engine-concurrency-benchmark.ts`. It runs two independent uploads at admission caps of one and two for 1 MiB and 16 MiB files. One observed Windows run was:

| File size × uploads | Admission cap | Aggregate elapsed | Aggregate throughput | Node CPU | Peak Node RSS |
|---|---:|---:|---:|---:|---:|
| 1 MiB × 2 | 1 | 124 ms | 16.1 MiB/s | 94 ms | 83.4 MiB |
| 1 MiB × 2 | 2 | 74 ms | 27.1 MiB/s | 15 ms | 93.6 MiB |
| 16 MiB × 2 | 1 | 894 ms | 35.8 MiB/s | 313 ms | 111.1 MiB |
| 16 MiB × 2 | 2 | 507 ms | 63.1 MiB/s | 297 ms | 108.4 MiB |

These are single-run observations, not a performance claim. The benchmark changes the admission cap for the same implementation, does not compare against a historical measured Node implementation, excludes engine startup, and is susceptible to scheduler, filesystem cache, and run-order effects. Repeat with multiple trials before drawing conclusions. Node CPU/RSS are process metrics, not total-system resource use.

Verification performed for this phase:

- MSYS2 UCRT64 GCC 16.2.0 C++ Debug clean build: passed; Debug CTest: 5/5 passed.
- MSYS2 UCRT64 GCC 16.2.0 C++ Release clean build: passed; Release CTest: 5/5 passed.
- Backend TypeScript build: passed.
- Backend full suite with real Release engine executable: 94 passed, 1 skipped (95 total across 11 files). The skipped case checks symlink-safe artifact deletion and is intentionally disabled on Windows.
- Real engine upload integration: 3/3 passed; supervisor integration: 1/1 passed.
- Frontend production build and incremental SHA-256 test: passed (9 vectors).
- `git diff --check`: run as part of final verification.

Linux build, browser UI automation, and cross-browser resume behavior have not been verified.
