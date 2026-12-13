# Relay Phase 4.6A — Node.js and C++ Engine Integration Design

**Status:** Design proposal only. No Node.js/engine integration has been implemented. This revision incorporates review requirements for mutual authentication, cleanup ordering, and exclusive engine storage ownership.

**Scope:** Repository-grounded design. Proposed behavior is identified as such; no integration implementation is included.

Relay's product rule remains: **Node.js owns public APIs, policy, PostgreSQL metadata, share authorization, and downloads. The C++ engine owns its private staging files, chunk receipts, integrity checks, and checkpoint recovery.** The two processes must not write the same artifact. This design keeps the current upload route working while a separately testable engine upload path is added.

## 1. Executive summary

The repository has two useful but separate foundations:

- `POST /api/transfers/upload` is a working one-file multipart upload. Node.js creates a PENDING database record, streams the request into its own `tmp` directory, hashes and verifies the stored bytes, renames the file into its `final` directory, and marks the database transfer READY.
- `relay-engine/` accepts framed loopback TCP requests and implements BEGIN, CHUNK, FINALIZE, ABORT, chunk/file SHA-256 validation, staging files, durable checkpoints, and startup recovery.

They are **not integrated**. The engine has no authenticated handshake, no Node client, no transfer-status query, and no finalized-file export/publication operation. Its server processes one TCP client at a time. Its listener also has unauthenticated PING and SHUTDOWN operations. It must not receive backend requests until mutual authentication is implemented.

**Recommendation:** retain loopback TCP and the existing frame format as the starting point, then add a versioned mutually authenticated protocol before Node calls. Node should supervise the engine in Windows development and pass a fresh secret through the child's stdin pipe. Both peers prove possession using separate domain-separated HMAC proofs bound to fresh nonces. The engine must also acquire an exclusive OS lock for its canonical storage root before recovery or any staging/checkpoint access. On Linux, use the same process boundary and protocol initially; consider UDS later only if it materially improves host access control.

Keep engine staging and application storage in separate roots. After engine finalization, Node should request a bounded read-only export, write it to a private temporary artifact in application storage, independently verify size and SHA-256, flush and atomically rename it within that root, and only then commit READY in PostgreSQL. Cleanup and restart reconciliation must coordinate both roots.

## 2. Existing architecture discovered

### 2.1 Current upload path

`backend/src/app.ts` mounts `createTransferRouter()` at `/api/transfers`. `transfer.routes.ts` exposes `POST /upload` and constructs `TransferService` with `PostgresTransferRepository` and `LocalStorageAdapter`.

`transfer.controller.ts` parses multipart requests with Busboy. It accepts exactly one `file` part and no form fields, with a configured file-size limit. `TransferService.uploadFile()` generates transfer, file, storage-key, and management-token values; stores only the management token hash; writes PENDING metadata in a PostgreSQL transaction; then calls `LocalStorageAdapter.writeAndVerify()` on the incoming stream. That adapter writes `tmp/<storageKey>.part` with mode `0600`, enforces the byte limit while streaming, computes SHA-256, compares it to a hash of the stored file, and renames the temporary artifact to `final/<storageKey>`. The service then marks file COMPLETED and transfer READY in one PostgreSQL transaction. The raw management token is returned with the upload response; the storage key is omitted from the public response.

The current browser `frontend/src/services/transferService.ts` uses XHR multipart upload and reports byte progress. `UploadPanel.tsx` supports one file up to 100 MiB, cancellation, then share creation, listing, and revocation. It does not upload chunks or resume after refresh.

### 2.2 Current database and sharing path

Migrations `003_create_transfers.sql` and `004_create_share_links.sql` constrain the current model to one file per transfer. Transfer statuses are `UPLOADING`, `VERIFYING`, `READY`, and `FAILED`; file statuses are `PENDING`, `VERIFYING`, `COMPLETED`, and `FAILED`. A transfer carries a TTL (default seven days), timestamps, and an optional management-token hash. A file row stores an opaque storage key, original filename, MIME type, size, status, and SHA-256.

The share service authorizes management actions by verifying a 256-bit opaque bearer token against its stored SHA-256 hash using a timing-safe comparison. Share-link tokens are also opaque; only their hashes are stored. Public share lookup requires an unrevoked, unexpired share, a READY and unexpired transfer, and a COMPLETED file with a digest. `download.controller.ts` checks authorization and expiry before parsing a byte range or opening storage. It serves attachment responses with safe content headers, ETag, and single-range support; multiple ranges are treated as a full-file response by `download-range.ts`.

This is capability-based management, not user-account authentication. The inspected backend has no account/guest login middleware or per-account guest quota enforcement. `MAX_UPLOAD_BYTES` is enforced; account/guest policy remains future work unless implemented elsewhere.

### 2.3 Current cleanup and health

`server.ts` constructs and starts `CleanupWorker` with the PostgreSQL cleanup repository and Node `LocalStorageAdapter`. The worker runs immediately and on a five-minute default interval. `runOnce()` prevents overlap in one process; `PostgresCleanupRepository.withCleanupLock()` uses a session-level PostgreSQL advisory lock to serialize workers across backend instances. It marks stale UPLOADING/VERIFYING transfers failed, deletes expired READY files before deleting their rows, reconciles records, and performs an aged orphan sweep. It only knows Node storage and cannot clean engine staging.

`GET /health` checks the Node process and PostgreSQL (`SELECT 1`). It does not check the C++ engine. Node starts without requiring the initial database check to succeed, but health reports database degradation. `server.ts` does not spawn or supervise an engine today.

### 2.4 Current C++ engine

The engine frame is 14 bytes: `RLY1`, protocol version 1, opcode, a Big Endian request ID, and a Big Endian payload length. The current operation set is PING/PONG/ERROR/SHUTDOWN plus BEGIN_TRANSFER, CHUNK_DATA, FINALIZE_TRANSFER, ABORT_TRANSFER and acknowledgements/errors. `transfer/protocol.cpp` encodes validated UUID identifiers, sizes, chunk geometry, SHA-256 strings, and payload bytes. Frames are bounded before payload allocation.

`TcpServer::start()` validates configuration and calls `TransferSessionStore::recover()` before listening. `run()` accepts and services one client connection synchronously at a time. The session store validates chunk ranges and digests, writes positioned bytes through `LocalStorage`, syncs them, and persists checkpoint receipts before ACK. Duplicate chunk retries re-read and hash the stored range. Finalization hashes the whole file, records FINALIZED state, and is idempotent after finalization. Checkpoints are versioned and bounded; restart recovery validates receipts and file metadata. The engine retains finalized artifacts in engine staging; it has no export or release operation.

Configured limits include a 512 KiB default chunk, 1 MiB max payload, 8 MiB max frame, 10 GiB per-file and aggregate staging caps, 8 active sessions, 4,096 retained files, and a 24-hour inactivity timeout. `worker_threads` is validated, but the current TCP server does not use a worker pool. The server accepts only IPv4 loopback, but protocol authentication is absent. PING and SHUTDOWN are unauthenticated. Windows Debug and Release were previously verified; Linux has not been verified.

### 2.5 Current versus proposed responsibility

| Component | Existing responsibility | Proposed integration responsibility |
|---|---|---|
| Browser | One multipart upload; progress/cancel; capability-based share management | New chunked initiation/chunk/finalize flow may be added; browser still talks only to Node |
| Node/Express | Public upload, PostgreSQL records, management/share APIs, public downloads, cleanup worker | Continue to own HTTP, authorization/policy, database state, engine orchestration, publication into app storage, reconciliation |
| PostgreSQL | Transfer/file status, TTL, storage key, SHA-256, management token hash, share token hashes and revocation | Remain application source of truth; add minimal durable engine/publication reconciliation metadata only if existing rows cannot express it safely |
| C++ engine | Internal TCP transport; sessions; private staging; chunk/file hash; checkpoint; recovery | Own all writes and cleanup in its private staging root; expose authenticated status, export, and release operations in a later protocol version |
| Filesystem | Node owns `tmp` and `final`; engine owns `staging` and `checkpoints` under its configured root | Keep roots separate; no shared pathname may be writable by both processes |

The main duplicate-state risk is that **both systems currently have independent transfer status and cleanup concepts**. PostgreSQL knows product lifecycle/expiry; engine checkpoints know accepted chunks and local staging. They must be reconciled explicitly, not treated as one transaction.

## 3. IPC and trust boundary

### 3.1 Transport comparison

| Option | Benefits | Costs for this repository | Decision |
|---|---|---|---|
| Loopback TCP | Already implemented and tested on Windows; portable to Linux; easy client, timeouts, framing, and fault tests | Any local process can attempt to connect; TCP does not establish process identity | **Use initially, but require mutual protocol authentication before Node integration.** Bind only to `127.0.0.1`; never expose the port publicly. |
| Windows named pipe | Windows ACL can restrict the endpoint to the backend account; no TCP port | Platform-specific server/client and ACL code; a second transport implementation and test matrix | Reconsider only if Windows local process ACLs become a concrete requirement. |
| Unix domain socket | Linux filesystem permissions and peer credentials can limit access; no TCP port | Not the current Windows implementation; paths, permissions, and lifecycle differ; Windows support is not established here | Consider for Linux only if it materially improves isolation and a portable abstraction is justified. |

Keep the current TCP transport. Do not replace it with UDS or named pipes solely for novelty. For Windows development Node and engine run as parent/child processes on the same host; on Linux they remain separate same-host processes. Linux compatibility has not been built or tested.

### 3.2 Proposed mutual authentication

Loopback binding is necessary but insufficient. Add a protocol-v2 authenticated connection handshake before accepting any application operation.

1. Node generates a fresh 32-byte secret using `crypto.randomBytes()` for each engine process launch.
2. Node passes the secret through the child process's stdin pipe once, not a command-line argument, URL, `.env` setting, or log. The engine reads the fixed-size secret before opening its listener. It is held only in process memory and zeroed on shutdown where practical.
3. Node connects to loopback and sends AUTH_INIT with a fresh 256-bit client nonce and request ID. The engine generates a fresh 256-bit server nonce and returns it with a server proof: `HMAC-SHA-256(secret, "relay/engine-auth/server/v2" || 0x00 || protocol-version || client-nonce || server-nonce || length-prefixed-connection-context)`. Nonces are fixed-width 32-byte fields; context has an unambiguous encoding.
4. Node verifies the server proof in constant time **before trusting the listener or sending any application operation**. It then sends a client proof: `HMAC-SHA-256(secret, "relay/node-auth/client/v2" || 0x00 || protocol-version || client-nonce || server-nonce || length-prefixed-connection-context)`. Separate labels prevent reflection between directions. The engine verifies the client proof in constant time and returns AUTH_OK with a final server confirmation using a third label, for example `"relay/engine-auth/complete/v2"`, over the same transcript. Node verifies it before marking the connection authenticated.
5. Both peers enforce a strict state machine: AUTH_INIT, one fresh challenge, one matching client proof, and one completion confirmation. Node generates/tracks client nonces; the engine generates/tracks server nonces. Each side rejects a nonce already used in that process epoch and consumes each challenge exactly once. Keep hashes of completed nonces in a bounded replay set. If it reaches its cap, fail closed and require controlled engine restart with a new secret rather than evicting entries and weakening replay detection. Duplicate, out-of-order, replayed, malformed, or incomplete handshakes close the connection. Unauthenticated sockets have a short deadline (proposed default: 2 seconds), and no access to PING, SHUTDOWN, or transfer operations. The current synchronous server permits only one accepted connection at a time; add a failed-auth rate limit to reduce repeated local denial of service. No application operation is accepted until mutual authentication succeeds.
6. Authentication is per connection. On engine restart the secret rotates, old connections fail, and Node reconnects and authenticates with the new child secret.

The server proof prevents Node from trusting a fake local TCP listener: a listener without the current child secret cannot produce a valid proof for Node's fresh client nonce. The client proof separately prevents an unauthorized local client from using a genuine engine. The final confirmation tells Node that the engine accepted the client proof. This is mutual proof of possession, not encryption or mutual host identity. A transparent relay to the genuine child can still deny service. Same-user process inspection and administrator/root compromise remain outside the trust boundary. Never send the secret in TCP or log proofs, secrets, or raw bearer tokens.

Process authentication does not make arbitrary transfer IDs a public authorization mechanism. Node must validate the transfer/file row and lifecycle state, then issue engine commands only for server-generated UUIDs stored in that row. The engine binds each session to exact IDs and immutable metadata and rejects conflicting reuse. A per-transfer capability is optional defense in depth, not a substitute for Node authorization.

### 3.3 Protocol compatibility and proposed extensions

Do not modify the wire protocol in Phase 4.6A. Add authentication and new operations only in a later reviewed phase. Since v1 has no authentication opcodes and its operations are unauthenticated, the integrated engine should use protocol version 2 and **fail closed**: no unauthenticated-v1 fallback in service mode. Keep the 14-byte framing, Big Endian fields, bounded payloads, and request IDs where practical.

Needed v2 operations (proposed, not existing):

- `AUTH_INIT`, `AUTH_CHALLENGE`, `AUTH_PROOF`, `AUTH_OK`.
- `QUERY_TRANSFER` returning state, immutable metadata, committed-chunk count/bitmap or bounded ranges, and verified digest when finalized. Current protocol has no status query.
- `EXPORT_FINALIZED` streaming a finalized artifact in bounded data frames, followed by byte count and SHA-256. Current protocol has no file export operation.
- `RELEASE_FINALIZED` deleting engine staging/checkpoint only after Node's READY commit; it must be idempotent. Current ABORT cannot release FINALIZED files.
- Finalization/status metadata returning verified size and whole-file digest. Current `FinalizeTransferAck` only reports finalized/missing-chunk information.

Node initially allows one outstanding request per authenticated connection. Request IDs correlate responses; they are not durable idempotency. Define duplicates by operation: exact BEGIN metadata returns existing state; a same-index/offset/length/digest chunk verifies staged bytes then ACKs; conflicting metadata fails; FINALIZE succeeds again after completion; ABORT and RELEASE are safe to retry. QUERY_TRANSFER resolves ambiguous timeouts. Export uses bounded frames and Node writes each before reading the next, so TCP backpressure bounds memory. Never buffer a whole file in Node.

### 3.4 Exclusive engine storage-root ownership

Every engine process must obtain an exclusive OS lock associated with the canonical storage root **before checkpoint recovery, staging inventory, cleanup, or listener startup**. This process lock is separate from the PostgreSQL cleanup advisory lock.

- Validate the configured root against symlink/reparse redirection and canonicalize it. If new, create the protected root first; do not inspect or modify staging/checkpoint contents before acquiring the lock.
- Use one stable lock file inside the root, such as `.relay-engine.lock`, opened without following links and with engine-only access. Acquire a nonblocking exclusive OS file lock (`LockFileEx` on Windows; `flock(LOCK_EX | LOCK_NB)` or an equivalent supported primitive on POSIX). Validate file type, owner/ACL, and link/reparse-point safety.
- If another engine owns the lock, or validation/acquisition fails, startup exits with a clear storage-root-in-use error. It must not recover checkpoints, run cleanup, bind its listener, or switch roots. Node reports engine readiness unavailable.
- Hold the lock while the process can recover or mutate the root. On graceful shutdown, stop accepting requests, finish/cancel active operations, flush/close storage handles, then release the OS lock. On process crash, the kernel releases it when the handle closes.
- Keep the lock file after unlocking. Unlinking it can split ownership across two inodes when another process already has it open. Every engine startup path honors the same lock; Node's child supervisor helps but is not the cross-process correctness mechanism.

This allows only one cooperating engine process to recover or modify a root. Root permissions remain necessary because POSIX locks are advisory. Test two engine processes against the same root and prove the second fails before recovery/listener binding; a second distinct root should remain usable.

## 4. Transfer lifecycle and reconciliation

### 4.1 State flow

```mermaid
stateDiagram-v2
  [*] --> UPLOADING: Node commits DB intent
  UPLOADING --> UPLOADING: engine BEGIN / CHUNK ACKs
  UPLOADING --> VERIFYING: all chunks accepted
  VERIFYING --> VERIFYING: engine FINALIZE + verified export to app temp
  VERIFYING --> READY: app file verified and atomically published; DB commit
  UPLOADING --> FAILED: cancel / timeout / unrecoverable mismatch
  VERIFYING --> FAILED: integrity or publication failure
  READY --> READY: engine RELEASE retry may remain pending
  READY --> [*]: expiry denies downloads; delete app file, release engine file, then delete DB row
  FAILED --> FAILED: cleanup retries in either storage root
```

DB state remains product-visible; engine state remains transfer-work state. A new upload reserves/generates transfer ID, file ID, app storage key, and management capability before streaming. DB intent commits before engine BEGIN. Retries use the same IDs and metadata. Never accept browser-chosen engine paths.

### 4.2 Database/filesystem crash windows

| Crash point | Durable state that may exist | Proposed recovery |
|---|---|---|
| 1. DB record created, before engine BEGIN | DB UPLOADING intent; no engine checkpoint | Reconciler queries engine. If absent, retry BEGIN for a live request or mark FAILED after incomplete-upload timeout. Nothing is READY. |
| 2. Engine BEGIN succeeds, backend fails before later progress | DB UPLOADING; engine CREATED checkpoint and stage | DB row identifies IDs. Query engine; retry same BEGIN or resume accepted state. If DB row is terminal/expired, ABORT and wait for engine cleanup. |
| 3. Chunk bytes written, before ACK | Bytes may be durable; receipt may not be committed | Recovery trusts only checkpointed receipts and revalidates bytes. Node retries the chunk; an unreceipted range is overwritten. |
| 4. Checkpoint committed, ACK lost | Engine has accepted receipt; Node may not know | Retry same chunk identity/digest. Engine verifies staged range and returns idempotent ACK. QUERY_TRANSFER resolves repeated ambiguity. |
| 5. Engine FINALIZE succeeds, before Node updates PostgreSQL | DB UPLOADING or VERIFYING; engine FINALIZED | Query engine, repeat finalization safely, export if needed, verify size/hash, publish and commit READY. |
| 6. App file published, before READY transaction commits | DB VERIFYING; app final exists; engine FINALIZED | Validate app file against finalized size/hash and commit READY. If invalid/missing, repair only through Node storage. Never serve while not READY. |
| 7. Cleanup in progress | Expired READY or FAILED/incomplete row; artifacts may remain | Expired READY immediately denies downloads. Node deletes app artifact, requests RELEASE_FINALIZED, and deletes DB row only after both storage operations are confirmed. Keep the row and identifiers on failure. Incomplete/failed transfers become terminal, then engine ABORT and Node cleanup are retried. |
| 8. Engine unavailable | DB UPLOADING/VERIFYING intents; READY app files may remain | Engine uploads return controlled 503, without silent Node-storage fallback. Existing READY downloads, shares, and revocations continue if DB/app storage work. Reconcile after engine recovery. |

There is no transaction spanning PostgreSQL and either filesystem. Use durable DB intent, engine checkpoints, idempotent operations, READY-last publication, and startup/periodic reconciliation. Do not promise exactly-once delivery or atomic cross-resource commits.

### 4.3 File ownership and publication

Use two non-overlapping roots:

1. **Engine root:** C++ is sole writer/deleter of `staging/` and `checkpoints/`. Node never truncates, renames, or unlinks these paths.
2. **Application root:** Node `LocalStorageAdapter` is sole writer/deleter of its `tmp/` and `final/` files. Engine never writes here.

After FINALIZE, Node requests authenticated export of the immutable file. The engine holds a per-session export lease/handle so cleanup cannot delete it mid-export. Node writes a unique private temp file in its own root, computes size and SHA-256 while streaming, compares both to engine metadata and any client-declared digest, flushes the file, then renames to `final/<storageKey>` on the same filesystem. Sync the containing directory where supported. On Windows use equivalent flush/write-through behavior and document filesystem limits; do not claim unproven power-loss durability.

Only after the app final exists and is verified does one PostgreSQL transaction set file COMPLETED and transfer READY/expiry (`markCompleted()` already updates these together). READY is the only state eligible for share lookup/download. The export is never exposed to the browser. After READY commits, Node requests RELEASE_FINALIZED. If release fails, app file remains safe and available while unexpired; retain the READY row and engine IDs for retry. At expiry, keep the row until app deletion and engine release both confirm.

No cross-filesystem rename is used. If export is interrupted, the app temp artifact is not downloadable and can be retried or aged out by Node cleanup.

## 5. Public upload, download, and compatibility

### 5.1 Upload flow proposal

The current `POST /api/transfers/upload` contract is one multipart request with a final response containing transfer/file IDs, metadata, digest, expiry, and management token. Replacing it immediately with multi-request resumable upload would break existing clients.

Recommended migration:

- Keep `/api/transfers/upload` and its response shape on current Node storage while the engine bridge is developed and tested.
- Add a versioned/feature-flagged chunk API for engine uploads: initiation with file size and chunk geometry; chunk PUT with index/offset/length/digest; finalize; cancel; status/resume. The browser never connects to engine TCP.
- At a later approved cutover, either keep both APIs or adapt the existing multipart route over the engine. Never dual-write one upload to Node and C++ storage.

Initiation is needed because the current multipart stream does not provide `TransferService` a trusted file size before bytes are consumed, while C++ BEGIN requires file size, chunk size, and total chunks. Validate initiation against Node policy and engine limits before DB insert or engine allocation; verify actual bytes received against client declarations.

The browser sends chunks to Node. Node validates capability and DB state, bounds concurrency, buffers at most one engine chunk per active request, checks digest, and forwards frames. Start sequentially: parallel requests cannot be promised while the C++ server serves one client at a time. Later parallelism requires bounded engine workers/connections and a bounded Node queue. Progress comes from ACKed chunks, not bytes only sent by the browser. Retries reuse transfer/file/chunk identity. Cancellation records intent then sends ABORT; cleanup retries until both metadata and engine artifacts are terminal.

Resume after refresh needs an explicit client capability lifecycle. Today management token is returned only after upload succeeds and held in React state; the DB stores its hash. A resumable API cannot use UUID alone. Decide whether initiation returns the management capability early, issues a separate upload capability, or establishes an HttpOnly session. Store hashes server-side; avoid localStorage.

### 5.2 Download and sharing preservation

Keep public downloads in Node and application storage. Preserve current share query checks, token hashing, revocation, expiry, content-disposition sanitization, no-store/security headers, ETag, HEAD, and HTTP range behavior. C++ never authorizes a public share or serves public downloads. READY is written only after the app file is present and verified, so existing share code need not know engine paths.

Do not delete or weaken existing tests. Add engine-backed API tests beside them; keep the Node-only path until the engine path is verified and deliberately enabled.

## 6. Error handling, limits, and failure isolation

### 6.1 Errors and health

The Node-engine adapter sets connect, authentication, whole-operation, and idle deadlines. Map engine unavailable/overloaded to controlled 503 with retry guidance; invalid metadata to 400/422; quota exhaustion to 413/429/507; digest mismatch to 422; preserve existing management errors. Do not expose OS details or authentication internals. Logs may include transfer ID/error category, never tokens, HMAC material, file contents, or secrets.

After a timeout following a write, treat the result as ambiguous. Reconnect, mutually authenticate, query engine status, then retry an idempotent operation. Do not allocate a new transfer ID after an ambiguous chunk/finalize result.

Extend health with backend, database, and engine checks. Readiness for engine-backed upload requires DB and authenticated engine connectivity; liveness reports Node independently. Current `/health` checks server/database only and returns 503 when DB is down. Expose no paths or credentials.

### 6.2 Coordinated resource policy

| Resource | Current observed value | Integration rule |
|---|---|---|
| HTTP upload | `MAX_UPLOAD_BYTES` defaults to 100 MiB; UI also caps 100 MiB | Node is policy authority; engine max must cover accepted Node max. Reject before engine BEGIN. |
| Chunk/frame | Engine chunk 512 KiB; payload 1 MiB; frame 8 MiB | One bounded chunk/request initially; include protocol overhead in payload limits. |
| Engine staging | 10 GiB per file/aggregate; 8 active sessions; 4,096 retained files; max 1,000,000 chunks | Node admission and engine checks both apply. `worker_threads=4` is not current concurrency; server is sequential. |
| Timeouts | Backend request 15 min; upload timeout default 15 min; incomplete timeout default 24 h and must exceed upload timeout; engine connect 3 s, frame I/O 5 s, inactivity 24 h | Configure compatible values. Engine inactivity must not expire earlier than the documented Node resume/cleanup policy. |
| Cleanup | Node worker every 5 min; PostgreSQL advisory lock across backend instances | Node handles DB/app artifacts; engine handles its stage/checkpoint. Reconciler uses ABORT/RELEASE, never direct Node unlink of engine files. |
| Memory/queue | Engine payload 1 MiB; current server one client at a time | Bound Node chunk buffers and pending RPCs. Reject excess work rather than grow an unbounded queue. |
| Database | Node `pg` pool max 10 | Keep engine RPC outside DB transactions; transactions cover short state changes, not network/file streams. |

The backend has a global byte cap but no account/guest quota implementation; define those policies in Node.

**Initial single-client admission model:** `TcpServer::run()` accepts one socket and calls `serve_client()` synchronously until disconnect or shutdown. That is one active engine connection total, not merely one request; other sockets wait in the OS listen backlog, which is not an application queue. Node must enforce admission before opening/holding the engine connection: initially allow one active upload/RPC stream and a small FIFO queue (proposed cap: 4 waiting uploads, subject to load tests), bounded by both job count and total queued bytes. Do not read or buffer queued request bodies. If full, return controlled 503 with `Retry-After` and stop/drain the request safely. The engine applies the proposed 2-second deadline to unauthenticated sockets and a process-wide failed-auth rate limit. More concurrency requires bounded engine connection/worker handling and a bounded Node queue; it is not available today.

### 6.3 Cleanup coordination

The current Node advisory lock protects only Node cleanup; it does not coordinate with engine cleanup or export. Extend cleanup with explicit engine operations:

- For expired READY transfers, use this durable order: (a) expiry immediately prevents downloads through the existing DB predicate; (b) Node deletes the app final; (c) Node requests engine RELEASE_FINALIZED; (d) Node deletes the PostgreSQL row only after both storage cleanup operations are confirmed. If either operation fails, retain the expired row with transfer ID, file ID, and storage key for retry.
- Deleting a missing app artifact is success after validating the storage key and confirming absence. RELEASE_FINALIZED is idempotent: an already-released/absent session is success only when authenticated IDs are valid and the engine can establish that no artifact remains. Storage errors or ambiguous state are failures, not absence. Retain the DB row on every unconfirmed result.
- Repeated cleanup is safe: app deletion and engine release are idempotent; conditional DB DELETE occurs last. If the process stops after either storage deletion, the retained row drives retry. If DB DELETE committed but its response was lost, both storage owners had already confirmed deletion. Restart retains the identifiers until completion.
- For stale UPLOADING/VERIFYING or FAILED transfers, mark terminal/claim cleanup, request engine ABORT, delete Node artifacts, and retain cleanup metadata until required deletions are confirmed. Never sweep engine root from Node.
- During export, an engine lease prevents deletion. DB remains VERIFYING and is not downloadable. Release the lease after copy completion/cancellation.
- Across backend instances, keep PostgreSQL advisory locking/row claims. It does not make the engine filesystem multi-host safe.

## 7. Development and deployment

### 7.1 Windows local development (proposed)

No Docker/WSL is required. Backend and frontend use separate PowerShell terminals; integrated Node additionally starts the engine child process.

1. Build with installed MSYS2 UCRT64 GCC, CMake, Ninja, and OpenSSL development files. Configure `RELAY_ENGINE_EXECUTABLE` and a dedicated `RELAY_ENGINE_STORAGE_ROOT` distinct from backend `STORAGE_ROOT`. Engine acquires its root lock before recovery; lock conflict fails startup.
2. Node generates a fresh in-memory secret, spawns authenticated service mode with stdin/stdout/stderr pipes, writes the secret once to stdin, then closes it. Capture logs separately; never put credentials in args/logs.
3. Node waits for a bounded mutually authenticated readiness check before enabling engine uploads. Startup, root-lock, or proof failure yields 503 for engine uploads. Keep the Node upload route only if explicitly configured as compatibility path.
4. On shutdown, stop HTTP admission, drain uploads within a deadline, stop cleanup, send authenticated engine shutdown, wait for exit, then close PostgreSQL. On deadline, terminate the child and rely on checkpoint recovery. Do not use current unauthenticated SHUTDOWN for integration.
5. If child exits, mark engine readiness down, fail new requests quickly, and restart with bounded backoff. Rotate secret, reacquire root lock, mutually authenticate, reconcile, then restore readiness. Multiple backend instances may try to spawn children, but the storage-root lock forces all but one to fail before recovery/mutation.

Current `server.ts` does none of this. Current `--server` starts an unauthenticated loopback listener and recovers before listening.

### 7.2 Later Linux deployment (not verified)

Build natively and verify in CI before claiming Linux support. Use a dedicated engine service account/private root. Node and engine may run under systemd (or another simple supervisor) with restart policy, separate logs, and loopback-only networking. Node waits for mutual auth before upload readiness. Keep TCP initially; if switching to UDS, enforce socket permissions/peer credentials and retain protocol authentication. No Docker, Redis, or Kubernetes is required.

Neon remains PostgreSQL. Do not share local engine filesystem across hosts. Multi-host support needs a separate storage/ownership design.

## 8. Security considerations

- Browser never connects to engine. Only Node forwards validated requests.
- Loopback is not authentication. Protocol v2 is mandatory before backend calls; reject v1 in service mode.
- Node verifies server proof before trusting TCP peer; engine verifies Node's domain-separated client proof. TCP connect/PING alone is not engine identity.
- Every engine process must acquire canonical storage-root OS lock before recovery/mutation. Fail closed if unavailable; hold through shutdown and keep lock file after release.
- Node owns management/share capability, expiry, and quota decisions. Engine gets no public token or Neon credentials.
- Never pass secret in command-line args, store in PostgreSQL, return through HTTP, or log. Rotate every engine process launch.
- Validate IDs, sizes, chunk geometry/overflow, digest syntax, state, and per-session binding at both trust boundaries. Derive paths only from validated UUIDs.
- Node never writes engine staging; engine never writes app storage. Export is read-only from engine and writes only to Node's private root.
- Compare exported size/hash with engine metadata and Node's own streaming digest before READY. SHA-256 is integrity, not malware scanning.
- Use TLS for public HTTP. Internal HMAC is not encryption. Local admin/root and Node compromise are trusted.
- Bound auth failures, deadlines, memory, concurrent uploads/exports, retries, and queues.
- Do not claim full power-loss durability; Phase 4.5 documents limits and DB/filesystem commits cannot be atomic together.

## 9. Testing strategy

Keep tests divided by boundary and preserve current backend/engine suites.

| Category | Required coverage |
|---|---|
| Unit | Both HMAC directions; fake server and wrong client proof; nonce freshness/replay; incomplete/out-of-order handshake; constant-time comparison; v2 framing; state binding; error mapping; chunk geometry. |
| Engine protocol | Node client to real engine; mutual-auth PING; no-auth/v1/wrong-secret rejection; auth deadline and failure limiting; timeout/disconnect; duplicate IDs; BEGIN/CHUNK/FINALIZE/ABORT/QUERY/EXPORT/RELEASE; backpressure. |
| Backend API | Existing `/upload` contract on compatibility path; new initiation/chunk/finalize/cancel/status capability checks; unauthorized IDs; admission cap; engine-down 503. |
| Fault injection | Lost ACKs; Node killed after BEGIN; engine killed after sync/checkpoint; partial export; disk/permission error; DB transaction and rename failure; failed RELEASE; repeated cleanup; expiry/revocation during cleanup. |
| Recovery | DB UPLOADING without engine session; engine session with terminal DB row; engine FINALIZED with DB VERIFYING; app final before READY; READY with engine staging; expired READY failure after app deletion or engine release; repeated reconciliation. |
| Process/storage ownership | Two engines racing for same canonical root; loser fails before recovery/listen; lock releases after crash; graceful release after handles close; lock file remains; separate roots work. |
| End-to-end | Browser through Node; link create/list/revoke; anonymous info/download; HEAD/ranges; expired/revoked denial; headers; no secret leakage; existing migration/API compatibility. |
| Benchmark (later) | Same host/files/storage/concurrency for Node-only vs Node+engine; throughput, CPU, RSS, sync latency, retries, recovery, and correctness. No claims before data. |

Use deterministic fault hooks/process termination points, not arbitrary sleeps. Assert secrets never appear in logs or HTTP responses.

## 10. Implementation roadmap

| Milestone | Scope and outcome | Verification gate |
|---|---|---|
| **4.6B — Authenticated process lifecycle** | Startup secret via stdin; mutual v2 challenge-response; exclusive root lock; authenticated PING/SHUTDOWN; Node child supervisor and deadlines. No upload changes. | Both proof directions/replays/fake listener; wrong/no secret rejected; Windows lock/start/stop/restart tests; secret absent from args/logs. |
| **4.6C — Node client/status protocol** | TCP client, frame serialization, deadlines, errors, correlation, QUERY_TRANSFER, idempotency. | Protocol parity; lost response/duplicate tests; real child process; bounded failure response. |
| **4.6D — Chunk orchestration** | Initiation/status/chunk/finalize/cancel APIs, DB intent, sequential Node-to-engine requests; preserve `/upload`. | DB/API transitions, hashes/offsets, retries/resume, no browser-to-engine access, existing upload suite unchanged. |
| **4.6E — Finalize/export/publication** | Authenticated metadata/export/release; Node copies to app temp, hashes, syncs, renames, then commits READY. | Partial export, hash/size mismatch, rename/DB failure, no premature READY; range/share tests use app final. |
| **4.6F — Recovery/cleanup** | Reconcile PostgreSQL and both roots; retry abort/release; retain expired READY rows until app deletion and engine release confirm. | Kill processes at each crash point; repeat cleanup; advisory lock; failed cleanup retains IDs; no stale downloads/quota loss. |
| **4.6G — Bounded concurrency/resume** | Bounded engine connections/workers and Node queue; then limited parallel chunks and browser resume. | Memory/load ceilings, concurrent chunk integrity, overload response, refresh/retry/cancel E2E. |
| **4.6H — Full regression/benchmark** | Windows Debug/Release and supported Linux CI; correctness-first Node comparison. | Full tests; platform limits documented; measurements only, no assumed improvement. |

Keep milestones independently reviewable. Do not combine authentication, API migration, publication, and cleanup into one change.

## 11. Assumptions and unresolved decisions

### Assumptions

- Checked-in source is authority for implemented behavior; `SYSTEM_DESIGN.md` contains older aspirational Docker/UDS and engine descriptions, not implementation evidence.
- Node application storage and share/download handlers remain the product serving path.
- Backend and engine are same-host; engine filesystem is not shared across hosts.
- Phase 4.5 Windows Debug/Release verification is accepted as project history; Linux is unverified.
- Current unauthenticated engine protocol is unsuitable for Node requests.

### Decisions before Phase 4.6B

1. **Public upload API:** Keep multipart `/upload` as Node-only compatibility, or cut it over after the new chunk API is stable?
2. **Resume credential:** Return management capability at initiation, issue a separate upload capability, or use a cookie session? UUID alone cannot authorize resume.
3. **Initial admission:** Accept one active engine connection/upload plus a Node FIFO queue of at most 4 waiting uploads and a byte cap, or require multi-client engine support first? The 4-job cap requires load-test approval.
4. **Publication durability:** Approve Node-owned export/copy into app root with file/directory synchronization; define filesystem-specific limits.
5. **Incomplete-upload policy:** Coordinate resume window, cleanup interval, Node incomplete timeout, engine inactivity timeout, and browser retry. Current Node/engine defaults are both 24 hours.
6. **Quota policy:** Define guest/registered identity and quotas; none were found in current backend source.
7. **Supervisor:** Node child on Windows and systemd later, or one supervisor everywhere? In all cases OS root lock is mandatory.
8. **Replay-cache lifecycle:** Approve bounded per-process nonce cache and controlled restart/secret rotation when full; do not evict entries within an epoch.

## 12. Source files inspected

Implemented-behavior statements above were traced to:

- Backend routes/bootstrap: `backend/src/app.ts`, `backend/src/server.ts`, `backend/src/modules/transfers/transfer.routes.ts`, `backend/src/modules/transfers/transfer.controller.ts`.
- Upload/storage: `backend/src/modules/transfers/transfer.service.ts`, `backend/src/modules/transfers/transfer.repository.ts`, `backend/src/storage/storage.interface.ts`, `backend/src/storage/local-storage.adapter.ts`.
- Share/download: `backend/src/modules/transfers/share-link.routes.ts`, `share-link.controller.ts`, `share-link.service.ts`, `share-link.repository.ts`, `download.controller.ts`, `download-range.ts`, `token.ts` under `backend/src/modules/transfers/`.
- Cleanup/health/config: `backend/src/modules/cleanup/cleanup.worker.ts`, `cleanup.repository.ts`, `backend/src/routes/health.routes.ts`, `backend/src/config/env.ts`, `backend/src/config/database.ts`.
- Schema: `database/migrations/003_create_transfers.sql`, `004_create_share_links.sql`.
- Frontend: `frontend/src/services/transferService.ts`, `frontend/src/components/UploadPanel.tsx`.
- Engine: `relay-engine/include/relay/transport/frame.hpp`, `relay-engine/src/transport/frame.cpp`, `relay-engine/src/transport/tcp_server.cpp`, `relay-engine/include/relay/transfer/protocol.hpp`, `relay-engine/src/transfer/protocol.cpp`, `relay-engine/src/transfer/session.cpp`, `relay-engine/src/transfer/checkpoint.cpp`, `relay-engine/src/storage/local_storage.cpp`, `relay-engine/src/engine/config.cpp`, `relay-engine/README.md`.
- Architecture context: `docs/SYSTEM_DESIGN.md`, `docs/CPP_ENGINE_AUDIT.md`.

No source, migration, test, frontend, or configuration files were changed in Phase 4.6A. The C++ engine remains unintegrated pending review and approval.
