# Relay Engine — TCP Transport and Chunk Protocol

Phase 4.2 provides a local framed TCP transport. Phase 4.3 adds an application-level chunk protocol and bounded transfer state. Phase 4.4 creates staging files, writes validated chunks at positioned offsets, checks per-chunk SHA-256, and verifies the whole-file SHA-256 during finalization. Phase 4.4.1 adds stored-range verification for duplicate retries, abort/expiry cleanup, and a unified invalid-request limit. Phase 4.5 adds durable transfer checkpoints and startup recovery. This remains a local engine foundation rather than a production-ready service.

The engine does not access PostgreSQL or provide public download APIs; Node owns product APIs, metadata, publication, and shares. The authenticated Node-to-engine transfer path now supports bounded independent uploads and browser resume. The engine still does not parallelize chunks within one transfer, and the original `Part1`, `Part2_Case1`, `Part2_Case2`, and `Part2_Case2_Enhanced` projects are separate and unchanged.

## Architecture

- `SocketRuntime` owns Winsock startup/cleanup on Windows and is a no-op RAII lifetime on Linux.
- `TcpSocket` is a move-only RAII TCP stream. Native `SOCKET` and POSIX descriptor types stay in `src/transport/tcp_socket.cpp`.
- `TcpListener` binds only IPv4 loopback addresses (`127.0.0.0/8`). The default is `127.0.0.1`; public/non-loopback binds are rejected.
- `TcpServer` accepts at most `worker_threads` authenticated client connections (default 4, hard maximum 64). It creates no more than that many connection threads, closes excess connections, and shuts down active sockets and joins workers on stop. `--worker-threads` therefore also controls the connection cap. Authenticated service mode requires protocol-v2 mutual authentication before PING, SHUTDOWN, or transfer operations. Legacy `--server` protocol v1 is only a local demonstration.
- `TcpClient` connects, sends `PING`, checks `PONG` and the request ID, or sends a local `SHUTDOWN` request. When constructed with a process secret, it performs both authentication proofs first.
- Application message serialization lives in `transfer/protocol.*`; `TransferSessionStore` validates transfer geometry, coordinates storage, persists accepted chunk metadata, and dispatches acknowledgements only after durable state updates.
- `LocalStorage` owns staging file handles. POSIX uses directory-relative opens with `O_NOFOLLOW`, `pwrite`, `pread`, `fsync`, and `unlinkat`; Windows uses reparse-point checks and positioned operations serialized around handles. On Windows the storage root, staging directory, and transfer directories receive a protected DACL granting access to the engine process account and SYSTEM. Use a dedicated storage directory; this replaces its DACL. The remaining parent-path race is not eliminated for a hostile process running as the same account or an administrator. Staging paths use validated UUIDs under `<storage-root>/staging/<transfer-id>/<file-id>.part`.
- SHA-256 uses OpenSSL EVP. A chunk is hashed before writing; its receipt is recorded only after the positioned write and file sync succeed. A duplicate retry reads and hashes the stored range before ACK. Digests are normalized case-insensitively. Finalization hashes the complete staged file and compares the optional whole-file digest.
- The store expires inactive uploads, cleans failed sessions, and accepts explicit `ABORT_TRANSFER` (`0x17`) with an `ABORT_TRANSFER_ACK` (`0x18`). A failed removal retains the session record and aggregate byte charge for retry. Finalized files are never removed by expiry cleanup and remain charged to storage accounting. Active-session limits are separate from a 4,096 default cap on retained staging files.
- Checkpoints live under `<storage-root>/checkpoints/<transfer-uuid>_<file-uuid>.ckpt`. They use an explicit Big Endian `RLYC` version 1 format with bounded fields, sorted chunk receipts, and CRC-32 for accidental corruption detection. CRC-32 is not authentication; the private checkpoint directory is part of the trust boundary. No paths or secrets are serialized.
- `encode_frame`, `decode_frame_header`, and `decode_frame` are independent of sockets and can be unit-tested without networking. The header is checked against the configured payload limit before payload allocation.

The protocol-v1 manual demonstration has no authentication; loopback binding does not protect against other local processes. Backend supervision uses service mode, which requires protocol-v2 mutual authentication before accepting operations. This process-level proof is not encryption or per-transfer authorization.

## Authenticated service mode and storage ownership (Phase 4.6B)

`--service` reads exactly one 32-byte startup secret from stdin before opening the listener. Node creates a fresh secret per child launch and does not place it in arguments or environment variables. Protocol v2 uses `AUTH_INIT`, `AUTH_CHALLENGE`, `AUTH_PROOF`, and `AUTH_OK`; HMAC-SHA-256 proofs bind the version, both fresh nonces, and a length-prefixed `relay-loopback-tcp` context. Server, client, and completion proofs use separate labels. Node verifies the server proof before sending its client proof. Unauthenticated sockets have a two-second deadline, and bounded nonce replay caches fail closed when full.

Before checkpoint recovery or listener startup, the engine obtains a nonblocking exclusive lock on `<storage-root>/.relay-engine.lock`. Windows uses `LockFileEx` and a protected ACL for the engine account and SYSTEM. POSIX uses `flock(LOCK_EX | LOCK_NB)` and validates owner-only root and lock permissions. The lock file remains after unlock. A second engine using the same root fails before recovery/listening; separate roots remain independent.

Node process supervision is opt-in (`RELAY_ENGINE_ENABLED=true`) and requires `RELAY_ENGINE_EXECUTABLE` and a dedicated `RELAY_ENGINE_STORAGE_ROOT`, separate from backend `STORAGE_ROOT`. It authenticates readiness, detects child exit, restarts with bounded backoff and a fresh secret, and requests authenticated shutdown with a bounded termination fallback. Public upload behavior remains on the existing Node path in this phase.

For local PowerShell development, build the engine first, then start the backend with these variables (relative paths are resolved from `backend/`):

```powershell
$env:RELAY_ENGINE_ENABLED = 'true'
$env:RELAY_ENGINE_EXECUTABLE = '..\relay-engine\build\relay-engine.exe'
$env:RELAY_ENGINE_STORAGE_ROOT = '..\relay-engine-data'
Set-Location backend
npm run dev
```

The backend's `/health` reports `checks.engine` as `up`, `down`, or `disabled`. `up` means the child reached the listener-ready point and completed mutual authentication plus PING.

## Frame format

The fixed header is 14 bytes. All multibyte fields use Big Endian/network byte order.

| Offset | Field | Size | Value/meaning |
|---:|---|---:|---|
| 0 | Magic | 4 bytes | ASCII `RLY1` |
| 4 | Protocol version | 1 byte | `0x01` legacy demonstration; `0x02` authenticated service |
| 5 | Opcode | 1 byte | `0x01` PING, `0x02` PONG, `0x03` ERROR, `0x04` SHUTDOWN, v2 authentication `0x05`–`0x08`, application opcodes `0x10`–`0x18` below |
| 6 | Request ID | 4 bytes | Unsigned Big Endian ID echoed in the response |
| 10 | Payload length | 4 bytes | Unsigned Big Endian byte count |

The payload follows immediately. The default maximum frame payload is 1 MiB. Incoming frame lengths are validated before frame payload allocation. All multibyte application fields are Big Endian. Strings use a 16-bit byte length followed by UTF-8 bytes; chunk payloads have a 32-bit length followed by exactly that many raw bytes. No application field relies on a terminator or whitespace parsing.

## Transfer and status protocol (Phases 4.3–4.6C)

Existing transport opcodes `0x01`–`0x04` remain unchanged. Transfer opcodes occupy `0x10`–`0x18`; the authenticated status operation uses `0x19`–`0x1A`:

| Opcode | Message | Payload fields (in order) |
|---:|---|---|
| `0x10` | `BEGIN_TRANSFER` | transfer ID string, file ID string, file size u64, chunk size u32, total chunks u64, hash-present u8, optional SHA-256 string |
| `0x11` | `BEGIN_TRANSFER_ACK` | transfer ID, file ID, accepted chunk size u32, total chunks u64, session state u8 |
| `0x12` | `CHUNK_DATA` | transfer ID, file ID, chunk index u64, offset u64, payload length u32, expected SHA-256 string, binary payload |
| `0x13` | `CHUNK_ACK` | transfer ID, file ID, chunk index u64, accepted u8, error code u16 (zero when accepted) |
| `0x14` | `FINALIZE_TRANSFER` | transfer ID, file ID |
| `0x15` | `FINALIZE_TRANSFER_ACK` | transfer ID, file ID, finalized u8, missing chunk count u64 |
| `0x16` | `TRANSFER_ERROR` | error code u16, message string |
| `0x17` | `ABORT_TRANSFER` | transfer ID, file ID |
| `0x18` | `ABORT_TRANSFER_ACK` | transfer ID, file ID, removed u8 |
| `0x19` | `TRANSFER_STATUS_REQUEST` | transfer ID string (exactly 36 ASCII UUID bytes with a u16 Big Endian length prefix) |
| `0x1A` | `TRANSFER_STATUS_RESPONSE` | transfer ID string, state u8, expected file size u64, chunk size u32, total chunks u64, accepted chunks u64, last activity Unix milliseconds u64 |

`TRANSFER_STATUS_REQUEST` and `TRANSFER_STATUS_RESPONSE` are accepted only in authenticated protocol-v2 service mode. A status request contains no file path or filename. The response is exactly 75 bytes: a 2-byte string length, 36 UUID bytes, a 1-byte state, then 8+4+8+8+8 bytes of Big Endian integer fields. State values are `0 NOT_FOUND`, `1 CREATED`, `2 RECEIVING`, `3 READY_TO_FINALIZE`, `4 FINALIZED`, and `5 FAILED`. `NOT_FOUND` echoes the requested UUID and sets all metadata fields to zero. Other states include only validated metadata; no paths, checkpoint names, secrets, or raw internal errors are returned. Unknown UUIDs do not create sessions.

The status lookup is read-only and uses the session state restored from the durable checkpoint or updated after durable writes. It therefore reports process-recoverable state after engine restart; it does not make a stronger OS-crash or power-loss guarantee than the checkpoint subsystem. The accepted-chunk count reflects checkpointed receipts; `FINALIZED` reports all chunks as accepted after whole-file verification, and `FAILED` reports zero because failed-session receipts are discarded. `CREATED` and `RECEIVING` can accept more chunks; `READY_TO_FINALIZE` is complete for chunk ingestion but can still transition through finalization. `FINALIZED` and `FAILED` are terminal transfer states; a failed session can remain visible while durable cleanup retries, then be removed. The activity timestamp is the persisted session timestamp in Unix milliseconds. The current session/checkpoint model has no stable safe failure-reason classification, so the response omits one. A status lookup does not trigger cleanup or change inactivity state.

The Node `EngineProtocolClient` reuses the protocol-v2 mutual-authentication handshake. `EngineSupervisor` keeps one control connection and a fixed pool of upload connections (two by default; configurable from one to three), each with at most one in-flight operation. It rejects excess upload admission immediately; status queries use the control connection. It validates response framing, IDs, payloads, transfer geometry and counters. Failed or malformed connections fail the current request and restart the owned child so checkpoint recovery can restore state. Connection I/O has bounded deadlines.

Node-side error classes include engine unavailable, authentication failed during startup, request timeout, closed connection, protocol error, engine-reported failure, and request in progress. A missing transfer is represented by the typed `NOT_FOUND` status result rather than an engine error. The backend exposes capability-protected resumable upload APIs; the engine protocol and private storage paths are not exposed to browsers.

Transfer and file IDs must be canonical 36-character UUID text. SHA-256 fields must be 64 hexadecimal characters; chunk payload digests are computed and checked before writing and again against stored bytes for duplicate retries. The optional whole-file digest is computed and compared at finalization when supplied. The engine protocol requires positive file size and chunk count. The browser handles zero-byte files through the existing Node-only compatibility upload path. Chunk count must equal `ceil(file_size / chunk_size)`. Chunk indices are zero-based, and offset is `index * chunk_size`; only the last chunk may be shorter.

### State and retry behavior

```text
CREATED -> RECEIVING -> READY_TO_FINALIZE -> FINALIZED (retained)
    \________________ conflict / expiry __> FAILED --cleanup--> removed
ACTIVE --ABORT + successful removal------------------------------> removed
```

Receiving a valid chunk moves the session to `RECEIVING`; accepting all chunks moves it to `READY_TO_FINALIZE`. Finalization with missing chunks returns an acknowledgement with the missing count and leaves the session open. A complete transfer can be finalized once. A duplicate is ACKed only after its payload digest and the staged range digest match the accepted receipt; conflicting metadata or changed staged bytes marks the session `FAILED`. Inactivity expiry and explicit abort mark an active session inactive and remove its staging file before releasing its aggregate storage charge. A removal failure retains the failed session and accounting for retry. Finalized files remain in staging and remain charged; expiry and abort do not delete them. Active-session capacity is released by finalization/failure/abort, while `max-staged-files` separately bounds retained files and their in-memory records.

## Persistent checkpoints and recovery (Phase 4.5)

For a new transfer, the engine persists a `CREATED` checkpoint before creating its derived staging path. For each new chunk, it validates and hashes the request, writes at the positioned offset, flushes the staging file, atomically writes and flushes a temporary checkpoint, replaces the prior checkpoint, and only then returns the chunk ACK. A failed or ambiguous checkpoint write is never ACKed. If the checkpoint replacement committed but the response was lost, restart restores the receipt and a retry verifies the staged bytes before returning an idempotent ACK.

The checkpoint format is explicitly serialized rather than a raw C++ struct: `RLYC` magic, u16 version, UUID metadata, declared size and chunk geometry, state, optional whole-file/finalized digests, creation and activity timestamps, sorted accepted chunk index/offset/length/digest records, and a trailing CRC-32. The parser limits bytes and receipt counts using current engine configuration, validates all geometry/state/hash values, rejects truncation, trailing fields and unsupported versions, and derives all disk paths from validated UUIDs.

Before the TCP listener opens, `TcpServer::start()` runs recovery once. It enumerates checkpoint and staging inventories without following reparse points/symlinks, rejects orphan staging files, loads each bounded checkpoint, checks its identifiers and timestamps, validates staging file type/link count/size, and re-hashes every accepted chunk range. A `READY_TO_FINALIZE` checkpoint with an expected whole-file digest and every `FINALIZED` checkpoint also receive whole-file verification. Only validated receipts are restored and charged against configured file, byte, active-session and receipt limits. Bytes without receipts remain untrusted and are overwritten when retried. A truncated, unsupported, malformed or unsafe checkpoint, an active checkpoint without its staging file, or a storage inventory mismatch fails startup closed. An empty `CREATED` checkpoint without a file (interrupted BEGIN) and a `FAILED` checkpoint left after file deletion are safely removed. `CREATED` files with a partial declared size are resized only when there are no accepted receipts.

Abort, expiry, integrity failure, and failed cleanup persist `FAILED` before removing the staging file; the checkpoint is removed only after file deletion succeeds. A failure retains the checkpoint and its quota reservation for retry. On restart, a `FAILED` checkpoint with no remaining stage file is treated as the deletion-before-checkpoint-removal crash window and its checkpoint is removed. Finalized files and their checkpoints remain in staging and continue to count against retained-file and byte quotas; publication is still out of scope.

If an expired session's `FAILED` checkpoint cannot be persisted, the live session is quarantined in memory immediately. Requests targeting it are rejected, its active slot and staging-byte reservation remain charged, and cleanup retries the checkpoint write. Unrelated sessions can still proceed within their own configured limits. After a process restart, recovery reevaluates the persisted activity timestamp and performs expiry cleanup before opening the TCP listener.

### Durability boundary and limits

- **Process crash:** staged chunk bytes are synchronized before the receipt checkpoint is committed. Recovery verifies the actual bytes before trusting the receipt. This is the primary guarantee provided by this phase.
- **Operating-system crash:** POSIX checkpoint replacement synchronizes the temporary file and containing directory. Windows flushes file handles and uses write-through replacement. Staging directory-entry durability and filesystem/device behavior remain platform-dependent; this phase does not claim complete OS-crash recovery in every filesystem failure mode.
- **Sudden power loss:** no claim of full power-loss durability is made. Hardware caches, filesystem journaling, controller behavior and Windows directory-entry guarantees can still affect recovery. The engine fails closed rather than trusting inconsistent metadata.

No checkpoint is encrypted or keyed. The storage root must remain dedicated and protected by the existing Windows engine-account/SYSTEM DACL or POSIX owner-only directory permissions. On POSIX, newly created roots use mode `0700`; existing roots, staging/checkpoint/transfer directories and recovered sensitive files must be owned by the effective engine UID and have no group/other permission bits. Unsafe pre-existing entries fail closed; the engine does not chmod or take ownership of them. The same-user/admin threat boundary still applies.

### Resource limits

Defaults in `EngineConfig`: maximum file size 2 GiB, aggregate declared staging size 10 GiB, chunk size 512 KiB, 20,480 protocol chunks per transfer, 8 active in-memory sessions, 4,096 retained staging files, 24-hour inactivity timeout, and 1 MiB application/frame payload. The total possible chunk receipt count across active sessions is capped at 262,144. Aggregate byte accounting represents declared file sizes, not guaranteed physical disk reservation. Reaching any active, staged-file, or byte cap rejects new transfers. `--session-inactivity-timeout-ms` and `--max-staged-files` configure lifecycle limits.

### Example message flow

```text
BEGIN_TRANSFER -> BEGIN_TRANSFER_ACK(CREATED)
CHUNK_DATA(0)  -> CHUNK_ACK(accepted)
...            -> ...
CHUNK_DATA(last)-> CHUNK_ACK(accepted), session becomes READY_TO_FINALIZE
FINALIZE_TRANSFER -> FINALIZE_TRANSFER_ACK(finalized)
```

The protocol is exercised over loopback TCP and writes validated chunks into staging files. Chunk SHA-256 is verified before writes, on duplicate reads, and during recovery; the whole-file digest is calculated at finalization and compared when supplied. Chunks within one transfer are uploaded sequentially. Independent transfers may use separate authenticated connections, subject to the C++ connection cap, Node admission cap, engine session limits, and storage quotas.

## Build on Windows with MSYS2 UCRT64

Use the installed UCRT64 toolchain from an MSYS2 UCRT64 shell, or invoke its tools by full path. No package installation is performed by this project. Required tools are GCC 16+, CMake, Ninja, and OpenSSL Crypto development files (OpenSSL 1.1.1 or newer).

The Phase 4.6G Windows Debug and Release configurations have been built with MSYS2 UCRT64 GCC 16.2.0. See `docs/PHASE_4_6G_IMPLEMENTATION.md` for exact verification results. Linux verification is pending.

From the repository root in PowerShell:

```powershell
$env:Path = "C:\msys64\ucrt64\bin;$env:Path"
cmake -S relay-engine -B relay-engine/build -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build relay-engine/build
ctest --test-dir relay-engine/build --output-on-failure
```

For Release, use a separate build directory:

```powershell
cmake -S relay-engine -B relay-engine/build-release -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build relay-engine/build-release
ctest --test-dir relay-engine/build-release --output-on-failure
```

## Run the local demonstration

For the unauthenticated protocol-v1 manual demonstration only, start the server in one terminal. Never use this mode for backend requests. The default bind is `127.0.0.1:5056`.

```powershell
& .\relay-engine\build\relay-engine.exe --server
```

In another terminal, send PING and validate the PONG/request ID:

```powershell
& .\relay-engine\build\relay-engine.exe --client
```

Stop the server cleanly through the local SHUTDOWN demonstration opcode:

```powershell
& .\relay-engine\build\relay-engine.exe --client --shutdown
```

Host, port, and timeouts are configurable. Host must remain in IPv4 loopback (`127.0.0.0/8`). Port `0` requests an available port when starting a server; the selected port is printed for manual client configuration.

```powershell
& .\relay-engine\build\relay-engine.exe --server --host 127.0.0.1 --port 5056 --io-timeout-ms 30000
& .\relay-engine\build\relay-engine.exe --client --host 127.0.0.1 --port 5056 --connection-timeout-ms 3000
```

Other supported configuration arguments are `--worker-threads`, `--max-frame-bytes`, and `--max-payload-bytes`. In authenticated service mode, `worker-threads` caps simultaneous client connections and corresponding connection workers (maximum 64); excess connections are closed. Node configures this to allow one control connection plus its admitted upload connections.

Lifecycle settings can be changed with `--session-inactivity-timeout-ms N` and `--max-staged-files N`. Invalid application requests (including invalid PING and unsupported request opcodes) are counted uniformly; the server closes the connection at `--max-invalid-requests N` (default 8), and a valid request resets that count.

The default staging root is `relay-data` relative to the current working directory. Set it explicitly with `--storage-root C:\RelayData`. Generated staging files are ignored by Git. The engine does not publish files itself: Node exports finalized content to separate application storage, then requests engine release. Until release is confirmed, finalized artifacts remain in engine staging.

## Tests

```powershell
ctest --test-dir relay-engine/build --output-on-failure
```

CTest registers unit tests for framing, application serialization, Big Endian fields, transfer validation/state/idempotency, staging reads/writes/removal, SHA-256, configuration, version, chunk metadata, checkpoint restart/resume, receipt tampering, truncated checkpoints, interrupted checkpoint replacement, lost-ACK recovery, and cleanup recovery. Lifecycle tests cover abort success/removal failure, expiry, failed/finalized sessions, quota retention/release, and cleanup waiting for a chunk write. The loopback integration test uses an OS-selected port and checks PING/PONG, begin/chunk/finalize/abort, malformed application messages, invalid PING and unsupported-opcode limits, counter reset, client disconnect, I/O timeout handling, and graceful shutdown. Tests require no internet access or external test framework.

## Current limitations

- Session/store operations are protected by a store-wide mutex, including storage and checkpoint work. TCP and Node admission limits bound concurrency, but the store lock can serialize transfer work and limit throughput.
- Loopback TCP only; no TLS or remote listener. The legacy protocol-v1 demonstration remains unauthenticated; backend supervision must use protocol-v2 `--service` mode.
- Mutual HMAC authentication is not encryption and does not protect against same-user process inspection, administrator/root access, or a transparent relay causing denial of service.
- Timeout is applied to each complete frame read/write, not as an overall multi-frame session deadline.
- Recovery fails closed for malformed checkpoints, missing active staging files, unexpected staging files, and configured quota overflow. Publication is a Node responsibility; unreleased finalized files remain in engine staging and count against its quotas.
- Windows ACL hardening protects storage from other user identities but does not close the path race against same-account processes or administrators; place the dedicated root beneath a private parent directory. The code does not use undocumented NT handle-relative APIs.
- Browser chunks are sequential within each transfer. The browser must reselect the file after reload; IndexedDB stores only metadata and the scoped capability, never file bytes.
- Zero-byte browser uploads use the existing Node-only compatibility route because the engine protocol requires positive size and chunk count.
- Linux implementation is kept portable in source but has not been verified by a Linux build in this milestone.

## Bounded concurrency and resumable browser uploads (Phase 4.6G)

The backend exposes capability-protected initiate, status, chunk, finalize, and cancel operations under `/api/transfers/upload/engine`. `ENGINE_MAX_CONCURRENT_UPLOADS` defaults to two and is limited to three. Admission is immediate with a retryable overload response; there is no waiting queue. Each admitted upload holds one dedicated authenticated engine connection slot, while the control connection remains available for status. Each chunk is at most 512 KiB and requires a valid `Content-Length`. Same-transfer overlapping chunk operations are rejected.

The browser hashes files incrementally, persists minimal resume metadata in IndexedDB, and uploads chunks sequentially. After refresh, timeout, or an ambiguous ACK, it queries engine status; the browser's saved offset is not authoritative. A selected file is checked against saved size and whole-file SHA-256 before resume. The capability is sent in the Authorization header, never a URL. Cancellation aborts the active browser request and requests engine abort; the browser reports cancellation only after cleanup is confirmed. Finalized and published transfers cannot be canceled through this endpoint. See `docs/PHASE_4_6G_IMPLEMENTATION.md` for the implementation inventory, limits, test results, benchmark observations, and known limits.

## Large-file support (Phase 4.7)

The engine-backed per-file maximum defaults to **2 GiB** (`MAX_ENGINE_UPLOAD_BYTES=2147483648` in the backend and `VITE_MAX_ENGINE_UPLOAD_BYTES=2147483648` in the frontend build environment). The backend setting can lower the ceiling, but cannot exceed the engine's 2 GiB compiled safety bound. Keep the frontend value at or below the backend value. The legacy Node-only multipart path retains its separate **100 MiB** default (`MAX_UPLOAD_BYTES`). Both paths remain independently bounded.

Chunks remain sequential at 512 KiB; 2 GiB requires 4096 chunks. Engine aggregate private staging remains 10 GiB, with the existing eight-session and retained-file limits. A successful engine upload temporarily occupies private staging while Node writes and verifies its separate application-storage copy. Operators therefore need room on both volumes; application storage has no independent aggregate quota in this release. PostgreSQL file sizes are `BIGINT`, while application `Number` conversions are safe for the enforced 2 GiB ceiling. SHA-256/export/download remain streaming and no whole-file browser buffer is introduced.

The configured limit does not by itself certify the full 2 GiB lifecycle. See `docs/PHASE_4_7_LARGE_FILE_SUPPORT.md` for exact tested sizes, run results, storage observations, benchmarks, and limitations. Large real-engine integration runs are opt-in through `RELAY_LARGE_FILE_TEST_SIZES_MIB=512,1024,2048` and require `RELAY_ENGINE_EXECUTABLE`; omitted sizes are not tested.
