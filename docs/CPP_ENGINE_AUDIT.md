# Relay C++ Transfer Engine Audit and Reuse Plan

**Status:** Original code audit and architecture proposal, updated through Phase 4.4.1. The original C++ programs remain standalone Computer Networks prototypes. The separate `relay-engine` now has a TCP protocol, staging storage, retry range verification, abort/expiry cleanup, and SHA-256 verification, but it is not integrated with the product upload/download path. Checkpointing, crash recovery, and Node.js integration remain planned.

This document records the source audit of `Part1/`, `Part2_Case1/`, `Part2_Case2/`, and `Part2_Case2_Enhanced/`, and proposes how their useful networking ideas can support Relay. It complements [SYSTEM_DESIGN.md](SYSTEM_DESIGN.md); that document remains the broader architecture and product design.

## 1. Relay context and ownership boundary

Relay currently has a React + TypeScript frontend, a Node.js + TypeScript + Express backend, Neon PostgreSQL, and local filesystem storage. The product upload/download path remains in Node.js. It includes SHA-256 verification, share links, anonymous downloads, HTTP Range downloads, expiry/revocation, automatic cleanup, and recovery coordination. The separate C++ engine is still not connected to that path.

The proposed boundary preserves Node.js as the product and policy layer:

- **Node.js owns** public APIs, authentication and authorization, request validation, quotas, transfer and share metadata, PostgreSQL transactions, expiry and revocation policy, download policy, and coordination with cleanup.
- **C++ `relay-engine` would own** upload chunk ingestion, chunk verification, safe positioned writes to staging storage, bounded native work, durable chunk checkpoints, whole-file verification, and engine-side restart recovery.
- **Filesystem ownership must be explicit.** During an engine-managed upload, C++ is the only writer of that staging file. Node.js must not independently write the same file. Node may coordinate metadata and read finalized files for the existing download path. Cleanup must coordinate with the engine before deleting active staging data.

The design is a dedicated local component, not a new public API service. PostgreSQL remains the source of product metadata. The engine must expose status and reconciliation operations so Node can recover from partial failures between engine durability and database transactions.

## 2. The four original implementations

All four projects are C++17 command-line TCP client/server programs for **server-to-client topic downloads**. They use POSIX IPv4 sockets and filesystem APIs. The shared `common.hpp` helpers include `send_all()` and `recv_exact()` loops, handling partial socket writes/reads and `EINTR`; `send_line()` sends newline-delimited control text; `recv_line()` reads a control line one byte at a time; and `safe_name()` rejects empty names, `.`/`..`, and slash or backslash separators. File names and binary payloads use explicit lengths, so binary content is not parsed as a line.

The transfer buffer is 64 KiB. These are useful foundations, but `recv_line()` has no deadline, the socket helpers are blocking, and the POSIX headers (`arpa/inet.h`, `sys/socket.h`, `unistd.h`, etc.) do not form a native Windows implementation.

### Part1

`Part1/server.cpp` serves the regular files in a requested topic directory. Its `main()` supports sequential client handling and a multithreaded mode; the latter uses a detached thread per client. The client requests a topic, receives a file count, sends `START`, and receives each file as metadata, name bytes, and file data. `Part1/client.cpp` writes the received files under the output topic directory.

Part1 has no session, resume, checkpoint, ACK, or injected disconnect behavior. It demonstrates basic TCP framing and a single-threaded versus thread-per-client comparison, not a production transfer service.

### Part2_Case1

`Part2_Case1/server.cpp::serve_client()` accepts `GET <topic>`, streams the topic’s files, and uses `should_fail()` to probabilistically close a connection after sending a data chunk. The client’s `run_client()` retries the topic request. If an attempt disconnects mid-transfer, it removes the partial output directory and starts over; progress is not resumed. Retry count and delay are configurable through environment variables, and delay increases linearly up to a one-second cap.

The server uses a detached thread per connection. This part demonstrates injected network failure and restart-from-zero behavior, not checkpoint recovery.

### Part2_Case2

`Part2_Case2/server.cpp::serve_client()` creates an in-memory `ServerSession` identified by a generated session ID. The client’s `load_checkpoint()` and `save_checkpoint()` persist the session ID, current file, file size, and last acknowledged offset to a local text checkpoint. Saving uses a temporary file followed by rename.

During transfer, the client writes data, calls `flush()`, and periodically sends `CHECKPOINT <session> <file> <offset>`. The server checks the session, file, and offset against its current stream position and session state, records the offset in memory, then returns `ACK`. The client advances its local checkpoint after receiving a matching ACK. On reconnect, it sends `RESUME` with the session and last saved offset. The server skips files it marked complete and resumes the current file at the requested offset. `should_fail()` can terminate a connection after data chunks to exercise retry/resume behavior.

The ACK validates protocol progress, but it is **not a durable server commit**: the session map is volatile, the received file is a client-side output, and `flush()` does not guarantee persistence across power loss. If the server restarts, its session is gone; the client handles `BAD_SESSION` by establishing a new session rather than recovering server state. This design is a useful protocol exercise but is not Relay’s persistent checkpoint system.

### Part2_Case2_Enhanced

`Part2_Case2_Enhanced/client.cpp::main()` starts one `run_partition_worker()` thread and TCP connection for each configured partition (1–32, default 3). The server’s `serve_client()` sorts the topic file list and assigns whole files by `sorted_index % parts == part`. Each partition has its own session and client checkpoint. It uses the same `CHECKPOINT` / `ACK` / `RESUME` flow as Case 2. The enhanced version also accepts a legacy-compatible GET/RESUME header form.

This is **whole-file partitioning**, not chunk-level parallelism. A file is assigned to one partition and transmitted on one connection. The file’s byte ranges are not split among workers. Therefore, adding more partitions can distribute many files, but one large file still uses one connection, and uneven file sizes can produce uneven workloads. Changes to the sorted file set can also change which partition owns a file.

### Threading, synchronization, retry, and fault injection across the later parts

Case 2 and Enhanced protect their in-memory session maps with a mutex; random-number generation and log output also use mutexes. Those locks protect process-local data structures only. The servers still create detached threads per accepted connection, with no bounded worker pool or admission queue. The enhanced client creates a fixed set of partition threads. Retry loops reconnect after failures with a fixed short sleep and configured attempt limits; they are not a durable, globally idempotent job queue.

Fault injection is server-side and probabilistic. It closes the connection after a sent chunk, with checkpoint frequency configurable and reduced in some high-failure settings. This is valuable for demonstrating reconnect logic. It does not simulate torn disk writes, process crashes at durable commit boundaries, disk-full errors, or recovery after a server restart.

## 3. Reuse decisions

“Direct reuse” means a concept can carry over substantially unchanged after ordinary testing and encapsulation. It does not mean copying the old application wholesale into the Relay backend.

| Existing implementation | Relay requirement | Reuse decision | Required changes |
|---|---|---|---|
| `send_all()` / `recv_exact()` loops and explicit binary lengths in the `common.hpp` files | Correct partial TCP I/O handling | **Reuse with modifications** | Place in a tested transport layer; add deadlines, cancellation, frame limits, and Windows/Linux implementations. |
| Newline headers plus binary payload framing | Internal Node-to-engine messages | **Redesign** | Use bounded, versioned length-prefixed frames with structured fields and stable error codes. |
| 64 KiB bounded transfer buffer | Streaming with bounded memory | **Reuse directly as a starting point** | Retain the bounded-buffer principle; choose actual buffer and chunk sizes from requirements and measurements. |
| Part2_Case1 `should_fail()` and retry exercise | Reliability and fault testing | **Reuse with modifications** | Keep only as a test hook; add deterministic crash points, timeouts, cancellation, and bounded retry/backoff. |
| Case 2 `CHECKPOINT` / `ACK` / `RESUME` exchange | Acknowledged progress and retry | **Reuse with modifications** | ACK only after durable data and journal state; persist authoritative engine state; support duplicate idempotent requests. |
| Session IDs and completed-file tracking | Transfer identity and lifecycle | **Reuse with modifications** | Persist and bound session state, validate ownership, add expiry, and reconcile engine state with PostgreSQL. |
| Enhanced parallel client connections | Concurrent transfer work | **Reuse with modifications** | Retain independent work streams where useful, but schedule chunks inside each file and enforce bounded concurrency. |
| Enhanced `i % parts` whole-file assignment | Chunk-level upload parallelism | **Redesign** | Split files into validated, non-overlapping chunk ranges that can be scheduled independently. |
| `fstream::seekp()` and `flush()` | Concurrent, crash-safe positioned writes | **Do not reuse** | Implement a positioned-write abstraction with chunk locking, range validation, explicit durability ordering, and platform-specific safe file access. |
| Client text checkpoint and server in-memory session map | Persistent checkpoints and process recovery | **Redesign** | Use a versioned durable journal/checkpoint format, replay it after restart, and handle torn records and data/journal ordering. |
| `safe_name()` and path-based directory iteration/open | Storage path containment | **Do not reuse** | Use opaque storage IDs; reject symlinks and traversal with root-relative safe opens and race-resistant operations. User filenames must not select storage paths. |
| Raw file streaming without digest verification | Relay SHA-256 guarantees | **Redesign** | Verify each chunk and the assembled file before marking it ready. |
| Detached thread per accepted connection | Bounded worker execution | **Do not reuse** | Use a bounded pool, queue limits, connection limits, cancellation, and explicit overload behavior. |
| Topic GET CLI, public-facing server, and end-to-end prototype protocol | Relay product API | **Do not reuse** | Node remains the product API and policy layer; add a private engine protocol behind it. |

## 4. Legacy security and reliability limitations

These are findings about the original C++ prototypes. They do not assert that the current Node.js Relay implementation has the same defects.

- **Resume path traversal:** In both `Part2_Case2/server.cpp` and `Part2_Case2_Enhanced/server.cpp`, the `RESUME` branch accepts a topic value without applying `safe_name()` before combining it with the configured root. The resume filename is also combined with the topic directory without equivalent validation. Crafted resume requests can cause path inspection outside the intended topic root.
- **Symlink escape and race:** `regular_files()` accepts entries that report as regular files, then later opens their paths. A symlink can target a file outside the intended directory, and filesystem checks are separated from file opens. Basename validation does not prevent either symlink escape or check/open races.
- **Unauthenticated network listener:** `listen_on()` binds to `INADDR_ANY`; requests have no authentication. This is not an acceptable trust boundary for an internal Relay engine.
- **Volatile server checkpoint authority:** Case 2 session and ACK state is in memory. A process restart loses it. Client-side `flush()` and temp-file rename do not make the server’s data-and-checkpoint sequence durable.
- **No cryptographic integrity check:** None of the four parts verifies chunks or completed files with SHA-256. Correct framing does not detect all corruption or prove content identity.
- **No socket deadlines or bounded server workers:** Blocking clients can retain detached threads and sockets. There is no pool/queue limit, idle timeout, or deliberate overload response.
- **Filesystem mutation assumptions:** File lists and metadata are gathered separately from opening and reading files. Concurrent changes to the source files are not robustly detected or reconciled.

The engine must not adopt these unsafe path-handling, listener, or session-authority patterns.

## 5. Proposed Relay engine architecture

### Proposed functionality (not implemented)

Create a standalone `relay-engine` component with a bounded worker pool and bounded queues. The engine accepts upload work only from the local Node backend. It uses opaque transfer/file IDs under an engine-owned storage root; original user-supplied names remain metadata and are never path components.

For each chunk, Node sends a transfer ID, file ID, chunk index, offset, byte count, expected chunk SHA-256, and a streamed payload. The engine validates identity, bounds, overflow, configured chunk size, and digest. It uses positioned writes and per-chunk or range locks so parallel chunks cannot race. Linux can use `pwrite()` and `fdatasync()`; Windows needs a native positioned-I/O implementation behind the same interface.

The proposed durable commit ordering is:

1. Validate the chunk request and digest.
2. Write the chunk to the engine-owned staging file using positioned I/O.
3. Sync the file data according to the durability contract.
4. Append a versioned, checksummed checkpoint/commit record and sync the journal.
5. Return an ACK only after the durable commit point.

Retries use a stable chunk identity. A duplicate with the same identity and digest returns the prior committed result; a duplicate with conflicting content returns a conflict. On restart, the engine replays valid journal records, discards or quarantines incomplete records safely, and exposes status for Node reconciliation. Finalization verifies every expected chunk and the whole-file SHA-256, syncs and atomically publishes the immutable file, then reports success. Node marks the database record ready after engine confirmation, with explicit reconciliation for a failure between those steps.

The prototype’s per-connection blocking style should not become an unbounded execution model. Use a bounded pool, queue limits, maximum in-flight bytes, backpressure, deadlines, and cancellation. The engine should not implement sharing, authorization policy, public downloads, or expiration policy; those remain Node responsibilities.

### Node-to-engine protocol: authenticated loopback TCP

**Proposal:** use local TCP bound only to `127.0.0.1` for the initial cross-platform development path. Authenticate the connection with a shared secret provisioned through the backend/engine process environment or another protected local mechanism. Never expose that secret in the frontend, logs, or error responses. Loopback binding alone is not authentication.

Use a binary frame with a fixed header containing a magic identifier, protocol version, operation code, request ID, and payload length. Reject unsupported versions, unknown operations, oversized lengths, malformed fields, and invalid state transitions before allocating or writing. Use structured metadata and explicit payload lengths; do not parse untrusted whitespace-delimited command strings.

Initial operations should include `PING`, `INIT_FILE`, `CHUNK_PUT`, `STATUS_QUERY`, `FINALIZE_FILE`, and `ABORT`. Return the same request ID with a stable success response or a structured error code (for example: invalid range, checksum mismatch, conflict, unknown transfer, storage failure, overloaded, or retryable I/O failure). Node retries only operations with defined idempotency semantics.

Set connect, read, write, and idle deadlines. Stream payloads using bounded buffers and do not accumulate whole files in memory. TCP flow control supplies transport backpressure; bounded queues and explicit overload responses supply application backpressure. Start with serialized request/response exchanges per connection; request IDs leave room for later multiplexing without requiring it initially.

The TCP framing and operation semantics are transport-independent, but this audit did not claim that the original POSIX prototypes build natively on Windows. `SYSTEM_DESIGN.md` favors a private Unix domain socket for Linux/container deployment and allows authenticated localhost TCP. Phase 4.2 has since established a separate cross-platform TCP transport interface and built it on native Windows with MSYS2 UCRT64; the original prototype folders remain POSIX-specific and unchanged. The transport implementation is unauthenticated and for loopback demonstration only. TCP and UDS do not change the Node/C++ ownership boundary.

## 6. Nine implementation milestones

All items below are **planned**. Each milestone should have a reviewable deliverable and tests before depending on the next one.

| # | Milestone | Expected outcome | Verification criteria |
|---:|---|---|---|
| 1 | C++ project structure and build system | Standalone `relay-engine` source tree, build configuration, transport and filesystem abstractions; original four directories remain intact. | Configure and compile on the selected supported POSIX/Linux toolchain; enable warnings; record and resolve the Windows development-environment choice before relying on Windows builds. |
| 2 | Basic engine service | Local service with bounded accept/work handling, health/ping operation, configuration validation, and graceful shutdown. | `PING` succeeds; invalid configuration fails clearly; connection and queue limits hold; shutdown drains or cancels active work predictably. |
| 3 | Internal protocol | Versioned, authenticated, framed request/response protocol with request IDs, deadlines, limits, structured errors, and streamed payload support. | Test partial header/body reads, unknown version/opcode, malformed fields, oversized frame, bad authentication, idle/slow client, disconnect, and timeout. |
| 4 | Chunk-level transfer | Engine accepts validated chunks and safely writes independent ranges within a file. | Test same-file parallel chunks, out-of-order chunks, boundaries, integer overflow, overlap, identical duplicate, conflicting duplicate, bad chunk hash, and storage failure. |
| 5 | Persistent checkpoints | Durable commit journal and ACK ordering for chunk data. | Verify ACK occurs only after the defined durability point; test restart with complete records, truncated tail, duplicate retry, and write/journal failures. |
| 6 | Crash recovery | Startup replays engine state and exposes reconciliation data; incomplete files cannot be published. | Inject process termination after each write/sync/journal/rename boundary; restart repeatedly; verify committed chunks, incomplete chunks, and finalization state are safe and consistent. |
| 7 | Node.js integration | Node adapter calls the engine while Node remains owner of API/auth/metadata and C++ remains sole writer of engine staging files. | Integration tests for authorization, retry, status reconciliation, hash mismatch, DB failure after engine commit, finalize, cleanup coordination, and existing upload/download behavior. |
| 8 | Fault testing | Repeatable tests for network, process, and storage failures. | Inject disconnects, duplicate requests, delays, disk-full/permission errors, corrupted payloads, abrupt kills, restarts, and cancellation; verify no unsafe publication or unbounded resource growth. |
| 9 | Performance benchmarking against Node.js | Comparable measurements for Node-only and Node-plus-engine upload paths. | Same hardware, files, storage, chunk sizes, concurrency, and correctness criteria; report throughput, CPU, RSS, disk latency, retry overhead, and recovery time. Make no performance claim without measured results. |

## 7. Build verification and audit limits

At the time of the original source audit, syntax-check attempts for all eight `.cpp` files failed before compilation because the `C:\MinGW\bin\g++.exe` found on `PATH` reported **“Illegal System DLL Relocation.”** A later toolchain inventory found MSYS2 UCRT64 GCC 16.2.0, CMake, and Ninja, which have since been used to build the new `relay-engine` transport on Windows. That does not verify that the original POSIX prototype folders compile with MinGW, nor does it verify the Linux implementation. The original `Part1/Makefile` also references the absent `test_part1.py`.

For the Phase 4.4.1 update, CMake configuration succeeded, but the current MSYS2 GCC C++ frontend (`cc1plus.exe`) failed to launch with Windows status `0xc0000135`; Debug and Release builds and CTest could not verify the changes. Linux remains unverified. No performance benchmark is claimed. Existing CSV measurements describe prototype CLI runs and do not measure the planned Relay web-plus-engine architecture; see the benchmarking caveat in `SYSTEM_DESIGN.md`.

## 8. Explicit status

**Status update through Phase 4.4.1:** The isolated C++20 engine includes loopback TCP transport, the chunk protocol, in-memory session validation, staging writes and positioned reads, per-chunk and whole-file SHA-256, duplicate stored-range verification, explicit abort, inactivity expiry, failed-session cleanup, separate active-session and retained-staging accounting, and a consistent invalid-request limit. Windows storage hardens a dedicated root with a protected per-user DACL, but a parent-directory replacement race remains for same-account processes and administrators. Durable checkpoints, restart recovery/orphan cleanup, final publication, authentication, and Node.js integration are not implemented. The existing product upload/download path remains in Node.js. Authentication and authorization are required before backend requests are allowed. No performance improvement is claimed.
