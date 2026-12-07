# Relay — Software Requirements Specification (SRS)

**Document Version:** 1.0.0  
**Date:** 2026-12-07  
**Status:** Proposed Baseline (Distinguishing Existing C++ Engine Foundation from Planned Relay Platform)  
**Project Name:** Relay — *Transfer files. Not limitations.*

---

## Table of Contents

1. [Executive Summary](#1-executive-summary)
2. [Project Overview & Product Vision](#2-project-overview--product-vision)
3. [Problem Statement](#3-problem-statement)
4. [Objectives & Scope](#4-objectives--scope)
5. [Target Users, User Types & Use Cases](#5-target-users-user-types--use-cases)
6. [Agreed Product Limits (Proposed MVP Defaults)](#6-agreed-product-limits-proposed-mvp-defaults)
7. [Functional Requirements Specification (FRS)](#7-functional-requirements-specification-frs)
8. [Non-Functional Requirements Specification (NFRS)](#8-non-functional-requirements-specification-nfrs)
9. [Requirements Traceability Matrix](#9-requirements-traceability-matrix)
10. [Assumptions & Constraints](#10-assumptions--constraints)

---

## 1. Executive Summary

**Relay** is a web-based, temporary file-transfer platform powered by a custom C++ transfer engine. Its sole purpose is reliable, secure, temporary movement of large files between individuals—without forcing recipients to create accounts and without becoming a permanent cloud-storage drive.

Relay evolves out of an existing POSIX C++17 TCP socket distribution codebase ([Part1](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part1), [Part2_Case1](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part2_Case1), [Part2_Case2](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part2_Case2), and [Part2_Case2_Enhanced](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part2_Case2_Enhanced)) that already demonstrates multi-threaded TCP serving, probabilistic fault injection, disk-backed checkpoint persistence, byte-offset resume, and multi-connection file partitioning.

This document defines the complete Functional Requirements (`FR-01` to `FR-24`) and Non-Functional Requirements (`NFR-01` to `NFR-09`) for the full Relay platform while strictly separating **what already exists in the C++ repository** from **what is planned for implementation**.

---

## 2. Project Overview & Product Vision

- **Project Name:** Relay
- **Tagline:** *Transfer files. Not limitations.*
- **Product Definition:** A web-based, temporary file-transfer service engineered around a custom C++ transfer engine supporting chunk-based file transfers, parallel chunk processing, pause/resume, checkpoint persistence, automatic retries, fault recovery, SHA-256 integrity verification, and resumable individual or streaming-ZIP downloads.
- **Product Philosophy:**
  - Simplicity for senders and zero-friction access for recipients.
  - Resilience under unstable or lossy network conditions.
  - Efficient handling of large individual files via chunk-level parallelism.
  - Security and privacy by default (cryptographic tokens, optional passwords, automatic expiration).
  - Zero-cost-first architecture (local filesystem initially, abstractable to Cloudflare R2 later).
  - Genuine systems-engineering depth via a custom C++ engine rather than relying solely on generic HTTP multipart uploads.

---

## 3. Problem Statement

Individuals transferring multi-gigabyte files over consumer networks frequently encounter three failure modes:

1. **Fragile browser uploads:** Long HTTP uploads over unstable Wi-Fi or mobile connections often fail midway and force a full restart from byte 0.
2. **Lack of engineering transparency and integrity checks:** Standard web uploaders rarely expose chunk-level progress, retry telemetry, or cryptographic end-to-end verification to users.
3. **Account friction and permanent clutter:** Cloud drives (Google Drive, Dropbox) require storage quota management and manual cleanup, while many sharing tools gate basic controls behind accounts.

Relay addresses these problems by treating file transfer as a **stateful, resumable, integrity-verified pipeline** with automatic 7-day expiration.

---

## 4. Objectives & Scope

### 4.1 In Scope
- Web application (React + TypeScript) for drag-and-drop uploads, live progress/speed telemetry, link configuration, and recipient downloads.
- REST + WebSocket API server (Node.js + TypeScript + Express) managing auth, metadata, link security, rate limiting, and orchestration.
- Redesigned C++ transfer engine supporting **chunk-level parallelism**, checkpointing, retries, and SHA-256 verification.
- PostgreSQL metadata persistence and Redis ephemeral state/queues.
- `StorageService` abstraction starting with `LocalStorage` and future `CloudflareR2Storage` support.
- Automated expiration (default 7 days) and abandoned upload cleanup.

### 4.2 Out of Scope (Explicit Non-Goals)
- Permanent cloud storage, folder syncing, collaborative document editing, or media transcoding.
- Mandatory recipient accounts.
- Unvalidated third-party storage lock-in (Supabase Storage and ImageKit remain optional future evaluations, not core dependencies).

### 4.3 Existing Foundation vs. Planned Relay Platform

| Capability | Existing C++ Repository State | Planned Relay Platform State |
| :--- | :--- | :--- |
| **Transport & Direction** | Server-to-client topic download over raw POSIX TCP (`GET <topic>`). | Bidirectional web upload (Browser -> API -> C++ Engine) + HTTP/Range & ZIP downloads. |
| **Parallelism Model** | Whole-file round-robin (`i % parts == part`) across 1–32 TCP connections in `Part2_Case2_Enhanced`. | Chunk-level parallelism so a single multi-GB file uses multiple concurrent workers. |
| **Checkpointing** | Client-side `.checkpoint` file + in-memory server `std::map` (`Part2_Case2`, `Enhanced`). | PostgreSQL + Redis + engine-validated persistent chunk bitmaps surviving server restarts. |
| **Integrity Verification** | Byte-count and `DATA` offset checks only (no hashing). | Per-chunk and whole-file SHA-256 verification. |
| **Web UI, Auth, Sharing, ZIP, Expiration** | Not implemented (CLI C++ binaries only). | React UI, Express API, guest tokens, JWT/accounts, share links, streaming ZIP, 7-day TTL. |

---

## 5. Target Users, User Types & Use Cases

### 5.1 User Types

| User Type | Authentication | Primary Capabilities |
| :--- | :--- | :--- |
| **Guest User** | Anonymous + **secure temporary management credential** (`manage_token` issued per transfer, hashed in DB) | Upload files (within guest limits), generate/configure sharing links, view active session progress, pause/resume/cancel/delete transfer using management credential. |
| **Registered User** | Email + password (JWT / HTTP-only session) | All guest capabilities with higher limits, persistent transfer history dashboard, revoke/delete past transfers, view download activity, account security settings. |
| **Recipient** | None required (optional link password) | Open share URL, preview file list/metadata, download individual files (resumable), or download all files as a streamed ZIP archive. |

### 5.2 Core Use Cases
- **UC-01 (Guest Send):** A guest drags a 900 MB video into Relay, optionally sets a password and 3-day expiration, monitors chunked upload progress and speed, and receives both a public `share_url` and a `manage_url`/`manage_token` to revoke or delete the transfer later—independent of browser localStorage alone.
- **UC-02 (Resilient Recovery):** A registered user's Wi-Fi drops at 65% of a 1.8 GB upload. Upon reconnection, Relay resumes only unverified chunks without re-uploading committed data.
- **UC-03 (Zero-Friction Recipient Download):** A recipient clicks a share link, optionally enters a password, downloads either a single file (resuming via HTTP Range if interrupted) or clicks **Download All (ZIP)** to stream a ZIP archive directly.
- **UC-04 (Automatic Lifecycle Cleanup):** 7 days after upload verification completes, a background cleanup worker marks the transfer expired, disables link access, and deletes underlying storage objects.

---

## 6. Agreed Product Limits (Proposed MVP Defaults)

> [!IMPORTANT]
> The values below are **proposed MVP defaults**, not guaranteed production capacity limits. All limits must be configurable via environment/server configuration and validated against host disk space, available RAM, network bandwidth, and hosting provider constraints before production deployment.

| Setting | Guest Default | Registered User Default | Notes |
| :--- | :---: | :---: | :--- |
| **Maximum transfer size (combined)** | `1 GB` (`1,073,741,824` bytes) | `2 GB` (`2,147,483,648` bytes) | Applies to the sum of all files in a single transfer. |
| **Maximum files per transfer** | `10` | `20` | Enforced at transfer initiation and file registration. |
| **Simultaneous active uploads** | `1` | `3` | Enforced per guest credential/IP and per registered `user_id`. |
| **Default expiration** | `7 days` | `7 days` | Timer starts **only after** upload completion and SHA-256 verification. |
| **Download registration** | Not required | Not required | Recipients never require an account. |
| **Download limit** | Unlimited by default | Unlimited by default | Optional sender-configured cap (`max_downloads`). |

---

## 7. Functional Requirements Specification (FRS)

> **Status Key:**  
> - **Existing:** Verified complete in the current C++ repository.  
> - **Partially implemented:** Underlying concept exists in the C++ CLI prototype (e.g., for server-to-client topic pulls) and must be adapted/rebuilt for Relay.  
> - **Planned:** Not present in the repository; scheduled for Relay development phases.

---

### Module 1: Upload (`FR-01` – `FR-03`)

#### `FR-01`: Upload Single and Multiple Files
1. **Requirement ID:** `FR-01`
2. **Requirement Name:** Upload Single and Multiple Files
3. **Detailed Description:** Allow senders (guests and registered users) to select and upload either a single file or a batch of multiple files grouped under a single Relay transfer.
4. **Purpose:** Enable bundling related deliverables under one shareable transfer link.
5. **Preconditions:** Sender is within active upload concurrency limits (`1` guest / `3` registered) and total file count (`<= 10` guest / `<= 20` registered) and combined size (`<= 1 GB` / `<= 2 GB`).
6. **Main Workflow:** Sender selects 1–N files in the web UI -> frontend computes file metadata (names, sizes, MIME types) -> calls `POST /api/transfers` -> backend validates limits and creates `transfers` + `transfer_files` rows -> client uploads chunks for each file -> transfer transitions to `READY`.
7. **Alternative Workflows:** Sender adds/removes files from the staging queue before clicking "Start Upload".
8. **Failure & Exception Scenarios:** File count > limit; combined size > limit; empty (`0`-file) request; zero-byte file included (must be supported cleanly without division-by-zero).
9. **Expected System Response:** HTTP `201 Created` with `transfer_id`, `upload_session_id`, and per-file IDs on valid initiation; HTTP `400`/`413` with explicit limit details on violation.
10. **Acceptance Criteria:**
    - Single file (`1` byte to limit) uploads and verifies cleanly.
    - Batch of `10` files (guest) and `20` files (registered) within combined size limit uploads under one `transfer_id`.
    - Batch exceeding file count or combined size is rejected before chunk transmission begins.
11. **Priority:** Must Have
12. **Implementation Status:** **Planned** (Existing C++ repo only downloads pre-existing topic directories from server to client; no upload path exists.)

#### `FR-02`: Drag-and-Drop File Selection
1. **Requirement ID:** `FR-02`
2. **Requirement Name:** Drag-and-Drop File Selection
3. **Detailed Description:** Provide an interactive drag-and-drop dropzone in the React frontend alongside a traditional file-picker fallback.
4. **Purpose:** Deliver frictionless UX matching modern temporary transfer tools.
5. **Preconditions:** Sender opens Relay web upload page in a modern browser supporting HTML5 File/Drag-and-Drop APIs.
6. **Main Workflow:** Sender drags one or more files over dropzone -> UI highlights drop target -> sender drops files -> UI lists file names, sizes, and combined quota indicator.
7. **Alternative Workflows:** Sender clicks dropzone to open native OS file dialog; sender drags a directory (UI either flattens files up to limit or warns if unsupported).
8. **Failure & Exception Scenarios:** Non-file drag payload (text/URL); unreadable local file permissions; exceeds file count or size limit on drop.
9. **Expected System Response:** Immediate client-side preview and quota validation feedback within `< 100 ms` without initiating network calls for invalid selections.
10. **Acceptance Criteria:**
    - Dropping valid files populates the upload list with accurate names and sizes.
    - Exceeding quota immediately displays an actionable error banner and disables "Upload".
11. **Priority:** Must Have
12. **Implementation Status:** **Planned**

#### `FR-03`: Support Large-File Uploads
1. **Requirement ID:** `FR-03`
2. **Requirement Name:** Support Large-File Uploads
3. **Detailed Description:** Support uploading large individual files (up to `1 GB` guest / `2 GB` registered in MVP, and configurable higher limits later) without loading the entire file into browser or server RAM.
4. **Purpose:** Prevent browser OOM crashes and Node.js heap exhaustion during multi-gigabyte uploads.
5. **Preconditions:** Sufficient temporary storage capacity exists on the server; client browser supports `File.slice()`.
6. **Main Workflow:** Browser reads file incrementally via `File.slice(offset, offset + chunkSize)` -> sends bounded chunks -> backend streams/forwards chunks to C++ engine -> engine writes directly to disk offset without full-file buffering.
7. **Alternative Workflows:** Server configured with higher `MAX_TRANSFER_SIZE` for self-hosted deployments.
8. **Failure & Exception Scenarios:** Insufficient server disk space (`ENOSPC`); browser tab closed mid-upload; single chunk exceeds configured maximum chunk size.
9. **Expected System Response:** Server memory stays bounded (`O(active_workers * chunk_size)`); `507 Insufficient Storage` / structured error returned if disk is full.
10. **Acceptance Criteria:**
    - Uploading a `2 GB` single file keeps Node.js and C++ engine RSS memory bounded (target `< 256 MB` for transfer buffers; to be benchmarked).
    - Server rejects transfer initiation early if `free_disk_bytes < transfer_size * safety_factor`.
11. **Priority:** Must Have
12. **Implementation Status:** **Partially implemented** (Existing C++ `Part2_Case2` streams files in `64 KiB` buffers using `seekg`/`seekp` without buffering whole files in RAM, but only for server-to-client downloads.)

---

### Module 2: Transfer Engine (`FR-04` – `FR-08`)

#### `FR-04`: Chunk-Based File Transfer
1. **Requirement ID:** `FR-04`
2. **Requirement Name:** Chunk-Based File Transfer
3. **Detailed Description:** Divide each file into fixed-size (configurable, e.g., `4 MiB` or `8 MiB` for HTTP-to-Engine; `64 KiB`–`1 MiB` internally) indexed chunks identified by `(transfer_id, file_id, chunk_index, offset, size, chunk_sha256)`.
4. **Purpose:** Decouple application-level transfer state from raw TCP byte streams so individual chunks can be tracked, retried, verified, and parallelized independently.
5. **Preconditions:** Transfer session initiated and `total_chunks` computed for each file.
6. **Main Workflow:** Client slices file into chunk `i` -> computes chunk SHA-256 -> uploads chunk -> C++ engine validates offset/size/hash -> writes chunk to target file offset -> marks chunk `COMMITTED` in checkpoint state.
7. **Alternative Workflows:** Final chunk has size `<= chunk_size`; 0-byte file has `0` data chunks and transitions directly to verification.
8. **Failure & Exception Scenarios:** Out-of-bounds offset; chunk size mismatch; duplicate chunk arrival; out-of-order chunk arrival.
9. **Expected System Response:** Idempotent acceptance of valid chunks; `400`/`409` rejection of invalid offsets or sizes; `ACK` containing `chunk_index` and committed state.
10. **Acceptance Criteria:**
    - Every chunk written at `offset` matches `chunk_index * chunk_size`.
    - Duplicate upload of an already-committed chunk does not corrupt the file or double-count progress.
11. **Priority:** Must Have
12. **Implementation Status:** **Partially implemented** (Existing `Part2_Case1`/`Case2`/`Enhanced` frame `64 KiB` `DATA <pos> <got>` packets sequentially, but lack independent `chunk_index`, out-of-order support, and per-chunk hashes.)

#### `FR-05`: Parallel Chunk Uploads
1. **Requirement ID:** `FR-05`
2. **Requirement Name:** Parallel Chunk Uploads
3. **Detailed Description:** Upload and process multiple chunks of the same file (and/or multiple files) concurrently across configurable worker connections (`N` parallel workers).
4. **Purpose:** Maximize throughput for large individual files on high-latency or multi-stream networks and eliminate single-stream head-of-line blocking.
5. **Preconditions:** File size > `chunk_size`; parallel concurrency limit (`max_parallel_chunks`, e.g., `3`–`6`) configured.
6. **Main Workflow:** Client maintains a sliding queue of `N` in-flight chunk uploads -> backend dispatches chunks to C++ engine worker pool -> engine writes each chunk at its exact `(file_id, offset)` independently using positioned I/O (`pwrite` / pre-allocated file) -> returns per-chunk ACK.
7. **Alternative Workflows:** Client throttles concurrency dynamically if high retry rate is detected; single small file `< chunk_size` uses 1 worker.
8. **Failure & Exception Scenarios:** One worker fails while `N-1` succeed; concurrent duplicate submission of same `chunk_index` (must be serialized/deduplicated by chunk lock or atomic state transition).
9. **Expected System Response:** Independent worker completion; failed chunk retried without aborting healthy parallel chunks; final file byte-identical regardless of chunk arrival order.
10. **Acceptance Criteria:**
    - Out-of-order parallel chunk delivery reconstructs a file with identical SHA-256 to sequential upload.
    - No race conditions or torn writes when two workers target adjacent chunks or duplicate chunks.
11. **Priority:** Must Have
12. **Implementation Status:** **Partially implemented** (`Part2_Case2_Enhanced` implements parallel *whole-file* downloads (`i % parts == part`), **not** chunk-level parallelism within a single file.)

#### `FR-06`: Pause, Resume, and Cancel Transfers
- **`FR-06a` (Pause):** Sender clicks Pause -> client halts scheduling new chunks (allows or aborts in-flight chunks cleanly) -> persists session status `PAUSED` in server state -> retains committed chunks and checkpoints.
- **`FR-06b` (Resume):** Sender clicks Resume (even after page reload or reconnect, using session/manage token) -> client queries `GET /api/transfers/:id/chunks/status` -> receives missing chunk indices -> resumes uploading only incomplete chunks.
- **`FR-06c` (Cancel):** Sender clicks Cancel -> server marks transfer `CANCELLED`, revokes upload session, and deletes partial temporary chunks/files from disk.

1. **Requirement ID:** `FR-06` (`FR-06a`, `FR-06b`, `FR-06c`)
2. **Requirement Name:** Pause, Resume, and Cancel Transfers
3. **Detailed Description:** User-initiated lifecycle controls for active uploads (and client-side download pause/resume).
4. **Purpose:** Give senders control over bandwidth and recover cleanly from intentional or accidental interruptions.
5. **Preconditions:** Active (`UPLOADING`) or paused (`PAUSED`) transfer with valid ownership credential (`JWT` or `manage_token`).
6. **Main Workflow:** User triggers Pause/Resume/Cancel -> API validates state transition -> updates PostgreSQL/Redis and notifies C++ engine -> UI reflects updated state immediately.
7. **Alternative Workflows:** Browser reload while `UPLOADING` auto-transitions to resumable state using stored `manage_token` + chunk status endpoint.
8. **Failure & Exception Scenarios:** Cancel requested concurrently with final chunk commit; unauthorized user attempts pause/cancel; resuming an expired/cancelled session.
9. **Expected System Response:** Deterministic state machine transitions (`UPLOADING <-> PAUSED -> VERIFYING -> READY` or `-> CANCELLED`); `409 Conflict` on invalid transitions.
10. **Acceptance Criteria:**
    - Pausing at 50% and resuming completes the transfer without re-sending the first 50% of committed chunks.
    - Cancelling removes 100% of temporary chunk files from storage.
11. **Priority:** Must Have
12. **Implementation Status:** **Partially implemented** (Automatic disconnect `RESUME` is implemented in `Part2_Case2`/`Enhanced` for downloads; explicit user `PAUSE`/`CANCEL` controls are **Planned**.)

#### `FR-07`: Automatic Retry of Failed Chunks
1. **Requirement ID:** `FR-07`
2. **Requirement Name:** Automatic Retry of Failed Chunks
3. **Detailed Description:** Automatically retry individual chunk transmissions that fail due to network drops, timeouts, `5xx` errors, or checksum mismatches using bounded exponential backoff with jitter.
4. **Purpose:** Recover transparently from transient packet loss or connection resets without user intervention.
5. **Preconditions:** Retry budget (`max_chunk_retries`, e.g., `5` per chunk / configurable) not exhausted.
6. **Main Workflow:** Chunk upload fails or returns retryable error -> client waits `backoff(attempt)` -> re-uploads failed chunk -> succeeds and clears retry counter.
7. **Alternative Workflows:** If chunk already succeeded server-side before ACK reached client, server returns idempotent `200 OK` (`ALREADY_COMMITTED`).
8. **Failure & Exception Scenarios:** Persistent offline state exhausts retries; non-retryable `4xx` error (`401`, `413`, `404`).
9. **Expected System Response:** Retry count recorded in metrics; transfer transitions to `PAUSED`/`FAILED` with resume option if max retries exhausted.
10. **Acceptance Criteria:**
    - Under simulated 5%–10% chunk drop injection, transfers complete automatically without manual intervention.
    - Non-retryable errors (`401`, `413`) fail fast without useless retries.
11. **Priority:** Must Have
12. **Implementation Status:** **Partially implemented** (`Part2_Case1` retries whole topic; `Part2_Case2`/`Enhanced` reconnect and resume from last checkpoint on socket drop; per-chunk exponential backoff retry in upload flow is **Planned**.)

#### `FR-08`: Recover Interrupted Transfers
1. **Requirement ID:** `FR-08`
2. **Requirement Name:** Recover Interrupted Transfers
3. **Detailed Description:** Recover both client-side interruptions (browser crash, Wi-Fi drop, IP change) and server-side interruptions (API or C++ engine restart) using durable checkpoint metadata in PostgreSQL and engine/storage state.
4. **Purpose:** Ensure multi-gigabyte progress is never lost on crashes or restarts (fixing the current C++ limitation where server restart wipes in-memory `server_sessions`).
5. **Preconditions:** Committed chunks are flushed to disk/storage and recorded in durable database state.
6. **Main Workflow:** Process restarts or client reconnects -> client requests chunk status using `transfer_id` + credential -> server reconciles DB `file_chunks` with physical temp files on disk -> returns verified bitmap -> client resumes remaining chunks.
7. **Alternative Workflows:** Server crash occurred mid-chunk write before DB commit -> unverified partial chunk is discarded and re-uploaded cleanly.
8. **Failure & Exception Scenarios:** Physical temp file missing despite DB record -> server marks affected chunks `PENDING` so client re-uploads them.
9. **Expected System Response:** Zero silent corruption; transfer resumes cleanly after server restart.
10. **Acceptance Criteria:**
    - Killing and restarting the backend/C++ engine at 40% upload allows the client to reconnect and finish with valid SHA-256.
11. **Priority:** Must Have
12. **Implementation Status:** **Partially implemented** (Client survives reconnects in `Part2_Case2`/`Enhanced`, **but** server restart wipes in-memory `server_sessions`, forcing a `BAD_SESSION` full restart.)

---

### Module 3: Integrity (`FR-09`)

#### `FR-09`: SHA-256 Verification
1. **Requirement ID:** `FR-09` (`FR-09a` Per-Chunk, `FR-09b` Whole-File)
2. **Requirement Name:** SHA-256 Integrity Verification
3. **Detailed Description:** Compute and verify SHA-256 digests at two levels: (a) per chunk upon arrival in the C++ engine, and (b) across the assembled complete file before marking the transfer `READY` (and expose file SHA-256 to downloaders).
4. **Purpose:** Guarantee bit-exact integrity against network corruption, seek/offset bugs, or race conditions.
5. **Preconditions:** Hashing library available on client (WebCrypto API / SubtleCrypto) and server/C++ engine (OpenSSL `EVP_sha256` or equivalent).
6. **Main Workflow:** Client sends `chunk_sha256` header -> engine hashes received bytes and compares -> rejects mismatch (`422 Checksum Mismatch`) -> after final chunk, engine computes full-file SHA-256 and compares against client-declared `file_sha256` (or stores verified digest for recipient verification).
7. **Alternative Workflows:** For very large files where pre-hashing in browser before upload would delay start, client can compute rolling/parallel WebWorker SHA-256 during slicing and submit `final_sha256` at `POST /complete`.
8. **Failure & Exception Scenarios:** Chunk hash mismatch (trigger retry); whole-file hash mismatch at finalization (mark `FAILED` / quarantine, do not publish share link).
9. **Expected System Response:** Corrupted data is never committed or shared; verified SHA-256 stored in `transfer_files.sha256`.
10. **Acceptance Criteria:**
    - Flipping 1 bit in a chunk payload triggers `422` rejection and automatic retry.
    - Final assembled file SHA-256 matches original source file 100% of the time.
11. **Priority:** Must Have
12. **Implementation Status:** **Planned** (Existing C++ codebase has no CRC or cryptographic hash verification.)

---

### Module 4: Sharing (`FR-10` – `FR-14`)

#### `FR-10`: Generate Secure Sharing Links
1. **Requirement ID:** `FR-10`
2. **Requirement Name:** Generate Secure Sharing Links
3. **Detailed Description:** Generate a cryptographically random, unguessable sharing URL (`https://<domain>/d/<token>`) once a transfer completes verification (or pre-allocate token, active only when `status == READY`).
4. **Purpose:** Enable recipients to access shared files without accounts while preventing URL enumeration attacks.
5. **Preconditions:** Transfer `status == READY` (all files uploaded and verified).
6. **Main Workflow:** Transfer finalizes -> API generates `>= 128-bit` CSPRNG URL-safe token (`share_links.token_hash` stored as SHA-256; plaintext token returned once or encrypted/masked) -> returns share URL to sender.
7. **Alternative Workflows:** Sender copies link with one click; registered user views share link status in dashboard.
8. **Failure & Exception Scenarios:** Attempting to access share link while upload is still `UPLOADING` or `FAILED`.
9. **Expected System Response:** Share URL returns HTTP `200` metadata only when transfer is `READY`, active, non-expired, and non-revoked; otherwise `404`/`410`.
10. **Acceptance Criteria:**
    - Tokens have >= 128 bits of cryptographic entropy.
    - Sequential/guessing attacks against `/d/<token>` yield `404` and trigger rate limiting.
11. **Priority:** Must Have
12. **Implementation Status:** **Planned**

#### `FR-11`: Optional Password Protection
1. **Requirement ID:** `FR-11`
2. **Requirement Name:** Optional Password Protection
3. **Detailed Description:** Allow senders to optionally protect a share link with a password.
4. **Purpose:** Provide access control for sensitive transfers shared over semi-public channels.
5. **Preconditions:** Sender specifies a password at transfer creation or link configuration.
6. **Main Workflow:** Backend hashes password with Argon2id (or bcrypt) into `share_links.password_hash` -> recipient visits `/d/<token>` -> UI prompts for password -> recipient submits `POST /api/shares/:token/verify-password` -> backend issues short-lived signed download authorization token.
7. **Alternative Workflows:** Sender updates/removes password via management credential or authenticated session.
8. **Failure & Exception Scenarios:** Wrong password (HTTP `401`, rate-limited per IP+token); brute-force attempts (exponential delay / temporary lockout).
9. **Expected System Response:** Protected file list/download endpoints remain inaccessible without valid password verification token.
10. **Acceptance Criteria:**
    - Plaintext passwords are never stored in DB or logs.
    - Direct download URLs fail with `401`/`403` without valid password authorization.
11. **Priority:** Must Have
12. **Implementation Status:** **Planned**

#### `FR-12`: Configurable Expiration
1. **Requirement ID:** `FR-12`
2. **Requirement Name:** Configurable Expiration
3. **Detailed Description:** Support a default **7-day** expiration period starting after upload completion & verification, with optional shorter/configured presets (e.g., `1 hour`, `24 hours`, `3 days`, `7 days`) within system policy bounds.
4. **Purpose:** Enforce temporary-only storage and give senders control over data lifetime.
5. **Preconditions:** Transfer reaches `READY` state (`expires_at = verified_at + ttl`).
6. **Main Workflow:** Sender selects expiration preset (default `7 days`) -> after verification, `expires_at` is locked -> UI displays countdown -> after `expires_at`, link returns `410 Gone` and cleanup deletes files.
7. **Alternative Workflows:** Sender manually deletes transfer early.
8. **Failure & Exception Scenarios:** Sender requests expiration beyond server max policy (rejected with `400`).
9. **Expected System Response:** Clock-consistent UTC expiration; expired links immediately blocked at API layer even before physical background deletion runs.
10. **Acceptance Criteria:**
    - Accessing an expired link returns `410 Gone` immediately at `now > expires_at`.
    - Incomplete uploads do **not** use the 7-day timer (governed by `FR-24`).
11. **Priority:** Must Have
12. **Implementation Status:** **Planned**

#### `FR-13`: Revoke Sharing Links
1. **Requirement ID:** `FR-13`
2. **Requirement Name:** Revoke Sharing Links
3. **Detailed Description:** Allow registered owners (via dashboard) and guest owners (via `manage_token`) to immediately revoke an active sharing link or delete the transfer before expiration.
4. **Purpose:** Enable rapid takedown if a link is leaked or files were sent in error.
5. **Preconditions:** Valid owner authorization (`user_id` match or valid `manage_token`).
6. **Main Workflow:** Owner clicks Revoke/Delete -> `POST /api/transfers/:id/revoke` or `DELETE /api/transfers/:id` -> `share_links.revoked_at = NOW()` -> active download authorizations rejected -> storage queued for deletion (if transfer deleted).
7. **Alternative Workflows:** Sender revokes link without deleting transfer (registered user) vs. full transfer deletion.
8. **Failure & Exception Scenarios:** Unauthenticated or wrong-owner revocation attempt (`403`).
9. **Expected System Response:** Subsequent recipient requests immediately return `410 Gone`.
10. **Acceptance Criteria:**
    - Revoked links fail within `< 1 second` on subsequent download/metadata requests.
11. **Priority:** Must Have
12. **Implementation Status:** **Planned**

#### `FR-14`: Optional Download Limits
1. **Requirement ID:** `FR-14`
2. **Requirement Name:** Optional Download Limits
3. **Detailed Description:** Allow senders to optionally restrict a share link to a maximum number of downloads (`max_downloads`, e.g., 1-time download or N downloads), defaulting to unlimited.
4. **Purpose:** Support burn-after-reading or limited-distribution use cases.
5. **Preconditions:** `max_downloads` configured (`NULL` = unlimited).
6. **Main Workflow:** Recipient completes/initiates authorized download -> atomic DB increment `UPDATE share_links SET download_count = download_count + 1 WHERE ... AND (max_downloads IS NULL OR download_count < max_downloads)` -> once reached, link is exhausted.
7. **Alternative Workflows:** Resumed partial download ranges (`Range` requests for the same download session) should not unfairly consume multiple download counts (tracked via download session or full-file completion).
8. **Failure & Exception Scenarios:** Concurrent recipients racing for the final allowed download.
9. **Expected System Response:** Atomic SQL conditional update prevents exceeding `max_downloads`; returns `410 Gone` (`DOWNLOAD_LIMIT_REACHED`) once exhausted.
10. **Acceptance Criteria:**
    - With `max_downloads = 1` and 5 concurrent requests, at most 1 succeeds and 4 receive `410`.
11. **Priority:** Should Have
12. **Implementation Status:** **Planned**

---

### Module 5: Download (`FR-15` – `FR-17`)

#### `FR-15`: Individual File Downloads
1. **Requirement ID:** `FR-15`
2. **Requirement Name:** Individual File Downloads
3. **Detailed Description:** Allow any authorized recipient (without registration) to view the file list in a transfer and download any single file directly.
4. **Purpose:** Let recipients retrieve only needed files quickly.
5. **Preconditions:** Valid, non-expired, non-revoked share link (and verified password if protected).
6. **Main Workflow:** Recipient clicks file -> `GET /api/shares/:token/files/:fileId/download` -> backend verifies authorization -> streams file from `StorageService` with `Content-Disposition: attachment`, `Content-Length`, `Accept-Ranges: bytes`, and `ETag`/SHA-256 header.
7. **Alternative Workflows:** Optional safe inline preview for harmless types if desired later (MVP uses attachment download for security).
8. **Failure & Exception Scenarios:** File deleted/missing on disk (`500`/`404` logged as critical inconsistency); client disconnects midway.
9. **Expected System Response:** File streams efficiently with constant server memory.
10. **Acceptance Criteria:**
    - Downloaded file matches stored `transfer_files.sha256` bit-for-bit.
11. **Priority:** Must Have
12. **Implementation Status:** **Partially implemented** (Existing C++ `Part1`/`Part2` support downloading files over raw TCP by topic, not by share link over HTTP.)

#### `FR-16`: Combined ZIP Download
1. **Requirement ID:** `FR-16`
2. **Requirement Name:** Combined ZIP Download
3. **Detailed Description:** Allow recipients of multi-file transfers to download all files bundled as a single `.zip` archive streamed on the fly without buffering the full archive in RAM.
4. **Purpose:** Provide convenient one-click download for multi-file batches.
5. **Preconditions:** Transfer has `>= 1` verified files; link is valid and authorized.
6. **Main Workflow:** Recipient clicks "Download All (ZIP)" -> `GET /api/shares/:token/download-zip` -> ZIP streaming service opens read streams sequentially from `StorageService` -> writes ZIP headers + file entries (`STORE`/level-0 or configurable fast deflate) directly into HTTP response stream.
7. **Alternative Workflows:** Single-file transfer can hide ZIP option or offer direct file download.
8. **Failure & Exception Scenarios:** Recipient disconnects mid-stream -> backend aborts ZIP stream cleanly and closes underlying file descriptors without leaking memory/FDs.
9. **Expected System Response:** Download begins immediately (`TTFB < 500 ms`) with bounded RAM regardless of total transfer size (`1–2 GB`).
10. **Acceptance Criteria:**
    - Unzipping the downloaded archive produces every file with matching SHA-256 checksums.
    - Server RSS memory does not spike proportionally to archive size.
11. **Priority:** Must Have
12. **Implementation Status:** **Planned**

#### `FR-17`: Resumable Downloads
1. **Requirement ID:** `FR-17`
2. **Requirement Name:** Resumable Downloads
3. **Detailed Description:** Support HTTP `Range` (`206 Partial Content`, `Accept-Ranges: bytes`, `If-Range`) for individual file downloads (and optionally C++ engine / custom downloader resume), plus safe failure handling for interrupted ZIP downloads.
4. **Purpose:** Allow recipients on unreliable connections to resume interrupted downloads using standard browsers or download managers.
5. **Preconditions:** Target file exists in `StorageService` and supports byte-range reads.
6. **Main Workflow:** Recipient download drops at byte `X` -> browser/client sends `Range: bytes=X-` with `If-Range` -> server validates range `0 <= X < file_size` -> streams remaining bytes with HTTP `206`.
7. **Alternative Workflows:** Streaming ZIP downloads cannot reliably support arbitrary byte-range resume without pre-materialized deterministic ZIP offsets (explicitly documented as non-resumable or requiring deterministic `STORE` mode in future—see Open Decision #8).
8. **Failure & Exception Scenarios:** Invalid/unsatisfiable range (`416 Range Not Satisfiable`).
9. **Expected System Response:** `206 Partial Content` with accurate `Content-Range` header; reassembled file matches original SHA-256.
10. **Acceptance Criteria:**
    - Fetching bytes `0-999999` then `1000000-end` and concatenating matches full download SHA-256.
11. **Priority:** Must Have
12. **Implementation Status:** **Partially implemented** (Existing `Part2_Case2`/`Enhanced` implement byte-offset `RESUME` over custom TCP; HTTP `Range` download support is **Planned**.)

---

### Module 6: Dashboard & Telemetry (`FR-18` – `FR-20`)

#### `FR-18`: Live Transfer Progress and Speed
1. **Requirement ID:** `FR-18`
2. **Requirement Name:** Live Transfer Progress and Speed
3. **Detailed Description:** Display real-time per-file and overall upload/download progress (`%`, bytes transferred / total), instantaneous & rolling-average transfer speed (MB/s), ETA, active worker/chunk count, and retry status via WebSockets + client metrics.
4. **Purpose:** Give users clear feedback on transfer health and demonstrate Relay's engine telemetry.
5. **Preconditions:** Active upload session; WebSocket channel subscribed to `transfer_id` (or client-side progress events).
6. **Main Workflow:** C++ engine emits chunk commit/retry telemetry -> API pushes WebSocket events -> React UI renders smooth progress bar, speed graph/readout, and chunk status.
7. **Alternative Workflows:** WebSocket temporarily disconnects -> UI falls back to polling `GET /api/transfers/:id/chunks/status` while reconnecting WS.
8. **Failure & Exception Scenarios:** High-frequency progress events flooding UI (throttled/debounced e.g. every `200–500 ms`).
9. **Expected System Response:** Accurate progress within `< 1s` latency; zero-byte transfers show `100%` cleanly without `NaN` speed.
10. **Acceptance Criteria:**
    - UI updates progress monotonically on chunk commits and reflects pause/retry states accurately.
11. **Priority:** Must Have
12. **Implementation Status:** **Partially implemented** (Existing CLI clients calculate `elapsed_seconds` and `throughput_Bps` at completion in `TRANSFER_OK`; live WebSocket UI telemetry is **Planned**.)

#### `FR-19`: Persistent Transfer History for Registered Users
1. **Requirement ID:** `FR-19`
2. **Requirement Name:** Persistent Transfer History for Registered Users
3. **Detailed Description:** Provide authenticated users with a dashboard listing past and active transfers (status, creation time, expiration countdown, file count, total size, share link, download count) with actions to copy link, revoke, or delete.
4. **Purpose:** Reward registration with persistent transfer management without forcing accounts on guests/recipients.
5. **Preconditions:** User is logged in (`JWT` valid).
6. **Main Workflow:** User opens `/dashboard` -> `GET /api/users/me/transfers` -> paginated list returned -> user filters by status (`ACTIVE`, `EXPIRED`, `REVOKED`) or triggers actions.
7. **Alternative Workflows:** Guest user accesses *single* transfer management page via `manage_token` URL (no cross-transfer history).
8. **Failure & Exception Scenarios:** Expired JWT (`401` refresh/redirect to login).
9. **Expected System Response:** User sees only transfers owned by `user_id`.
10. **Acceptance Criteria:**
    - Transfer created by User A is never visible to User B.
    - Guest transfers cannot be listed without the exact `manage_token`.
11. **Priority:** Should Have
12. **Implementation Status:** **Planned**

#### `FR-20`: Basic Download Activity
1. **Requirement ID:** `FR-20`
2. **Requirement Name:** Basic Download Activity
3. **Detailed Description:** Record basic download events (timestamp, file downloaded or ZIP, completion status, anonymized/truncated IP or user-agent category if configured) and expose total download count + recent activity timestamps on the transfer management view/dashboard.
4. **Purpose:** Give senders visibility into whether recipients retrieved the shared files.
5. **Preconditions:** Share link accessed and download initiated/completed.
6. **Main Workflow:** Download request authorized -> row written to `download_events` and `share_links.download_count` updated -> sender views count/timestamps on dashboard or guest management page.
7. **Alternative Workflows:** Privacy mode / GDPR minimization avoids storing raw PII if configured.
8. **Failure & Exception Scenarios:** Partial range request shouldn't inflate full-download counters unnecessarily.
9. **Expected System Response:** Accurate download count visible to transfer owner.
10. **Acceptance Criteria:**
    - Completing a download increments download counter by `1` and logs a `download_events` record.
11. **Priority:** Should Have
12. **Implementation Status:** **Planned**

---

### Module 7: Storage, Security & Cleanup (`FR-21` – `FR-24`)

#### `FR-21`: Automatic Expired-File Deletion
1. **Requirement ID:** `FR-21`
2. **Requirement Name:** Automatic Expired-File Deletion
3. **Detailed Description:** Background scheduled worker periodically scans for transfers where `expires_at <= NOW()` (or `status == REVOKED`/`DELETED`), deletes all associated files from `StorageService`, and updates DB status to `EXPIRED`/`PURGED` consistently.
4. **Purpose:** Guarantee Relay remains strictly temporary and prevents unbounded storage growth.
5. **Preconditions:** Background cleanup worker running (cron/interval via Redis/BullMQ or worker loop).
6. **Main Workflow:** Worker queries batch of expired transfers (`LIMIT N`) -> deletes objects via `StorageService.deleteTransfer()` -> verifies deletion -> updates `transfers.status = 'PURGED'` and `purged_at = NOW()` in DB -> logs cleanup audit event.
7. **Alternative Workflows:** Storage object already missing (idempotent cleanup continues and marks `PURGED`).
8. **Failure & Exception Scenarios:** Storage deletion fails midway (worker retries with backoff; DB record stays `EXPIRED`—never `PURGED`—until physical files are confirmed gone).
9. **Expected System Response:** Zero orphaned files on disk; zero live links pointing to deleted files.
10. **Acceptance Criteria:**
    - Files are physically removed from storage within the configured cleanup interval (e.g., `<= 15 minutes` past `expires_at`).
    - Link access is blocked immediately at `expires_at` even before the cleanup sweep executes.
11. **Priority:** Must Have
12. **Implementation Status:** **Planned**

#### `FR-22`: Authentication and Authorization
- **`FR-22a` (User Accounts):** Registration, login, logout, password hashing (Argon2id/bcrypt), JWT access/refresh tokens.
- **`FR-22b` (Guest Management Credentials):** High-entropy per-transfer `manage_token` generated at upload creation, stored hashed (`SHA-256`) in `transfers.manage_token_hash`, authorizing pause/resume/cancel/revoke/delete without relying purely on browser session cookies.
- **`FR-22c` (Access Control):** Strict ownership checks on transfer management endpoints and share-link validation on download endpoints.

1. **Requirement ID:** `FR-22` (`FR-22a`, `FR-22b`, `FR-22c`)
2. **Requirement Name:** Authentication and Authorization
3. **Detailed Description:** Secure identity and authorization layer covering registered users, guest management credentials, and recipient share-link authorization.
4. **Purpose:** Prevent unauthorized access, tampering, or deletion of transfers.
5. **Preconditions:** Auth secrets configured via environment variables.
6. **Main Workflow:** Sender registers/logs in (or receives guest `manage_token` on `POST /api/transfers`) -> attaches credential to subsequent requests -> middleware validates signature/hash and ownership.
7. **Alternative Workflows:** Guest later registers (optional future linking—out of MVP scope).
8. **Failure & Exception Scenarios:** Tampered JWT (`401`); invalid `manage_token` (`403`); cross-user IDOR attempt (`403`).
9. **Expected System Response:** Consistent `401`/`403` without leaking whether a `transfer_id` belongs to another user.
10. **Acceptance Criteria:**
    - Guest A cannot pause/delete Guest B's transfer without Guest B's `manage_token`.
    - Passwords and `manage_token`s are stored only as cryptographic hashes.
11. **Priority:** Must Have
12. **Implementation Status:** **Planned**

#### `FR-23`: File Validation and Rate Limiting
- **`FR-23a` (Path & Metadata Validation):** Reject path traversal (`/`, `\`, `..`, NUL bytes), control chars, oversized filenames, invalid sizes, and mismatching MIME/extensions if restricted.
- **`FR-23b` (Rate Limiting):** Redis-backed sliding-window/token-bucket rate limits on auth endpoints, share password verification, transfer creation, and chunk uploads.

1. **Requirement ID:** `FR-23` (`FR-23a`, `FR-23b`)
2. **Requirement Name:** File Validation and Rate Limiting
3. **Detailed Description:** Enforce strict input sanitization, filename/path canonicalization, quota enforcement, and abuse-prevention rate limits across all public endpoints.
4. **Purpose:** Prevent directory traversal, disk/CPU exhaustion, and brute-force attacks.
5. **Preconditions:** Redis available for distributed rate-limiting counters (with safe fallback if single-node).
6. **Main Workflow:** Incoming request hits rate-limit middleware -> checks Redis counter -> validates filename/path/size -> C++ engine stores files exclusively under internal UUID paths (`storage_root/<transfer_uuid>/<file_uuid>`) rather than user-supplied filenames.
7. **Alternative Workflows:** Original filename stored strictly as metadata in PostgreSQL and sanitized in `Content-Disposition` header on download.
8. **Failure & Exception Scenarios:** Rate limit exceeded (`429 Too Many Requests` with `Retry-After`); traversal payload (`400 Bad Request`).
9. **Expected System Response:** Host filesystem is completely isolated from user-supplied filenames.
10. **Acceptance Criteria:**
    - Filenames like `../../etc/passwd`, `..\foo`, or null-byte strings never resolve outside temp storage or appear unsanitized in headers.
    - Brute-force password guesses trigger `429` after threshold (e.g., 5–10 attempts / 15 min).
11. **Priority:** Must Have
12. **Implementation Status:** **Partially implemented** (`safe_name()` in `common.hpp` validates `GET` and `FILE` names, **but** is missing on `RESUME` in `Part2_Case2`/`Enhanced` and lacks NUL-byte/rate-limit/UUID-path isolation.)

#### `FR-24`: Abandoned Upload Cleanup
1. **Requirement ID:** `FR-24`
2. **Requirement Name:** Abandoned Upload Cleanup
3. **Detailed Description:** Separate cleanup policy for incomplete (`UPLOADING`, `PAUSED`, `FAILED`) transfers whose upload session expires (e.g., `24–48 hours` of inactivity, distinct from the 7-day post-verification expiration) to reclaim disk space from abandoned partial chunks.
4. **Purpose:** Prevent incomplete uploads from consuming disk indefinitely.
5. **Preconditions:** `upload_sessions.expires_at` / `last_activity_at` tracked in DB.
6. **Main Workflow:** Cleanup worker finds incomplete sessions idle past `INCOMPLETE_UPLOAD_TTL` -> cancels session -> deletes partial chunk directories -> updates DB status to `ABANDONED_CLEANED`.
7. **Alternative Workflows:** Client actively resumes before `INCOMPLETE_UPLOAD_TTL`, extending `last_activity_at`.
8. **Failure & Exception Scenarios:** Worker runs concurrently with a late chunk upload -> guarded by atomic DB status transition (`WHERE status IN ('UPLOADING','PAUSED') AND last_activity_at < cutoff`).
9. **Expected System Response:** Temporary chunk artifacts purged safely without affecting active transfers.
10. **Acceptance Criteria:**
    - Partial chunks from an abandoned upload are deleted after the incomplete TTL while active/paused transfers within TTL remain resumable.
11. **Priority:** Must Have
12. **Implementation Status:** **Planned** (Existing `Part2_Case2` and `Enhanced` servers never evict `server_sessions` or clean abandoned client files.)

---

## 8. Non-Functional Requirements Specification (NFRS)

> [!NOTE]
> Latency, throughput, and concurrency numbers below are **proposed targets requiring empirical validation** during Phases 3–6 benchmarking, not existing guarantees.

| ID | Category | Description | Measurable / Testable Acceptance Criteria | Priority | Verification Method | Current Status |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **NFR-01a** | Performance (Throughput) | Maximize upload/download throughput via chunk parallelism and zero-copy/buffered streaming; minimize protocol syscall overhead. | Proposed target: Achieve >= 85% of available link saturation on multi-chunk (>= 100 MB) LAN transfers; eliminate 1-byte `recv()` bottleneck present in current `common.hpp`. | Must Have | Controlled `iperf3` baseline vs. Relay benchmark suite (`localhost` & throttled `tc` links). | **Partially implemented** (Existing CSVs show `0.17–22.9 MB/s` in prototype runs; not systematically benchmarked against link capacity.) |
| **NFR-01b** | Performance (API & Resources) | Keep control-plane API fast and memory usage bounded regardless of file size. | Proposed target: Non-streaming API endpoints P95 `< 150 ms`; Node.js + C++ engine combined buffer memory `<= O(active_workers * chunk_size)` (target `< 512 MB` under 10 concurrent 1 GB transfers). | Must Have | Load test (`k6`/`Artillery`) + `valgrind`/RSS profiling under 2 GB file transfer. | **Planned** (Current C++ uses fixed `64 KiB` buffers, though `server_sessions` leaks memory unboundedly.) |
| **NFR-02** | Reliability | Recover cleanly from network drops, duplicate chunks, and process restarts without silent corruption. | 100% of transfers interrupted up to N times complete with exact source SHA-256 upon recovery; `0` corrupted final files across fault-injection test suite. | Must Have | Fault-injection integration tests (socket kill, `SIGKILL` mid-upload, duplicate/corrupted chunk injection). | **Partially implemented** (Client-side resume exists in `Part2_Case2`/`Enhanced`, but server restart loses sessions and no SHA-256 check exists.) |
| **NFR-03** | Scalability | Support multiple simultaneous users, concurrent transfers, and bounded worker pools without thread/FD exhaustion. | Bounded thread pool in C++ engine + connection caps + configurable worker counts (`MAX_WORKERS`, `MAX_GLOBAL_CONNS`); gracefully shed excess load with `503` instead of crashing. | Must Have | Concurrent client stress test (e.g., 50+ simultaneous upload/download sessions). | **Partially implemented** (Current servers spawn unbounded detached threads without pooling or connection caps.) |
| **NFR-04** | Security | Protect data in transit and at rest via HTTPS/TLS, Argon2id/bcrypt password hashing, >= 128-bit tokens, rate limits, UUID storage isolation, and strict input validation. | `0` path traversal vulnerabilities; all sensitive tokens hashed in DB; `429` enforced on auth/share brute-force; HTTPS enforced in production. | Must Have | OWASP API security checklist, automated traversal/IDOR tests, static analysis. | **Planned** (`safe_name()` exists partially, with gap on `RESUME` and no auth/TLS/rate limiting.) |
| **NFR-05** | Maintainability | Modular monorepo separation (Frontend, API, C++ Engine), typed contracts, DB migrations, OpenAPI/docs, and automated CI tests. | Clean lint/typecheck (`tsc`), versioned SQL migrations, `> 80%` unit/integration coverage on core transfer state transitions, zero hardcoded environment secrets. | Should Have | GitHub Actions CI pipeline running Vitest, C++ CTest/GoogleTest, Playwright. | **Planned** (Current repo has 4 duplicated C++ directories and missing `test_part1.py`.) |
| **NFR-06** | Usability | Clean drag-and-drop web UI with clear progress, speed, error states, one-click link copy, and zero recipient login friction. | Recipient downloads a shared file in `<= 2` clicks without registration; error states provide actionable recovery actions (Retry/Resume). | Must Have | Playwright E2E flows + manual UX walkthrough. | **Planned** |
| **NFR-07** | Observability | Structured JSON logs, transfer duration, throughput, retry counts, chunk failures, and health endpoints. | Every transfer logs `transfer_id`, duration, `useful_bytes`, `redundant_bytes`, `retry_count`, and final status; `/health` and `/metrics` endpoints available. | Should Have | Log inspection during integration and fault-injection test runs. | **Partially implemented** (`logline()` timestamps + `TRANSFER_OK` stdout metrics exist; `redundant_bytes` and centralized metrics are missing.) |
| **NFR-08** | Availability & Recovery | Consistent DB/storage state across restarts, crash-safe atomic file/checkpoint updates, and reliable cleanup execution. | Restarting API or C++ engine restores `UPLOADING`/`PAUSED` sessions from PostgreSQL within `< 10s`; cleanup worker is idempotent across restarts. | Must Have | Container restart chaos test (`docker compose restart`) mid-transfer. | **Planned** |
| **NFR-09** | Portability & Deployment | Containerized deployment via Docker + Docker Compose, env-driven config, and pluggable `StorageService` (`LocalStorage` -> `CloudflareR2Storage`). | Entire stack starts locally with `docker compose up`; switching `STORAGE_PROVIDER=local|r2` requires zero changes to transfer business logic. | Must Have | Fresh-environment Docker Compose smoke test + storage adapter contract tests. | **Planned** (Current C++ code is POSIX/Linux-only with `Makefile`s, no Docker.) |

---

## 9. Requirements Traceability Matrix

| Requirement ID | Primary Component(s) | Key API / Protocol / Table | Primary Verification |
| :--- | :--- | :--- | :--- |
| `FR-01` – `FR-03` | React UI, API Server, C++ Engine, `StorageService` | `POST /api/transfers`, `transfers`, `transfer_files` | API & Playwright large-file/batch upload tests |
| `FR-04` – `FR-08` | C++ Transfer Engine, API Server, Redis, PostgreSQL | `PUT .../chunks/:idx`, `upload_sessions`, `file_chunks` | C++ unit tests + fault-injection & restart recovery tests |
| `FR-09` | React UI (WebCrypto), C++ Engine (SHA-256) | `POST .../complete`, `file_chunks.sha256`, `transfer_files.sha256` | Corrupted-chunk & bit-flip integration tests |
| `FR-10` – `FR-14` | API Server, Auth Module, PostgreSQL | `share_links`, `/api/shares/:token/*` | Auth/password/expiration/concurrency limit tests |
| `FR-15` – `FR-17` | API Server, `StorageService`, ZIP Service | `GET .../download`, `GET .../download-zip`, `Range` header | Byte-range resume & streaming ZIP memory tests |
| `FR-18` – `FR-20` | WebSocket Service, Redis Pub/Sub, React Dashboard | WS `/ws/transfers/:id`, `download_events`, `transfer_events` | E2E dashboard & WS telemetry tests |
| `FR-21`, `FR-24` | Background Cleanup Worker, `StorageService`, PostgreSQL | `transfers.expires_at`, `upload_sessions.last_activity_at` | Time-mocked expiration & abandoned cleanup tests |
| `FR-22` – `FR-23` | Auth Middleware, Rate Limiter (Redis), `StorageService` | `users`, `manage_token_hash`, UUID paths | Security penetration & traversal/rate-limit tests |
| `NFR-01` – `NFR-09` | Full Stack & Docker Compose | All modules + CI/CD | Benchmarks, chaos restarts, CI checks |

---

## 10. Assumptions & Constraints

1. **Zero-Cost-First Deployment:** Initial MVP targets a single VPS/Docker host with local disk storage before introducing Cloudflare R2 egress/storage or managed cloud services.
2. **Browser Capabilities:** Clients use modern browsers supporting HTML5 `File.slice()`, WebCrypto (`crypto.subtle.digest`), and WebSockets.
3. **Browser-to-C++ Bridging:** Because standard web browsers cannot open raw custom TCP sockets directly, browsers communicate over **HTTPS + WebSocket** to the Node.js API gateway, which streams/forwards chunk operations to the internal C++ transfer engine (detailed in `docs/SYSTEM_DESIGN.md` Section 7.6 & Open Decision #1–#2).
4. **Repository Integrity:** All references to existing behavior reflect direct inspection of `Part1/`, `Part2_Case1/`, `Part2_Case2/`, `Part2_Case2_Enhanced/`, `README.md`, and `Results/*.csv`.
