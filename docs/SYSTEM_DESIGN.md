# Relay — System Design & Architecture Specification

**Document Version:** 1.1.0  
**Date:** 2026-12-07  
**Status:** Refined Proposed Architecture (Separating Verified C++ Prototype from Planned Relay System)  
**Project Name:** Relay — *Transfer files. Not limitations.*

---

## Table of Contents

1. [Executive Summary & Foundation Assessment](#1-executive-summary--foundation-assessment)
2. [Existing C++ Implementation Audit & Redesign Rationale](#2-existing-c-implementation-audit--redesign-rationale)
3. [High-Level System Architecture & Development Environment](#3-high-level-system-architecture--development-environment)
4. [Component-Level Design](#4-component-level-design)
5. [Architecture & Workflow Diagrams](#5-architecture--workflow-diagrams)
6. [Filesystem & Database Consistency Protocol](#6-filesystem--database-consistency-protocol)
7. [Database Design (Proposed PostgreSQL Schema)](#7-database-design-proposed-postgresql-schema)
8. [REST API & Download Design (Proposed)](#8-rest-api--download-design-proposed)
9. [C++ Transfer Engine Design (Redesigned)](#9-c-transfer-engine-design-redesigned)
10. [C++ Internal Transfer Protocol Design](#10-c-internal-transfer-protocol-design)
11. [Storage & Future Streaming ZIP Architecture](#11-storage--future-streaming-zip-architecture)
12. [Security, Authentication & Abuse Prevention Architecture](#12-security-authentication--abuse-prevention-architecture)
13. [Testing & Benchmarking Strategy](#13-testing--benchmarking-strategy)
14. [Deployment Architecture](#14-deployment-architecture)
15. [Development Roadmap (Phases 1–7)](#15-development-roadmap-phases-17)
16. [Technical Limitations & Open Technical Decisions](#16-technical-limitations--open-technical-decisions)
17. [Glossary & References](#17-glossary--references)

---

## 1. Executive Summary & Foundation Assessment

**Relay** is a web-based temporary file-transfer platform powered by a custom **C++ transfer engine**. Unlike permanent cloud-storage platforms, Relay focuses on reliable, time-bounded file delivery (default **7 days** after upload verification) with zero registration friction for recipients and guest senders.

Relay builds conceptually on an existing Computer Networks C++17 TCP socket project in this repository ([Part1](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part1), [Part2_Case1](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part2_Case1), [Part2_Case2](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part2_Case2), [Part2_Case2_Enhanced](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part2_Case2_Enhanced)). That prototype demonstrates low-level POSIX TCP mechanics (`send_all`/`recv_exact`, `64 KiB` chunk framing, disk checkpointing, byte-offset resume, and multi-connection file distribution), **but it is a CLI server-to-client topic-download prototype—not the completed Relay transfer engine.**

This revised specification resolves key MVP architectural decisions:
- **Modular monolith + dedicated C++ engine service** (React + TypeScript, Node.js + TypeScript + Express, PostgreSQL, Local Filesystem, C++17/20 `relay-engine`, single Docker Compose stack).
- **Redis postponed** until Phase 6+ when distributed rate limiting, multi-instance coordination, or WebSocket fan-out justifies the operational overhead.
- **Single share link per transfer** in the initial release (with a schema that supports multiple links later without redesign).
- **Individual file downloads with HTTP `Range` (`206`) first**; streaming ZIP deferred to Phase 6.
- **Explicit crash-recovery, `fsync`, database, authentication, guest security, and C++ internal protocol contracts** so implementation can proceed without ambiguity.

---

## 2. Existing C++ Implementation Audit & Redesign Rationale

### 2.1 Verified Capabilities & Gaps in Existing Repository

| Area | Verified Existing Behavior in Repository | Identified Bugs / Gaps Requiring Redesign |
| :--- | :--- | :--- |
| **Transport & Framing** | POSIX IPv4 TCP sockets with `send_all()`, `recv_exact()`, `EINTR` handling, and `MSG_NOSIGNAL` (`common.hpp`). | `recv_line()` executes 1-byte `::recv(fd, &c, 1, 0)` syscalls; no `SO_RCVTIMEO`/`SO_SNDTIMEO` timeouts; Linux-only POSIX APIs. |
| **Concurrency** | `Part1` supports sequential or `--multithreaded` (`server_mt`); `Part2_*` spawn detached `std::thread` per client. | Unbounded `.detach()` threads (no worker pool/cap); global `rng_mutex` contention per `64 KiB` chunk; `Part1` shutdown handler races on `g_listener_fd`. |
| **Checkpointing & Resume** | `Part2_Case2` & `Enhanced` store `ServerSession`/`EnhancedSession` in `std::map` + atomic client `.checkpoint` rename + `seekg`/`seekp`. | Server restart wipes in-memory `server_sessions`; sessions are never evicted (memory leak); whitespace filenames break `split()` and `f >> fn`; lost `END` causes `BAD_SESSION` full restart. |
| **Parallelism** | `Part2_Case2_Enhanced` opens `1`–`32` TCP sockets and assigns whole files by `sorted_index % parts == part`. | **No sub-file parallelism:** a single large file uses only 1 TCP connection; small-file datasets suffer synchronous `CHECKPOINT`/`ACK` RTT per file. |
| **Integrity & Security** | `safe_name()` blocks `/`, `\`, `.`, `..` on `GET` and incoming `FILE` headers. | Missing `safe_name()` on `RESUME` (`topic` & `resume_file`); **zero SHA-256/CRC checksums**; no auth, TLS, or rate limiting. |
| **Repo Hygiene** | 4 independent folders + `Results/*.csv` + `README.md`. | `README.md` references missing `run_experiment.sh`, `results_template.csv`; `Part1/Makefile` references missing `test_part1.py`. |

### 2.2 Whole-File Partitioning (Existing) vs. Chunk-Based Parallelism (Planned)

In [Part2_Case2_Enhanced/server.cpp](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part2_Case2_Enhanced/server.cpp#L158-L165), parallelism operates at **file granularity**: sorted files are distributed via `i % parts == part`.

- **Why Whole-File Partitioning Is Unsuitable for Relay:**
  1. **Single Large File Bottleneck:** For a `1.8 GB` single file, `parts - 1` worker connections sit idle.
  2. **File Size Skew:** One `900 MB` file paired with nine `1 MB` files leaves one worker doing >99% of the work.
  3. **Index Drift:** Directory changes shift `i % parts` assignments across reconnects.
- **Why Chunk-Based Parallelism Fits Relay:**
  1. **Intra-File Parallelism:** Splitting large files into indexed `4 MiB` chunks enables concurrent multi-worker uploads on a single file (Phase 4).
  2. **Granular Fault Recovery:** A dropped connection affects only the in-flight chunk (`4 MiB`), not an entire file.
  3. **Dynamic Load Balancing:** Workers pull the next uncommitted chunk, avoiding straggler skew.

> [!NOTE]
> Chunk-based parallel uploads and the redesigned `relay-engine` are **planned** features (Phases 3–4) and do **not** exist in the repository.

---

## 3. High-Level System Architecture & Development Environment

### 3.1 Agreed Initial Architecture & Technology Stack

Relay follows a **modular monolith + dedicated C++ transfer-engine service** deployed via a single Docker Compose environment:

| Layer | Planned Technology (MVP) | Role & Scope Boundary |
| :--- | :--- | :--- |
| **Frontend** | React + TypeScript | Drag-and-drop UI, `File.slice()` chunking, client SHA-256 (WebCrypto), parallel upload scheduler, recipient download UI. |
| **Backend API** | Node.js + TypeScript + Express | HTTP APIs, authentication, validation, rate limiting (PostgreSQL/in-memory initially), transfer coordination, sharing, individual `Range` downloads, scheduled background cleanup. |
| **Transfer Engine** | C++17/20 Service (`relay-engine`) | Private internal service handling chunk ingestion, chunk SHA-256 verification, safe positioned temp writes, bounded worker pool, idempotency, durable checkpointing, file-level verification, and restart recovery. |
| **Database** | PostgreSQL | Source of truth for users, refresh sessions, transfers, files, chunk commit states, share links, download events, and audit logs. |
| **File Storage** | Local Filesystem (`LocalStorage`) | Persistent Docker volume (`tmp/` staging + `final/` immutable verified files). Abstracted via `StorageService` for Phase 7 `CloudflareR2Storage`. |
| **Deployment** | Docker + Docker Compose | Single-host Compose stack (`proxy`, `web`/`api`, `engine`, `postgres`). No Kubernetes or unnecessary microservices. |
| **Deferred (Phase 6+)** | Redis, WebSockets, Streaming ZIP | **Postponed** until justified by real-time/multi-instance/archive requirements. |

### 3.2 Why Retain C++ (Without Unproven Performance Claims)

- **Clear Separation of Responsibilities:** Node.js owns external HTTPS/REST, authentication, database transactions, and sharing policies; `relay-engine` (C++) owns low-level binary framing, positioned file I/O (`pwrite`), explicit `fdatasync`/checkpoint durability, bounded native worker threads, and OpenSSL `EVP_sha256` verification.
- **No Assumed Speedup:** Retaining C++ does **not** automatically make Relay faster than Node.js—especially since browsers still upload over HTTPS through Node.js before reaching `relay-engine`. Any throughput, CPU, or memory advantage must be empirically proven in Phase 6 benchmarks against a pure Node.js streaming baseline (Section 13.2).

### 3.3 Development Environment (Windows Host + Portable Engine Interfaces)

The original Computer Networks prototypes remain POSIX-specific and are unchanged. The new `relay-engine` TCP transport isolates Winsock2 and POSIX socket operations behind a platform-neutral C++ interface. Phase 4.3 adds the bounded application-level chunk protocol and session model; Phase 4.4 adds staging files and SHA-256; Phase 4.4.1 adds duplicate stored-range verification and coordinated abort/expiry lifecycle. Earlier phases built on native Windows with MSYS2 UCRT64, but the current Phase 4.4.1 source has not yet been verified by a successful build in this environment. The Linux implementation remains unverified.

The broader deployment topology in this document still describes Linux/container deployment and a private Unix Domain Socket as the preferred internal production transport. The current engine is synchronous and unauthenticated, with loopback TCP, in-memory sessions, and local staging files. It does not replace the future UDS/authenticated transport decision and must not receive backend requests before authentication is implemented.

---

## 4. Component-Level Design

1. **Frontend (React + TypeScript):** Manages file selection, client-side chunk slicing, WebCrypto SHA-256 calculation, sequential (Phase 2/3) and parallel (Phase 4) upload scheduling, pause/resume/cancel actions, secure guest management session handoff, and recipient download UI.
2. **API Server (Node.js + TypeScript + Express):** Exposes REST endpoints, validates payloads (Zod), enforces quotas/rate limits, executes PostgreSQL transactions, bridges chunk streams to `relay-engine` over a private UDS/TCP protocol, and serves individual file downloads with HTTP `Range` support.
3. **Authentication Module (inside API Server):** Handles user registration/login, Argon2id password hashing, short-lived access JWTs, rotating refresh tokens (`user_sessions`), CSRF checks, and guest management session cookies.
4. **Transfer Coordination Service (inside API Server):** Enforces guest/registered limits, orchestrates `transfers` <-> `upload_sessions` <-> `share_links` lifecycles, and reconciles chunk status with `relay-engine`.
5. **C++ Transfer Engine (`relay-engine`):** Separate internal daemon/container exposing a binary framed protocol over UDS (or authenticated localhost TCP). Owns bounded `WorkerPool`, `ChunkLockTable`, `BufferedSocket`, `pwrite` + `fdatasync` staging, `.ckpt` journal, and OpenSSL `EVP_sha256` verification.
6. **Storage Adapter (`StorageService`):** Interface implemented by `LocalStorage` (MVP) and `CloudflareR2Storage` (Phase 7). Files on disk use UUID `storage_key`s, never raw user filenames.
7. **PostgreSQL Database:** Stores durable metadata, chunk commit states, share links, user sessions, and audit trails.
8. **Background Cleanup Task (inside Backend Deployment):** Runs on a scheduled interval (`setInterval` / `node-cron` with Postgres advisory lock `pg_try_advisory_lock` to prevent overlapping runs) for expired transfers and abandoned incomplete uploads. Can be split into a standalone worker process later if load requires.
9. **Deferred Phase 6 Components (Not in Initial MVP):**
   - **Redis:** Added only when multi-instance rate limiting, shared progress caching, or WS Pub/Sub fan-out is needed.
   - **WebSocket Gateway:** Added for live multi-stream push telemetry (initial phases use HTTP chunk responses + polling).
   - **Streaming ZIP Service:** Added in Phase 6 with backpressure, filename deduplication, and disconnect cleanup.

---

## 5. Architecture & Workflow Diagrams

### 5.1 High-Level Architecture Diagram (Initial MVP — Phases 1–5)

```mermaid
flowchart TB
    User["Sender / Recipient Browser<br/>(React + TypeScript)"]
    Proxy["Reverse Proxy (Nginx / Caddy)<br/>HTTPS Termination + Security Headers"]
    API["Node.js + Express Modular Monolith<br/>(REST API, Auth, Range Downloads, Scheduled Cleanup)"]
    Engine["C++ Transfer Engine (relay-engine)<br/>Bounded Worker Pool + SHA-256 + Checkpoint Journal"]
    PG[("PostgreSQL<br/>Metadata, Sessions, Chunk State")]
    VOL[("Persistent Local Storage<br/>/data/relay_storage (tmp/ & final/)")]

    User <-->|"HTTPS (REST + Chunk Upload + Range Download)"| Proxy
    Proxy <-->|"HTTP"| API
    API <-->|"Private Binary Framed UDS / Local TCP"| Engine
    API <-->|"SQL (pg)"| PG
    Engine <-->|"Positioned Chunk Writes & Verification"| VOL
    API -->|"Stream Verified Files (Range Reads & Cleanup)"| VOL
```

### 5.2 Component Interaction Diagram (Phase 3–4 Engine Path)

```mermaid
flowchart LR
    UI["React Chunk Scheduler"] -->|"1. POST /api/transfers"| API["Transfer Coordinator"]
    API -->|"2. Quota & Disk Check"| PG[("PostgreSQL")]
    UI -->|"3. PUT .../chunks/:idx"| API
    API -->|"4. CHUNK_PUT (UDS/TCP)"| ENG["C++ relay-engine"]
    ENG -->|"5. Verify SHA-256 + pwrite + fdatasync + .ckpt"| DISK["Local Temp (.part + .ckpt)"]
    ENG -->|"6. CHUNK_ACK"| API
    API -->|"7. Mark file_chunks COMMITTED"| PG
    API -->|"8. 200 OK (chunk_committed)"| UI
```

### 5.3 Upload & Verification Sequence Diagram (Consistent Commit Order)

```mermaid
sequenceDiagram
    autonumber
    actor Sender
    participant UI as React Frontend
    participant API as Node.js API
    participant DB as PostgreSQL
    participant CPP as C++ relay-engine
    participant Disk as Local Storage

    Sender->>UI: Drop files (within quota)
    UI->>API: POST /api/transfers (file metadata, optional link settings)
    API->>API: Check free disk space & rate limits
    API->>DB: Tx: Insert transfers + transfer_files + upload_sessions + share_links (inactive until READY)
    API-->>UI: 201 Created (transfer_id, session_id, manage_token, chunk_size)

    Note over UI,CPP: Phase 3: Sequential chunks -> Phase 4: Parallel N workers
    loop For each chunk (index, offset, size)
        UI->>UI: File.slice() + WebCrypto SHA-256
        UI->>API: PUT /api/transfers/:id/files/:fid/chunks/:idx (X-Chunk-SHA256 + bytes)
        API->>CPP: CHUNK_PUT(file_id, idx, offset, sha256, bytes)
        CPP->>CPP: Validate bounds & compute SHA-256(bytes)
        CPP->>Disk: pwrite(.part) + fdatasync(fd) + append .ckpt + fdatasync(ckpt)
        CPP-->>API: CHUNK_ACK(idx, COMMITTED)
        API->>DB: UPDATE/UPSERT file_chunks SET status='COMMITTED', committed_at=NOW()
        API-->>UI: 200 OK
    end

    UI->>API: POST /api/transfers/:id/complete (declared file_sha256s)
    API->>CPP: FINALIZE_FILE(transfer_id, file_id, expected_sha256)
    CPP->>Disk: Stream-read .part -> compute full SHA-256 -> atomic rename to final/
    CPP-->>API: FINAL_ACK(verified_sha256)
    API->>DB: Tx: transfer=READY, verified_at=NOW(), expires_at=NOW()+ttl, session=COMPLETED
    API-->>UI: 200 OK (share_url, expires_at)
```

### 5.4 Download Sequence Diagram (MVP Individual Range & Phase 6 ZIP)

```mermaid
sequenceDiagram
    autonumber
    actor Recipient
    participant UI as React Share Page
    participant API as Node.js API
    participant DB as PostgreSQL
    participant Store as LocalStorage

    Recipient->>UI: Open /d/<token>
    UI->>API: GET /api/shares/:token
    API->>DB: Validate token_hash, transfer.status='READY', not expired, not revoked, limit not hit
    alt Password Protected
        API-->>UI: 200 { password_required: true }
        Recipient->>UI: Submit password
        UI->>API: POST /api/shares/:token/verify-password
        API-->>UI: 200 + HttpOnly Download Auth Cookie / Short-lived Token
    else Public Link
        API-->>UI: 200 { files[], expires_at }
    end

    Note over Recipient,Store: Initial MVP (Phases 2–5): Individual File Download + HTTP Range
    Recipient->>API: GET /api/shares/:token/files/:fid/download (optional Range: bytes=start-end)
    API->>DB: Validate auth & reserve/record download slot (deduped by download_session)
    API->>Store: OpenReadStream(storage_key, start, end)
    Store-->>API: File byte stream
    API-->>Recipient: 200 OK or 206 Partial Content (Accept-Ranges: bytes, Content-Range)

    Note over Recipient,Store: Later Extension (Phase 6): Streaming ZIP Download
    Recipient->>API: GET /api/shares/:token/download-zip
    API->>Store: Stream files sequentially with deduplicated safe entry names & backpressure
    API-->>Recipient: Streamed application/zip (aborts cleanly on client disconnect)
```

### 5.5 Pause, Resume & Crash-Recovery Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    actor Sender
    participant UI as React Frontend
    participant API as Node.js API
    participant DB as PostgreSQL
    participant CPP as C++ relay-engine

    Sender->>UI: Click Pause (or network/server drops mid-upload)
    UI->>API: POST /api/transfers/:id/pause
    API->>DB: UPDATE upload_sessions SET status='PAUSED'
    API-->>UI: 200 OK { status: "PAUSED" }

    Note over Sender,CPP: Later: Sender resumes (even after server/engine restart)
    Sender->>UI: Click Resume
    UI->>API: POST /api/transfers/:id/resume
    API->>CPP: STATUS_QUERY(transfer_id, file_id)
    CPP->>CPP: Load .ckpt journal & verify .part file size
    CPP-->>API: Committed chunk bitmap on disk
    API->>DB: Reconcile (demote any PG row missing from engine bitmap; promote verified disk chunks)
    API-->>UI: 200 OK { status: "ACTIVE", missing_chunks: [...] }
    UI->>API: Upload only missing_chunks
```

### 5.6 Failed-Chunk Retry & Idempotency Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    participant UI as React Upload Worker
    participant API as Node.js API
    participant DB as PostgreSQL
    participant CPP as C++ relay-engine

    UI->>API: PUT .../chunks/42 (X-Chunk-SHA256=H1)
    alt Case A: Corruption in transit or mid-pwrite crash
        API->>CPP: CHUNK_PUT(42, H1, bytes)
        CPP-->>API: ERR_CHECKSUM_MISMATCH (or connection drops before CHUNK_ACK)
        API-->>UI: 422 / 503
    else Case B: Engine ACKed & PG committed, but HTTP response lost
        CPP-->>API: CHUNK_ACK(42)
        API->>DB: file_chunks(42) = COMMITTED
        Note over API,UI: Client socket drops before receiving 200 OK
    end

    UI->>UI: Wait exponential backoff + jitter
    UI->>API: Retry PUT .../chunks/42 (X-Chunk-SHA256=H1)
    API->>DB: Check file_chunks(42)
    alt Already COMMITTED in PG with matching H1
        API-->>UI: 200 OK { idempotent: true }
    else Not yet COMMITTED in PG
        API->>CPP: CHUNK_PUT(42, H1, bytes)
        CPP->>CPP: Re-verify / deduplicate via .ckpt + fdatasync
        CPP-->>API: CHUNK_ACK(42)
        API->>DB: Mark file_chunks(42) COMMITTED
        API-->>UI: 200 OK
    end
```

### 5.7 Expiration & Cleanup Sequence Diagram (Scheduled Task inside Backend)

> [!NOTE]
> The diagram below describes the earlier target architecture. The current Phase 3 implementation uses the existing one-file `transfers`/`transfer_files` schema and local `tmp/` + `final/` directories; it does not use `upload_sessions`, transfer directories, or a `PURGED` status.

```mermaid
sequenceDiagram
    autonumber
    participant Scheduler as Backend Cleanup Job (pg_try_advisory_lock)
    participant DB as PostgreSQL
    participant Store as LocalStorage

    Scheduler->>DB: Acquire advisory lock (skip if already running)
    par Sweep 1: Expired / Deleted / Revoked Ready Transfers
        Scheduler->>DB: SELECT transfers WHERE status IN ('READY','REVOKED') AND expires_at <= NOW() LIMIT 50
        loop Each expired transfer
            Scheduler->>Store: DeleteTransferDirectory(transfer_id)
            Store-->>Scheduler: Confirmed deleted (or ENOENT)
            Scheduler->>DB: UPDATE transfers SET status='PURGED', purged_at=NOW(); INSERT transfer_events('PURGED')
        end
    and Sweep 2: Abandoned Incomplete Uploads
        Scheduler->>DB: SELECT upload_sessions WHERE status IN ('ACTIVE','PAUSED') AND incomplete_expires_at <= NOW() LIMIT 50
        loop Each abandoned upload
            Scheduler->>Store: DeleteTempDirectory(transfer_id)
            Scheduler->>DB: UPDATE upload_sessions SET status='ABANDONED'; transfers SET status='PURGED', purged_at=NOW()
        end
    end
    Scheduler->>DB: Release advisory lock
```

### 5.8 Guest Upload & Secure Management Workflow

```mermaid
flowchart TD
    A["Guest opens Relay"] --> B["Select <= 10 files, <= 1 GB total"]
    B --> C["POST /api/transfers (no user account)"]
    C --> D["Server generates 256-bit manage_token (stores SHA-256 hash in transfers)<br/>+ issues HttpOnly management session cookie for current browser"]
    D --> E["Upload chunks -> C++ Engine verifies SHA-256 & commits"]
    E --> F["Transfer READY -> Share URL + Copyable Management URL (#manage_token in URL fragment)"]
    F --> G["Later visit via #manage_token: frontend immediately POSTs token to<br/>/api/transfers/:id/manage-session -> strips fragment -> sets HttpOnly cookie"]
```

### 5.9 Registered User Workflow

```mermaid
flowchart TD
    A["Register / Login (Argon2id + Access JWT + Rotating Refresh Cookie)"] --> B["Dashboard: Active, Expired & Revoked Transfers"]
    B --> C["Start Upload (<= 20 files, <= 2 GB, up to 3 simultaneous)"]
    C --> D["Chunked Upload + Pause/Resume + Final SHA-256"]
    D --> E["Single Share Link Generated (Optional Password / Download Limit / Custom TTL)"]
    E --> F["Monitor Download Count, Revoke Link, or Delete Transfer Early"]
```

### 5.10 Deployment Architecture Diagram (MVP Docker Compose vs. Phase 7 R2)

```mermaid
flowchart TB
    subgraph Compose["Single-Host Docker Compose (Phases 1–6)"]
        PROXY["Nginx / Caddy Reverse Proxy<br/>(:443 HTTPS, Body & Rate Limits)"]
        WEB["React Static Frontend"]
        API["Node.js API Container<br/>(Express + Auth + Range Downloads + Cleanup Job)"]
        CPP["C++ relay-engine Container<br/>(UDS / Internal TCP + Worker Pool)"]
        PG[("PostgreSQL 16 Container<br/>(pgdata volume)")]
        VOL[("Shared Local Storage Volume<br/>/data/relay_storage")]

        PROXY --> WEB
        PROXY --> API
        API <-->|"UDS socket (/var/run/relay/engine.sock)"| CPP
        API --> PG
        API --> VOL
        CPP --> VOL
    end

    subgraph Future["Phase 6–7 Optional Extensions"]
        RD[("Redis<br/>(Phase 6+ Only If Needed)")]
        R2[("Cloudflare R2 Bucket<br/>(Phase 7 StorageService Adapter)")]
        API -.-> RD
        API -.-> R2
    end
```

---

## 6. Filesystem & Database Consistency Protocol

To prevent split-brain corruption between disk bytes, the C++ engine checkpoint journal, and PostgreSQL, Relay enforces a strict **Storage-First Commit Order** and **Startup Reconciliation Protocol**.

### 6.1 Core Durability Principles (No Casual `pwrite()` Myths)
- **`pwrite()` is NOT atomic across crashes:** While `pwrite(fd, buf, len, offset)` avoids shared file-cursor races between worker threads, the OS kernel buffers writes in the page cache and may write partial sectors/pages if power fails or the process crashes mid-syscall (`SIGKILL` / `ENOSPC`).
- **Source-of-Truth Rule:** **Data is never considered committed until it is verified by SHA-256, flushed to physical storage (`fdatasync`), and recorded in the engine's checkpoint journal BEFORE PostgreSQL marks the chunk `COMMITTED`.**
- **Two-Layer Persistence:**
  1. **C++ Engine (Physical Durability):**
     - Validates chunk bounds (`offset == chunk_index * chunk_size`, `offset + size <= file_size`) and computes `EVP_sha256` in memory *before* writing to disk.
     - Acquires per-chunk mutex in `ChunkLockTable` (`(file_id, chunk_index)`).
     - Calls `pwrite()` to `<tmp_dir>/<file_id>.part`, followed by `fdatasync(part_fd)` (or `fsync` on new file creation/directory entry).
     - Appends a fixed-size binary record `{ magic, file_id, chunk_index, offset, size, sha256, crc32 }` to `<tmp_dir>/<transfer_id>.ckpt` and calls `fdatasync(ckpt_fd)` (or batched group-commit flush within bounded `<= 50 ms` window before sending `CHUNK_ACK`).
     - Returns `CHUNK_ACK` to Node.js **only after** `.part` and `.ckpt` are durable.
  2. **PostgreSQL (`file_chunks`):**
     - Node.js updates `file_chunks.status = 'COMMITTED'` **only after** receiving `CHUNK_ACK` from `relay-engine`.

### 6.2 Handling All 5 Failure Scenarios

| # | Failure Scenario | What Happens & How Consistency Is Guaranteed |
| :- | :--- | :--- |
| **1** | **C++ writes & `fdatasync`s chunk, Node.js crashes before updating PostgreSQL** | `.ckpt` has the valid record, while PostgreSQL still shows `file_chunks.status = 'PENDING'`. On client retry or `POST /resume`, Node.js calls `STATUS_QUERY` on `relay-engine`. Either: (a) reconciliation promotes PG to `COMMITTED` if the chunk is in `.ckpt`, or (b) client re-uploads the chunk and `relay-engine` detects the valid `.ckpt` entry (matching SHA-256), skips disk rewrite, returns `ALREADY_COMMITTED`, and Node.js updates PG to `COMMITTED`. |
| **2** | **PostgreSQL records `COMMITTED`, but file data is not durable** | **Prevented by protocol:** Node.js never sets `COMMITTED` prior to `CHUNK_ACK` (which follows `fdatasync`). Furthermore, `FINALIZE_FILE` re-reads the entire `.part` file from disk and verifies the whole-file SHA-256 before moving it to `final/`, catching any latent filesystem corruption. |
| **3** | **C++ engine crashes mid-`pwrite()`** | Because the crash occurs before `.ckpt` append and before `CHUNK_ACK`, neither `.ckpt` nor PostgreSQL marks the chunk `COMMITTED`. Partial/torn bytes at that chunk's offset are treated as uncommitted garbage and cleanly overwritten when the client retries that `chunk_index`. |
| **4** | **Client retries chunk after losing HTTP `200` ACK** | Node.js checks PostgreSQL first: if `file_chunks` is already `COMMITTED` with matching `X-Chunk-SHA256`, it returns `200 OK { idempotent: true }` without touching disk. If PG is still `PENDING`, it forwards to `relay-engine`, whose `.ckpt` + `ChunkLockTable` deduplicates the write. |
| **5** | **Engine or API restarts while uploads are active** | On startup (and on `/resume`), Node.js queries active `upload_sessions` and issues `STATUS_QUERY` to `relay-engine`. `relay-engine` validates `.ckpt` CRC32 records (discarding any torn tail entry) and verifies `.part` file size >= highest committed `offset + size`. Any PG chunk marked `COMMITTED` that is missing from `.ckpt` (e.g. disk rollback) is demoted back to `PENDING` so the client re-uploads it. |

### 6.3 Implemented Phase 3 Recovery and Cleanup

The current backend has a lightweight in-process worker that runs once at startup and then at `CLEANUP_INTERVAL_MS` (default five minutes). A local promise guard prevents overlapping runs in one process. A PostgreSQL session advisory lock prevents another backend instance from running the same sweep. The worker does not block API request handling.

- Uploads first commit `UPLOADING` metadata and a UUID `storage_key`, then write to `storage/tmp/<key>.part`. The upload updates its state to `VERIFYING` after the stream completes, verifies size and SHA-256, renames the file into `storage/final/<key>`, and only then marks the transfer `READY`.
- Transfers left in `UPLOADING` or `VERIFYING` with `updated_at` older than `INCOMPLETE_UPLOAD_TIMEOUT_MS` (default 24 hours) are atomically marked `FAILED` with their file rows. The upload stream and stored-file verification refresh `updated_at` at most every 30 seconds while bytes are making progress. The configured timeout must exceed the maximum upload request timeout. Storage deletion follows the database state change; failed deletions are retried from the retained failed metadata on later runs.
- Expired `READY` transfers are selected in bounded batches. The worker deletes only files addressed by validated UUID storage keys. It removes the transfer row (and cascading share-link rows) only after filesystem deletion succeeds. Expiration is enforced by download queries even if physical deletion is delayed.
- For a non-expired `READY` transfer, a missing, non-regular, or size-mismatched final file changes the transfer and completed file row to `FAILED`. A filesystem permission/I/O error is not treated as proof of a missing file: the row and file are preserved and retried.
- The worker compares a successful PostgreSQL metadata snapshot with a local storage inventory. Old `.part` and final UUID files with no database reference are removed after the same timeout grace. Recent orphan-looking files are skipped to avoid racing filesystem activity. Non-UUID entries, directories, and symlinks are ignored; cleanup never follows a symlink. Storage directories are checked against the configured root before reads, writes, inventory, or deletion.
- If PostgreSQL cannot provide the required metadata snapshot, the orphan inventory sweep is skipped. Individual cleanup failures are logged using safe error codes and summary counts (`scanned`, `recovered`, `deleted`, `skipped`, `failed`); tokens, file contents, and absolute paths are not logged.

Filesystem deletion is idempotent. If the process stops after a stale upload is marked `FAILED`, a later run retries deleting its key. For an expired transfer, the file is removed before the database row: if the process stops between those steps, the expired transfer and share links remain in PostgreSQL but downloads already reject them; the next run treats the missing file as success and removes the metadata. If a database operation fails before a filesystem delete, that delete is not attempted. There is no permanent cleanup audit table; failed transfer metadata is retained, while expired transfer rows and their share links are deleted after successful physical cleanup.

The worker reads expired transfers in 100-row keyset pages so a repeatedly failing old row does not starve later rows. It uses the current local filesystem adapter and one-file schema. It does not yet provide distributed leases beyond PostgreSQL advisory locking, quarantine, deletion audit records, or disk-capacity policy. Symlinks and unrecognized entries are left in place for operator inspection.

---

## 7. Database Design (Proposed PostgreSQL Schema)

> [!NOTE]
> The full schema below remains the proposed MVP design. Applied migration `003_create_transfers.sql` implements one-file transfer metadata; migration `004_create_share_links.sql` adds nullable guest management-token hashes and the single-link `share_links` table. Users, sessions, chunks, and download-event tables remain future work. The schema is designed for one active link per transfer.

### 7.1 Separate Entity Lifecycles

1. **Transfer Lifecycle (`transfers.status`):**
   `INITIATED` -> `UPLOADING` <-> `PAUSED` -> `VERIFYING` -> `READY` -> (`REVOKED` | `EXPIRED`) -> `PURGED` (or `FAILED` / `CANCELLED` -> `PURGED`).
   - The **7-day expiration timer (`expires_at`) starts ONLY when `status` enters `READY`** (`verified_at + ttl_seconds`).
2. **Upload Session Lifecycle (`upload_sessions.status`):**
   `ACTIVE` <-> `PAUSED` -> `COMPLETED` (or `FAILED` / `CANCELLED` / `ABANDONED`).
   - Governed by `incomplete_expires_at` (e.g., `last_activity_at + 24 hours`), completely independent from the 7-day post-verification transfer TTL.
3. **Share Link Lifecycle (`share_links`):**
   - Initially **inactive** while `transfers.status != 'READY'`.
   - Active when `transfers.status == 'READY'`, `revoked_at IS NULL`, `(expires_at IS NULL OR expires_at > NOW())`, and `(max_downloads IS NULL OR download_count < max_downloads)`.
   - Revoking a share link (`share_links.revoked_at = NOW()`) blocks downloads immediately without necessarily purging files until scheduled cleanup or explicit transfer deletion.

### 7.2 Entity-Relationship Diagram

```mermaid
erDiagram
    users ||--o{ user_sessions : "authenticates via"
    users ||--o{ transfers : "owns (nullable for guests)"
    transfers ||--|{ transfer_files : "contains"
    transfers ||--o| upload_sessions : "tracked by"
    transfer_files ||--o{ file_chunks : "divided into"
    transfers ||--o{ share_links : "shared via (1 in MVP)"
    share_links ||--o{ download_events : "logs & deduplicates"
    transfers ||--o{ transfer_events : "audits"

    users {
        uuid id PK
        varchar email UK
        text password_hash
        boolean is_active
        timestamptz created_at
        timestamptz updated_at
    }
    user_sessions {
        uuid id PK
        uuid user_id FK
        uuid family_id
        char refresh_token_hash UK
        timestamptz expires_at
        timestamptz revoked_at
        uuid replaced_by_id
        timestamptz created_at
        timestamptz updated_at
    }
    transfers {
        uuid id PK
        uuid owner_user_id FK
        char manage_token_hash
        varchar status
        bigint total_size_bytes
        int file_count
        int ttl_seconds
        varchar failure_code
        text failure_reason
        jsonb diagnostic_meta
        timestamptz verified_at
        timestamptz expires_at
        timestamptz purged_at
        timestamptz created_at
        timestamptz updated_at
    }
    transfer_files {
        uuid id PK
        uuid transfer_id FK
        varchar original_name
        varchar storage_key UK
        varchar mime_type
        bigint size_bytes
        char sha256
        int total_chunks
        varchar status
        timestamptz created_at
        timestamptz updated_at
    }
    upload_sessions {
        uuid id PK
        uuid transfer_id FK
        int chunk_size_bytes
        int max_parallel_workers
        varchar status
        timestamptz last_activity_at
        timestamptz incomplete_expires_at
        timestamptz created_at
        timestamptz updated_at
    }
    file_chunks {
        uuid file_id PK,FK
        int chunk_index PK
        bigint offset_bytes
        int size_bytes
        char sha256
        varchar status
        int retry_count
        timestamptz committed_at
        timestamptz updated_at
    }
    share_links {
        uuid id PK
        uuid transfer_id FK
        char token_hash UK
        text password_hash
        int max_downloads
        int download_count
        timestamptz expires_at
        timestamptz revoked_at
        timestamptz created_at
        timestamptz updated_at
    }
    download_events {
        uuid id PK
        uuid share_link_id FK
        uuid transfer_file_id FK
        uuid download_session_id
        varchar download_type
        varchar status
        bigint bytes_served
        char client_ip_hash
        timestamptz created_at
        timestamptz updated_at
    }
    transfer_events {
        bigserial id PK
        uuid transfer_id FK
        uuid transfer_ref
        varchar event_type
        jsonb metadata
        timestamptz created_at
    }
```

### 7.3 Refined Table Specifications

1. **`users`**: `id` (`UUID PK`), `email` (`VARCHAR(255) NOT NULL UNIQUE`), `password_hash` (`TEXT NOT NULL`), `is_active` (`BOOLEAN NOT NULL DEFAULT TRUE`), `created_at`, `updated_at` (`TIMESTAMPTZ NOT NULL DEFAULT NOW()`). Index: `UNIQUE (LOWER(email))`.
2. **`user_sessions`** *(New — Required for Refresh Rotation & Revocation)*:
   - `id` (`UUID PK`), `user_id` (`UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE`), `family_id` (`UUID NOT NULL`), `refresh_token_hash` (`CHAR(64) NOT NULL UNIQUE`), `expires_at` (`TIMESTAMPTZ NOT NULL`), `revoked_at` (`TIMESTAMPTZ NULL`), `replaced_by_id` (`UUID NULL REFERENCES user_sessions(id) ON DELETE SET NULL`), `created_at`, `updated_at`.
   - Indexes: `(user_id, revoked_at)`, `(family_id)`. Supports refresh token reuse detection, logout, and password-change bulk revocation (`UPDATE user_sessions SET revoked_at = NOW() WHERE user_id = $1 AND revoked_at IS NULL`).
3. **`transfers`**:
   - `id` (`UUID PK`), `owner_user_id` (`UUID NULL REFERENCES users(id) ON DELETE SET NULL`), `manage_token_hash` (`CHAR(64) NULL`), `status` (`VARCHAR(24) NOT NULL`), `total_size_bytes` (`BIGINT NOT NULL CHECK (total_size_bytes >= 0)`), `file_count` (`INT NOT NULL CHECK (file_count > 0)`), `ttl_seconds` (`INT NOT NULL DEFAULT 604800 CHECK (ttl_seconds > 0)`), `failure_code` (`VARCHAR(64) NULL`), `failure_reason` (`TEXT NULL`), `diagnostic_meta` (`JSONB NOT NULL DEFAULT '{}'`), `verified_at` (`TIMESTAMPTZ NULL`), `expires_at` (`TIMESTAMPTZ NULL`), `purged_at` (`TIMESTAMPTZ NULL`), `created_at`, `updated_at`.
   - Constraint: `CHECK ((owner_user_id IS NOT NULL) OR (manage_token_hash IS NOT NULL))`.
   - Indexes: `(owner_user_id, created_at DESC)`, `(status, expires_at)`, `(manage_token_hash)`.
4. **`transfer_files`**:
   - `id` (`UUID PK`), `transfer_id` (`UUID NOT NULL REFERENCES transfers(id) ON DELETE CASCADE`), `original_name` (`VARCHAR(255) NOT NULL`), `storage_key` (`VARCHAR(512) NOT NULL UNIQUE`), `mime_type` (`VARCHAR(128)`), `size_bytes` (`BIGINT NOT NULL CHECK (size_bytes >= 0)`), `sha256` (`CHAR(64) NULL`), `total_chunks` (`INT NOT NULL CHECK ((size_bytes = 0 AND total_chunks = 0) OR (size_bytes > 0 AND total_chunks > 0))`), `status` (`VARCHAR(20) NOT NULL`), `created_at`, `updated_at`.
   - **Zero-Byte Files:** `size_bytes = 0` enforces `total_chunks = 0`, writes 0 `file_chunks` rows, and verifies SHA-256 = empty-input digest (`e3b0c442...`).
5. **`upload_sessions`**:
   - `id` (`UUID PK`), `transfer_id` (`UUID NOT NULL UNIQUE REFERENCES transfers(id) ON DELETE CASCADE`), `chunk_size_bytes` (`INT NOT NULL CHECK (chunk_size_bytes > 0)`), `max_parallel_workers` (`INT NOT NULL CHECK (max_parallel_workers BETWEEN 1 AND 16)`), `status` (`VARCHAR(20) NOT NULL`), `last_activity_at` (`TIMESTAMPTZ NOT NULL DEFAULT NOW()`), `incomplete_expires_at` (`TIMESTAMPTZ NOT NULL`), `created_at`, `updated_at`.
6. **`file_chunks`**:
   - `file_id` (`UUID NOT NULL REFERENCES transfer_files(id) ON DELETE CASCADE`), `chunk_index` (`INT NOT NULL CHECK (chunk_index >= 0)`), `offset_bytes` (`BIGINT NOT NULL CHECK (offset_bytes >= 0)`), `size_bytes` (`INT NOT NULL CHECK (size_bytes > 0)`), `sha256` (`CHAR(64) NOT NULL`), `status` (`VARCHAR(16) NOT NULL` — `PENDING`, `COMMITTED`, `FAILED`), `retry_count` (`INT NOT NULL DEFAULT 0 CHECK (retry_count >= 0)`), `committed_at` (`TIMESTAMPTZ NULL`), `updated_at`.
   - `PRIMARY KEY (file_id, chunk_index)`, `UNIQUE (file_id, offset_bytes)`. Index: `(file_id, status)`.
7. **`share_links`**:
   - `id` (`UUID PK`), `transfer_id` (`UUID NOT NULL REFERENCES transfers(id) ON DELETE CASCADE`), `token_hash` (`CHAR(64) NOT NULL UNIQUE`), `password_hash` (`TEXT NULL`), `max_downloads` (`INT NULL CHECK (max_downloads > 0)`), `download_count` (`INT NOT NULL DEFAULT 0 CHECK (download_count >= 0)`), `expires_at` (`TIMESTAMPTZ NULL`), `revoked_at` (`TIMESTAMPTZ NULL`), `created_at`, `updated_at`.
   - **MVP Single-Link Constraint:** Add partial unique index `CREATE UNIQUE INDEX uq_share_links_one_active_per_transfer ON share_links(transfer_id) WHERE revoked_at IS NULL;` (or `UNIQUE (transfer_id)` in MVP). Easily relaxed later for multi-link support without altering tables!
   - **Expiration Rule:** Effective expiration is `LEAST(transfers.expires_at, share_links.expires_at)` (when `share_links.expires_at IS NOT NULL`).
   - **Download Limit Concurrency & Reservation:** When a recipient starts a download without a `download_session_id` (new download), a transaction atomically checks & reserves a slot:
     ```sql
     UPDATE share_links sl
     SET download_count = sl.download_count + 1, updated_at = NOW()
     FROM transfers t
     WHERE sl.transfer_id = t.id AND sl.id = $1
       AND t.status = 'READY' AND sl.revoked_at IS NULL
       AND t.expires_at > NOW() AND (sl.expires_at IS NULL OR sl.expires_at > NOW())
       AND (sl.max_downloads IS NULL OR sl.download_count < sl.max_downloads)
     RETURNING sl.download_count;
     ```
     A signed `download_session_id` is recorded in `download_events` and returned in a short-lived cookie/token so subsequent HTTP `Range` requests for the *same* download session do **not** increment `download_count` multiple times.
8. **`download_events`**:
   - `id` (`UUID PK`), `share_link_id` (`UUID NOT NULL REFERENCES share_links(id) ON DELETE CASCADE`), `transfer_file_id` (`UUID NULL REFERENCES transfer_files(id) ON DELETE SET NULL`), `download_session_id` (`UUID NOT NULL`), `download_type` (`VARCHAR(16) NOT NULL`), `status` (`VARCHAR(16) NOT NULL` — `RESERVED`, `COMPLETED`, `INTERRUPTED`), `bytes_served` (`BIGINT NOT NULL DEFAULT 0`), `client_ip_hash` (`CHAR(64) NULL`), `created_at`, `updated_at`.
9. **`transfer_events`** *(Audit Survival)*:
   - `id` (`BIGSERIAL PK`), `transfer_id` (`UUID NULL REFERENCES transfers(id) ON DELETE SET NULL`), `transfer_ref` (`UUID NOT NULL`), `event_type` (`VARCHAR(32) NOT NULL`), `metadata` (`JSONB NOT NULL DEFAULT '{}'`), `created_at` (`TIMESTAMPTZ NOT NULL DEFAULT NOW()`).
   - **Audit Retention Policy:** Because `transfers` rows transition to `PURGED` (retaining metadata shell) AND `transfer_id` uses `ON DELETE SET NULL` alongside `transfer_ref`, audit logs survive both physical file purging and future hard-deletion of expired transfer rows.

---

## 8. REST API & Download Design (Proposed)

> [!NOTE]
> All endpoints below are **proposed**. Auth modes: `Public`, `User JWT`, `Owner (User JWT or Guest Manage Cookie)`, `Share Auth (Share Token + optional Password Cookie)`.

| Module | Method & URL | Auth | Purpose |
| :--- | :--- | :--- | :--- |
| **Phase 1 Upload** | `POST /api/transfers/upload` | Public | Stream one multipart file to local storage, verify SHA-256, and persist transfer metadata; no sharing or download link is created yet. |
| **Phase 2 Sharing** | `POST /api/transfers/:transferId/share-links` | Bearer `manage_token` | Create one active share link; return its public URL once. |
| **Phase 2 Sharing** | `GET /api/transfers/:transferId/share-links` | Bearer `manage_token` | Inspect link status without returning token material. |
| **Phase 2 Sharing** | `DELETE /api/transfers/:transferId/share-links/:shareLinkId` | Bearer `manage_token` | Revoke the link idempotently. |
| **Phase 2 Recipient** | `GET /api/share/:token/info` | Public share token | Return shared filename, size, and expiry without storage identifiers. |
| **Phase 2 Download** | `GET` / `HEAD /api/share/:token` | Public share token | Stream the file with Range support; multi-range requests fall back to full-file `200`. |
| **Auth** | `POST /api/auth/register` | Public | Create user (`Argon2id`) |
| **Auth** | `POST /api/auth/login` | Public | Issue access JWT + rotating `HttpOnly` refresh cookie (`user_sessions`) |
| **Auth** | `POST /api/auth/refresh` | Refresh Cookie + CSRF | Rotate refresh token (reuse revokes entire `family_id`) |
| **Auth** | `POST /api/auth/logout` | Refresh Cookie + CSRF | Revoke current `user_sessions` row & clear cookie |
| **Account** | `GET /api/users/me` | User JWT | Fetch profile & active quota usage |
| **Account** | `PATCH /api/users/me/password` | User JWT | Update password & revoke all active `user_sessions` |
| **Guest Auth** | `POST /api/transfers/:id/manage-session` | Public (`manage_token` body) | Exchange `manage_token` for short-lived `HttpOnly` management session cookie |
| **Upload Init** | `POST /api/transfers` | Public / User JWT | Validate quotas & free disk space; create transfer, files, session & inactive share link |
| **Chunk Upload** | `PUT /api/transfers/:id/files/:fileId/chunks/:chunkIndex` | Owner | Stream chunk + `X-Chunk-SHA256` to `relay-engine`, then commit PG |
| **Chunk Status** | `GET /api/transfers/:id/chunks/status` | Owner | Reconciled committed/missing chunk indices |
| **Lifecycle** | `POST /api/transfers/:id/pause` / `resume` / `cancel` | Owner | Pause, resume (with engine reconciliation), or cancel & delete temp files |
| **Completion** | `POST /api/transfers/:id/complete` | Owner | Trigger `FINALIZE_FILE` SHA-256 verification; transition to `READY` |
| **Transfer** | `GET /api/transfers/:id` / `DELETE /api/transfers/:id` | Owner | Inspect transfer or manually delete early |
| **History** | `GET /api/users/me/transfers` | User JWT | Paginated user transfer history |
| **Sharing** | `PATCH /api/transfers/:id/share-link` | Owner | Configure password / download limit / TTL on the transfer's share link |
| **Sharing** | `POST /api/transfers/:id/revoke` | Owner | Revoke the transfer's sharing link (`revoked_at = NOW()`) |
| **Recipient** | `GET /api/shares/:token` | Public | Verify active status & return metadata (or `password_required: true`) |
| **Recipient** | `POST /api/shares/:token/verify-password` | Public | Verify password (`Argon2id`) & set short-lived `HttpOnly` share auth cookie |
| **Download** | `GET /api/shares/:token/files/:fileId/download` | Share Auth | Stream individual file with HTTP `Range` (`206` / `416`) |
| **Download *(Ph. 6)*** | `GET /api/shares/:token/download-zip` | Share Auth | Deferred to Phase 6: streaming ZIP archive |

### Download Security, HTTP Range & Reliability Rules
1. **Per-File Authorization:** Every download request validates `transfers.status = 'READY'`, expiration, `revoked_at IS NULL`, password cookie (if password-protected), and verifies `fileId` belongs to that `transfer_id`.
2. **HTTP Range Semantics (`FR-17`):**
   - Server advertises `Accept-Ranges: bytes` and `ETag: "<sha256>"`.
   - Validates `Range: bytes=<start>-<end>` strictly against `0 <= start <= end < file_size` (and `size_bytes == 0` -> `416` for any non-empty Range). Rejects invalid/unsatisfiable ranges with `416 Range Not Satisfiable` and `Content-Range: bytes */<size>`. Multi-part byte ranges (`bytes=0-10,20-30`) fall back to `200 OK` full stream to avoid `multipart/byteranges` complexity.
   - Responds with `206 Partial Content`, `Content-Range: bytes <start>-<end>/<total>`, and `Content-Length: <end - start + 1>`.
   - *Honest Browser Caveat:* Browsers vary in whether they auto-resume interrupted `200`/`206` downloads across tab closes or IP changes; automatic browser resume must be verified via Phase 5 cross-browser testing rather than assumed.
3. **`Content-Disposition` & Filename Sanitization:** Strip CR/LF, NUL, path separators, quotes, and control chars; emit RFC 6266 `Content-Disposition: attachment; filename="<ascii_fallback>"; filename*=UTF-8''<encoded>` alongside `X-Content-Type-Options: nosniff`.
4. **Interrupted Stream Handling:** Attach `res.on('close', ...)` to destroy the `fs.createReadStream` / `StorageService` stream immediately so aborted downloads leak zero file descriptors.

---

## 9. C++ Transfer Engine Design (Redesigned)

**Implementation status (updated through Phase 4.7):** `relay-engine` provides authenticated loopback TCP service mode, bounded independent upload admission, sequential 512 KiB chunk ingestion, positioned staging writes, per-chunk and whole-file SHA-256 verification, durable checkpoints and process-restart recovery. Node integrates the engine for resumable uploads and publishes verified exports into application-managed storage. Engine-backed files are bounded to 2 GiB by default; the separate Node-only compatibility upload remains 100 MiB by default. See `docs/PHASE_4_7_LARGE_FILE_SUPPORT.md` for the current limit map, verification evidence and remaining limitations. The original C++ prototype directories remain separate and unchanged.

- **Deployment Choice:** Separate long-lived C++17/20 daemon (`relay-engine`) inside its own Docker container sharing a mounted `/data/relay_storage` volume and a Unix Domain Socket (`/var/run/relay/engine.sock`, fallback `127.0.0.1` TCP) with Node.js. Provides crash isolation, bounded native memory, and clean socket engineering without N-API V8 coupling.
- **Responsibilities of `relay-engine`:**
  1. **Chunk Ingestion & Processing:** Reads framed chunks via a `BufferedSocket` (eliminating the 1-byte `recv()` loop in existing `common.hpp`).
  2. **SHA-256 Verification:** Computes OpenSSL `EVP_sha256` on every incoming chunk *before* writing to disk (`ERR_CHECKSUM_MISMATCH` on mismatch) and over the complete `.part` file on `FINALIZE_FILE`.
  3. **Safe Positioned Writes:** Uses `open(..., O_RDWR | O_CREAT)` + `pwrite(fd, buf, len, offset)` + `fdatasync(fd)` on `<tmp>/<transfer_id>/<file_id>.part` (with `O_NOFOLLOW` to block symlink attacks).
  4. **Bounded Worker Pool & Backpressure:** Fixed-size `WorkerPool` (`ENGINE_WORKERS`) with bounded task queue (`ENGINE_MAX_QUEUE`); returns `ERR_BUSY` immediately when saturated instead of spawning unbounded detached threads.
  5. **Duplicate Chunk Handling & Idempotency:** Striped `ChunkLockTable` keyed by `(file_id, chunk_index)` serializes concurrent writes to the same chunk; `.ckpt` lookup prevents redundant rewrites when an identical SHA-256 chunk is retried.
  6. **Durable Checkpointing & Restart Recovery:** Appends CRC32-protected commit records to `<tmp>/<transfer_id>.ckpt`, `fdatasync`s, and exposes `STATUS_QUERY` for startup reconciliation with PostgreSQL.

---

## 10. C++ Internal Transfer Protocol Design

### 10.1 Wire Framing & Trust Boundary

**Implemented transport and staging transfer protocol — Phases 4.2–4.7:** `relay-engine` implements the 14-byte loopback TCP frame with a 1 MiB default application payload, bounded deadlines, Windows Winsock2 and POSIX socket abstractions, protocol-v2 mutual authentication in service mode, bounded connections, chunk operations and persistent recovery. Transfer operations include `0x10`–`0x1A`; engine storage verifies duplicate ranges, and cleanup is coordinated with writes and finalization. Checkpoints provide process-crash recovery with the durability limits described in the engine README. The product integration uses the engine for upload, status, recovery, export and cleanup; Node retains product authorization, metadata, publication, share and download policy. Phase 4.7 sets a 2 GiB engine-backed default ceiling with 512 KiB sequential chunks; the Node-only multipart path remains separately capped at 100 MiB by default. See `docs/PHASE_4_7_LARGE_FILE_SUPPORT.md` for exact tests and remaining limits.

The 14-byte frame remains the shared transport envelope; application payload serialization is separately defined and length-prefixed. Any incompatible envelope change requires an explicit protocol version plan.

- **Future trust boundary:** Prefer a private Unix Domain Socket with restrictive permissions in Linux deployment. Any local TCP deployment must authenticate the backend before accepting operations. Loopback binding alone is not authentication.
- **Timeout and partial-I/O policy:** Complete send/receive loops, interrupted-call handling, bounded frame sizes, and one absolute deadline per complete frame are implemented. The application has no multi-frame session deadline yet.

```text
Phase 4.2 implemented fixed header (14 bytes, Big-Endian):
+----------------+-----------+----------+----------------+-------------------+
| Magic (4 bytes)| Version(1)| Opcode(1)| Request ID (4) | Payload length (4)|
| ASCII "RLY1"   | 0x01      | see list | uint32_t       | uint32_t          |
+----------------+-----------+----------+----------------+-------------------+
Followed by exactly Payload length bytes.

Phase 4.3 keeps this header and places explicitly encoded application fields
inside its payload; no second TCP framing protocol or JSON metadata envelope
is introduced.
```
The implemented codec validates magic, version, opcode, and maximum payload length before allocating the frame payload. Transport ERROR payloads start with a 2-byte Big-Endian internal error code followed by a UTF-8 message. Application messages have independent serializers, explicit string and binary lengths, strict UUID/hash syntax checks, chunk geometry validation, and configured resource bounds.

### 10.2 Operation Codes (Phased Rollout)

**Implemented application operations — Phases 4.3–4.4.1:**

| Opcode | Message | Current behavior |
|---:|---|---|
| `0x10` | `BEGIN_TRANSFER` | Validates IDs, size, chunk geometry, optional digest syntax, and limits; creates a staging file and in-memory session. |
| `0x11` | `BEGIN_TRANSFER_ACK` | Returns accepted geometry and session state. |
| `0x12` | `CHUNK_DATA` | Validates geometry, verifies chunk SHA-256, writes at the validated offset, syncs, then records the receipt. |
| `0x13` | `CHUNK_ACK` | Returns accepted/rejected status and an error code. |
| `0x14` | `FINALIZE_TRANSFER` | Requires all chunk receipts, hashes the complete staging file, compares the optional expected whole-file hash, then changes in-memory state to finalized. |
| `0x15` | `FINALIZE_TRANSFER_ACK` | Returns completion and missing-chunk count. |
| `0x16` | `TRANSFER_ERROR` | Returns an application error code and length-prefixed message. |
| `0x17` | `ABORT_TRANSFER` | Aborts a non-finalized session and removes its staging file. |
| `0x18` | `ABORT_TRANSFER_ACK` | Confirms that the staging file was removed. |

Transport opcodes `0x01`–`0x04` remain unchanged. Application integer fields are Big Endian; strings and binary chunk data carry explicit lengths. Chunk indexes are zero-based and offsets equal `index * chunk_size`; the last chunk may be shorter. Duplicate chunks are acknowledged only after hashing the retry payload and the stored range against the accepted digest; digest hex casing is normalized. A chunk receipt is recorded only after the positioned write and file sync succeed. Whole-file SHA-256 is calculated at finalization and compared when the optional expected digest was provided. Finalization leaves the `.part` file in staging and is not durable because session metadata is memory-only.

The in-memory store separately limits active sessions and retained staging files. Inactive sessions expire after the configured inactivity timeout; failed and expired staging files are removed before their byte accounting is released. If removal fails, the failed session and byte charge remain for retry. Finalized files are preserved by expiry and abort and remain in aggregate staging accounting. Server cleanup is serialized with chunk writes and finalization by the session-store mutex. Invalid application requests, invalid PING payloads, and unsupported request opcodes share a per-connection consecutive error limit; valid requests reset it, while malformed transport frames close immediately.

On Windows, LocalStorage applies a protected DACL to the dedicated storage root and its staging directories, granting access to the engine identity and SYSTEM. This protects against other user identities, but the path-based Windows implementation does not eliminate parent-directory replacement races against same-account processes or administrators. Use a dedicated root beneath a private parent; no undocumented native NT APIs are used. Authentication and authorization are required before backend requests are permitted.

---

## 11. Storage & Future Streaming ZIP Architecture

### 11.1 `StorageService` Abstraction
- **`LocalStorage` (Phases 1–6):** Staging at `<STORAGE_ROOT>/tmp/<transfer_id>/<file_id>.part` and finalized immutable files at `<STORAGE_ROOT>/final/<transfer_id>/<file_id>`. Atomic `rename()` promotes verified files within the same filesystem.
- **`CloudflareR2Storage` (Phase 7):** Uploads finalized verified files from `LocalStorage` to Cloudflare R2 via S3-compatible multipart upload, serves downloads via R2 signed URLs or streamed `GetObject` (`Range`), and deletes local staging files once R2 `ETag`/checksum is confirmed.

### 11.2 Streaming ZIP Architecture (Deferred to Phase 6)
When implemented in Phase 6:
- **Backpressure & Bounded RAM:** Pipe `archiver`/`yazl` (`STORE` mode level 0 by default) directly into Express `res` using Node.js stream backpressure (`pipeline()`).
- **Safe & Deduplicated Entry Names:** Sanitize every `original_name` (strip `/` `\` `..` control chars) and disambiguate duplicate filenames within the same transfer (e.g., two files named `report.pdf` become `report.pdf` and `report (1).pdf`) before adding ZIP entries.
- **Disconnect Cleanup:** Hook `res.on('close', ...)` to destroy the archive stream and close active `StorageService` read streams immediately.

---

## 12. Security, Authentication & Abuse Prevention Architecture

### 12.1 Registered User Authentication & Sessions
- **Password Hashing:** `Argon2id` (`memory >= 64 MiB`, `iterations >= 3`).
- **Access & Refresh Tokens:** Short-lived Access JWT (`15 min`) + opaque `256-bit` CSPRNG Refresh Token stored in an `HttpOnly`, `Secure`, `SameSite=Lax` cookie scoped to `/api/auth` and hashed (`SHA-256`) in `user_sessions`.
- **Rotation & Reuse Detection:** Every `POST /api/auth/refresh` marks the old `user_sessions` row `revoked_at = NOW()` and links `replaced_by_id`. If an already-revoked refresh token is replayed, the server revokes the entire `family_id`.
- **Logout & Password Change:** Logout revokes the current session; password change revokes **all** active `user_sessions` rows for that `user_id`.
- **CSRF Protection:** Cookie-authenticated endpoints (`/api/auth/refresh`, `/api/auth/logout`, guest management cookie endpoints, password-protected share endpoints) enforce `Origin`/`Referer` allowlist validation + double-submit `X-CSRF-Token` header matching a non-HttpOnly CSRF cookie.

### 12.2 Guest Management Security (`manage_token`)
To prevent URL leakage, proxy logs, browser history exposure, referrer leakage, and `localStorage` XSS risk:
- **Recommended Initial Design:**
  1. When `POST /api/transfers` succeeds, the server generates a `256-bit` CSPRNG `manage_token`, stores `SHA-256(manage_token)` in `transfers.manage_token_hash`, sets an **`HttpOnly`, `Secure`, `SameSite=Strict` management session cookie** for the active browser, AND returns `manage_url = https://<domain>/manage/<transfer_id>#<manage_token>` (token in **URL `#fragment`**, never in query string `?token=`, so proxies/servers never log it and HTTP `Referer` omits it).
  2. When a guest opens the management URL later, React immediately reads `window.location.hash`, sends `POST /api/transfers/:id/manage-session` over HTTPS, clears `window.location.hash` via `history.replaceState`, and receives an `HttpOnly` management session cookie (valid e.g. `24 hours`, renewable via token).
  3. **Trade-off:** Keeping the management URL bookmarkable lets guests recover management access across devices/browsers without an account, while keeping the raw `manage_token` out of `localStorage` and server logs reduces XSS/log-leak exposure (though XSS on the page could still invoke cookie-authenticated management endpoints, mitigated by strict CSP).

### 12.3 Expanded Threat Model & Abuse Prevention

| Threat | Mitigation |
| :--- | :--- |
| **Directory Traversal / Symlink Attack** | UUID `storage_key`s only on disk; `O_NOFOLLOW` in C++; sanitized filenames solely in HTTP `Content-Disposition` and ZIP entries. |
| **Oversized Requests & Body DoS** | Reverse proxy + Express `Content-Length` limits (`chunk_size + 64 KiB`); C++ frame header cap (`16 KiB` header / `16 MiB` payload). |
| **Disk Exhaustion** | `statfs()` free-space pre-flight check (reject `507` if free space < `transfer_size + safety_reserve`); `24h` abandoned upload cleanup; `7d` transfer expiration. |
| **Concurrent / Anonymous Upload Abuse** | Enforce `1` active guest upload / `3` registered uploads in DB transactions + per-IP rate limits & daily byte quotas (in-memory/PG in Phase 2–5; Redis in Phase 6). |
| **XSS / CSRF / Clickjacking / Proxy Spoofing** | Strict `CSP`, `X-Content-Type-Options: nosniff`, `Referrer-Policy: no-referrer`, `X-Frame-Options: DENY`, CSRF validation, explicit Express `trust proxy` hops. |
| **IDOR & Share Brute Force** | Ownership check (`user_id` or management cookie) on every management route; `>= 128-bit` share tokens; `Argon2id` + lockout (`429`) on `/verify-password`. |
| **Malicious File Uploads** | **Explicit Distinction:** **SHA-256 verifies transfer integrity, NOT malware safety.** Malware scanning (e.g., ClamAV) is **postponed** due to RAM overhead on low-cost MVP hosting; Relay mitigates execution risk via `Content-Disposition: attachment`, `nosniff`, and zero server-side execution of uploaded files. |

---

## 13. Testing & Benchmarking Strategy

### 13.1 Test Categories & Mandatory Failure Scenarios
- **Unit & Integration:** GoogleTest/Catch2 for `relay-engine` (`BufferedSocket`, `pwrite`/`fdatasync`, `.ckpt` torn-tail recovery, `EVP_sha256`, `ChunkLockTable`), Vitest + Supertest for Express APIs & PostgreSQL constraints, Playwright for E2E flows.
- **Fault-Injection & Chaos Tests:** Port `should_fail(p)` into `relay-engine` (dev/test flag using `thread_local` RNG) + `docker compose restart engine` / `api` at 50% upload to test all 5 consistency failure modes, duplicate chunks, corrupted SHA-256, `Range` resume, expired/revoked links, concurrent download limits, and `EACCES` cleanup retries.
- **Security Tests:** Traversal (`../../`, NUL bytes, symlinks), IDOR, refresh token replay detection, CSRF rejection, `429` rate limits, and Phase 6 ZIP entry collision tests.

### 13.2 Performance Targets vs. Empirical Hypotheses

> [!IMPORTANT]
> The existing repository contains prototype CSV measurements ([Part1.csv](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Results/Part1.csv), [Part2_Case2.csv](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Results/Part2_Case2.csv), [Part2_Case2_Enhanced.csv](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Results/Part2_Case2_Enhanced.csv)) showing `0.17–22.9 MB/s` in CLI runs, **which do not measure the planned web+engine architecture**. All Relay throughput/RSS targets below are **unverified hypotheses and proposed acceptance criteria** requiring Phase 6 benchmarking.

**Required Phase 6 4-Way Benchmark Matrix:**
1. **Baseline A:** Pure Node.js Express streaming upload/write (no C++ engine).
2. **Baseline B:** Node.js + `relay-engine` (sequential chunks).
3. **Configuration C:** Node.js + `relay-engine` (`3–4` parallel chunk workers, `p = 0`).
4. **Configuration D:** Node.js + `relay-engine` (`3–4` parallel chunk workers under `p = 0.01`, `0.05` injected faults).

**Measured Metrics:** Effective throughput (`useful_bytes / wall_seconds`), CPU utilization (`%`), peak RSS memory (`VmRSS`), disk I/O (`iostat` / `fdatasync` latency), retry byte overhead (`(wire_bytes - useful_bytes) / useful_bytes`), crash-recovery time, and `100%` SHA-256 integrity correctness.

---

## 14. Deployment Architecture

- **Single Docker Compose Stack (Phases 1–6):**
  - `proxy` (Nginx/Caddy: TLS, `client_max_body_size`, proxy timeouts, security headers)
  - `api` (Node.js + Express + React static assets + scheduled background cleanup task)
  - `engine` (`relay-engine` C++ binary over shared UDS volume `/var/run/relay/`)
  - `postgres` (PostgreSQL 16 with persistent `pgdata` volume)
  - Shared named/bind volume `/data/relay_storage` mounted to `api` and `engine`.
- **Phase 6–7 Optional Additions:** Add `redis` only if Phase 6 benchmarks/scaling justify it; enable `STORAGE_PROVIDER=r2` for Cloudflare R2 in Phase 7.

---

## 15. Development Roadmap (Phases 1–7)

| Phase | Scope & Features | Dependencies | Deliverables | Completion Criteria & Testing |
| :--- | :--- | :--- | :--- | :--- |
| **Phase 1 — Foundation** | Monorepo layout, React + Express skeleton, PostgreSQL + initial migrations, `LocalStorage` stub, Docker Compose, `/health` checks, GitHub Actions CI. | Approved SRS & System Design | `docker-compose.yml`, SQL schema migrations, health endpoints, CI workflow. | `docker compose up` boots cleanly on WSL2/Linux; CI passes lint, typecheck, and DB migration tests. |
| **Phase 2 — Basic File Transfer** | Single & multi-file upload (Node.js baseline), individual file download with HTTP `Range` (`206`/`416`), single share link generation, 7-day expiration, basic guest workflow. | Phase 1 | Upload/download APIs, React dropzone & share page, scheduled expiration task. | Playwright E2E passes for 1–10 files, 0-byte files, and byte-range downloads. |
| **Phase 3 — C++ Engine Integration** | Build `relay-engine` service, binary framed UDS/TCP protocol (`PING`, `INIT_FILE`, `CHUNK_PUT`), Node-to-C++ IPC client, `pwrite` + `fdatasync` + `.ckpt`, SHA-256 verification, bounded worker pool. | Phase 2 | `relay-engine` daemon, GoogleTest suite, Node IPC adapter. | C++ unit tests + API integration tests pass; corrupted chunk returns `422`. |
| **Phase 4 — Transfer Reliability** | Parallel chunk uploads, `STATUS_QUERY`, `FINALIZE_FILE`, `ABORT_TRANSFER`, pause/resume/cancel, exponential-backoff retries, idempotency, startup crash reconciliation. | Phase 3 | Parallel browser scheduler, `.ckpt` recovery, reconciliation logic. | Fault-injection & `docker compose restart` mid-upload tests pass with 100% SHA-256 match. |
| **Phase 5 — Accounts & Sharing** | User registration/login, rotating refresh `user_sessions`, secure `manage_token` -> cookie exchange, password-protected links, revocation, download limits, registered history dashboard. | Phase 4 | Auth module, dashboard UI, share policy settings. | IDOR, refresh-replay revocation, CSRF, password lockout, and concurrent download-limit tests pass. |
| **Phase 6 — Advanced Experience & Hardening** | Streaming ZIP (backpressure, safe/deduplicated names, disconnect cleanup), WebSockets, Redis *(only if justified)*, hardened rate limiting, cleanup stress tests, security testing, 4-way benchmarks. | Phase 5 | Streaming ZIP, WS progress, benchmark suite & CSV report, security test suite. | OWASP security checks pass; 4-way benchmark compares Node baseline vs. C++ engine empirically. |
| **Phase 7 — Deployment & Cloud Storage** | Production VPS deployment, TLS/reverse proxy hardening, `CloudflareR2Storage` adapter, capacity tuning, final reliability testing. | Phase 6 | R2 storage adapter, production Compose & runbooks. | End-to-end upload -> R2 -> download -> expiration purge verified on staging host. |

---

## 16. Technical Limitations & Open Technical Decisions

### 16.1 Known Technical Limitations
1. **HTTPS-to-Node Hop:** Browser clients cannot speak Relay's custom binary protocol directly to C++, so Node.js remains in the upload data path (mitigated by streaming chunks without buffering whole files).
2. **`fdatasync` Throughput Trade-off:** Per-chunk `fdatasync` guarantees crash durability but adds disk latency on slow storage; group-commit batching may be needed after Phase 6 benchmarking.
3. **No Malware Scanning in MVP:** Uploaded binaries are verified for integrity (SHA-256), not scanned for viruses.

### 16.2 Remaining Open Technical Decisions

| # | Open Decision | Options | Recommended Default | Blocking? |
| :- | :--- | :--- | :--- | :--- |
| **1** | **Chunk Size & `fdatasync` Batching** | `2 MiB` / `4 MiB` / `8 MiB`; per-chunk vs. bounded `50 ms` group-commit `fdatasync` | `4 MiB` chunks + per-chunk `fdatasync` initially; tune via Phase 6 disk benchmarks | Blocks Phase 3 |
| **2** | **Parallel Upload Worker Count** | Fixed `3–4` vs. adaptive concurrency | `3–4` default, tuned via Phase 6 benchmarks | Non-blocking (tunable) |
| **3** | **Internal Transport in Dev/Prod** | Unix Domain Socket (`AF_UNIX`) vs. localhost TCP + shared secret | UDS inside Docker Compose shared volume (TCP fallback only if multi-host) | Blocks Phase 3 |
| **4** | **Download Limit Timing** | Reserve at start (`download_session_id` deduped) vs. increment only on `100%` completion | Start reservation + `download_session_id` dedup (prevents parallel abuse on `max_downloads=1`) | Blocks Phase 5 |
| **5** | **Incomplete Upload TTL & Production Limits** | `12h`/`24h`/`48h` incomplete TTL; keep `1 GB`/`2 GB` vs. adjust to VPS budget | `24h` incomplete TTL; `1 GB`/`2 GB` env-configurable until hosting capacity & egress costs are finalized | Non-blocking |
| **6** | **Phase 6 Redis Adoption Criteria** | Keep PostgreSQL + in-memory vs. add Redis | Add Redis in Phase 6 **only** if multi-instance API or WebSocket fan-out requires it | Deferred to Phase 6 |

---

## 17. Glossary & References

- **Chunk:** Fixed-size application-level file slice (`4 MiB` proposed) with independent SHA-256 verification and offset tracking.
- **`fdatasync` / `.ckpt`:** OS flush of file data + append-only checkpoint journal ensuring physical durability prior to PostgreSQL commit.
- **`manage_token`:** 256-bit guest ownership token exchanged via URL `#fragment` into an `HttpOnly` management session cookie.
- **Existing Codebase References:** [Part1](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part1), [Part2_Case1](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part2_Case1), [Part2_Case2](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part2_Case2), [Part2_Case2_Enhanced](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part2_Case2_Enhanced), [README.md](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/README.md), [REQUIREMENTS.md](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/docs/REQUIREMENTS.md).
