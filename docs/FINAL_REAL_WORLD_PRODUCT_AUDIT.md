# Relay — Final Real-World Product Audit

**Audit date:** 2026-12-14  
**Scope:** Repository and implementation review, frontend production build, frontend SHA-256 checks, backend test suite with the real C++ executable, and an attempted C++ Release CTest run. No production database was connected or changed. No real-browser automation was available.

## Verdict

**READY FOR LOCAL DEMONSTRATION**

Relay has a coherent upload, verification, publication, temporary-link, download, revocation, and cleanup implementation. The backend regression suite passed with the real engine executable and the frontend builds. However, the browser refresh/reselection journey has not been exercised in a real browser, no live PostgreSQL failure injection or Linux run was performed, and this audit's C++ test rerun was blocked by local socket permissions. These gaps mean the evidence does not support calling Relay ready for limited real users or production.

## What Relay actually does today

Relay is a one-file-at-a-time temporary transfer application. The React page accepts files up to **100 MiB**. Non-empty files use the resumable C++ engine path when the operator has enabled and configured the engine; zero-byte files use the existing Node upload path. The Node service owns public API policy, metadata, share capabilities, publication into application storage, downloads, and cleanup. The C++ service owns a separate private staging root, chunk receipts, checkpoints, and integrity checks. The engine does not publish into the application download directory.

The backend default is **seven days** retention (`ttl_seconds` defaults to 604800). Share links expire no later than the transfer and at most seven days after creation. There is no supported-file-type allowlist: files are treated as opaque bytes and the supplied MIME type is metadata. Downloads support HTTP ranges. This is not an account-based product: the sender receives a high-entropy management capability for listing and revoking their share link; recipients need no account.

The engine-backed upload path is **opt-in**: `RELAY_ENGINE_ENABLED` and `ENGINE_UPLOADS_ENABLED` default to `false`. With those defaults, the regular browser upload control does not transparently fall back to Node for non-empty files; only zero-byte uploads use the Node compatibility path. Operators must configure the executable, private engine storage root, backend environment, database, and application storage before the full browser workflow is usable.

## Evidence and verification performed

- **Frontend:** `npm run build` passed. `npm run test:sha256` passed 9 boundary/streaming checks. There is no configured frontend lint or browser automation suite.
- **Backend:** From `backend/`, `RELAY_ENGINE_EXECUTABLE=..\relay-engine\build-46g-release\relay-engine.exe`, with the MSYS2 UCRT64 runtime on `PATH`, `npm test -- --reporter=dot` passed **12 test files, 96 tests; 1 skipped**. This includes the real engine supervisor and upload integration tests. Test fixtures use disposable local storage and test repositories; this did not connect to Neon or a production database.
- **Initial restricted backend run:** failed with `connect EACCES 127.0.0.1:<ephemeral port>` across local HTTP/TCP tests. Re-running with permitted local loopback access passed. These were sandbox socket restrictions, not test assertion failures.
- **C++ Release CTest attempt:** `ctest --test-dir relay-engine/build-46g-release --output-on-failure --timeout 60` could not run successfully in the restricted environment. Without the MSYS2 runtime path, executables exited `0xc0000139`; after adding `C:\msys64\ucrt64\bin` to `PATH`, loopback-dependent unit cases failed to connect and timed out. An elevated loopback rerun was not executed because automatic approval review hit its usage limit. The prior Phase 4.6H report records CTest 5/5 in Debug and Release, but this audit does not treat that earlier result as a successful current rerun.
- **Database:** Migration files and repository queries were inspected. No live PostgreSQL or Neon session was used, and no migration was run.
- **Browser:** No actual browser interaction, recipient browser session, refresh, file reselection, clipboard, or rendered screenshot was verified. UI conclusions below are from source inspection, not observed browser execution.

## User scenarios

| Scenario | Frontend | API | Backend | Database | Engine | Storage | Verification evidence | Result |
|---|---|---|---|---|---|---|---|---|
| **A — Student shares an assignment** | Source provides file selection, acknowledged progress, READY result, share creation/revocation, and copy-link controls. Recipient route shows file metadata and a download link. Actual page rendering and clipboard use were not tested. | Upload is `POST /api/transfers/upload/engine/resumable` plus status/chunk/finalize routes for non-empty files; share management under `/api/transfers/:id/share-links`; public info/download at `/api/share/:token/info` and `/api/share/:token`. | Coordinates engine upload, verifies metadata and publishes before READY; public download controller checks state and streams the file. | Intended transitions include `UPLOADING → VERIFYING → ENGINE_READY → EXPORTING → READY`; share token hash only is persisted. Live database transitions were not exercised. | Real Node-to-C++ upload/finalize integration passed in backend suite. | Separate engine staging and Node application publication roots. Published byte-for-byte journey through a recipient browser was not performed in this audit. | Backend upload/share/download tests plus real-engine upload integration; no complete browser user journey. | **PARTIAL** |
| **B — Large archive and browser resume** | UI hashes in bounded memory, shows transmitted and durably acknowledged byte counts, stores resume metadata in IndexedDB, and asks the user to reselect the original file. It compares name/size and then SHA-256 before resuming. Refresh/reselection is source-reviewed only. | Status is authoritative; chunks are sequential 512 KiB PUTs and resume uses engine accepted-chunk count. | Handles retry/reconciliation, publication and READY polling. | Metadata/capability persistence is covered with fakes/tests, not a browser with live PostgreSQL. | Checkpoint and orderly restart recovery are covered in C++ tests and the real-engine Node integration documented in Phase 4.6H; browser interruption path unverified. | Chunk bytes/checkpoints in engine private root, final published file in app root. | Source review, real-engine integration suite, historical Phase 4.6H test report; no browser E2E or large-file recipient hash journey here. | **PARTIAL** |
| **C — Internet interruption mid-chunk** | UI retries ambiguous chunk requests up to three times, asks status after errors, and shows paused/resume instructions. No network throttling or browser offline test was run. | Chunk retries use the same index and digest; status reconciliation determines whether ACK was committed. | Same-transfer overlap is rejected; admission leases are released in cleanup paths. | Failure boundaries use repository test doubles; no live transaction/disconnect fault injection. | Duplicate chunk handling is idempotent when metadata and digest match; conflicting payload is rejected. | Positioned writes/checkpoint rules are covered by engine unit/integration tests per Phase 4.6H. | Backend tests passed with engine; actual network interruption at an ACK boundary is explicitly untested. | **PARTIAL** |
| **D — Engine restart after durable ACK** | The browser can resume by reselecting the same file, but UI restart/reopen sequence was not automated. | Authenticated status reconciles backend metadata with engine checkpoint. | Supervisor restarts the engine with a new secret; publication can continue from status/reconciliation. | Restart behavior was not exercised against live PostgreSQL. | Phase 4.6H reports a real-engine orderly stop/restart after an acknowledged chunk and resume through publication; this audit's backend suite passed, including engine integrations. Abrupt process termination between persistence and ACK remains untested. | Engine checkpoint/staging recovery and Node app publication verified by prior integration result; no power-loss test. | Prior Phase 4.6H real-engine orderly restart evidence; no real-browser workflow or abrupt ACK-boundary kill. | **PARTIAL** |
| **E — Invalid, revoked, expired, missing share** | Recipient page presents generic unavailable copy; no browser test was run. | Public info/download routes reject invalid, revoked, expired, non-READY, or missing-file access; download tests cover range and HEAD behavior. | Token lookup uses a hash; READY/expiry/file state is checked before opening storage. | Share and transfer expiry/revocation logic inspected; tests use isolated repository fakes. | Engine artifact is not publicly addressable. | Download path is the application storage root; missing/traversal-key tests exist. | Backend share-link tests passed as part of the 96-test suite. | **PARTIAL** |
| **F — Expiry and cleanup** | UI shows the transfer expiry; automatic cleanup is not a user-triggered flow. No browser time-advance test. | Expired public links are denied immediately; cleanup retries are background operations. | Cleanup worker reconciles, deletes app file, releases engine artifact, then removes metadata; advisory lock coordinates workers. | Ordering/idempotency/retry behavior has extensive fake-repository tests; no live PostgreSQL failure injection. | Release is retried durably and repeated cleanup is intended to be idempotent. | Application file deletion and private engine artifact release are separate steps. | Cleanup worker regression suite passed in backend run; no isolated real-DB expiry scenario. | **PARTIAL** |
| **G — Multiple clients upload** | Each page tracks its own progress; no multi-user browser demonstration was run. | Engine upload admission defaults to 2 and permits 1–3; full admission returns retryable HTTP 503, with no unbounded queue. | Node upload slots and engine connection workers are bounded; same-transfer overlap is prevented. | No concurrent live-DB test. | Engine default connection limit is 4 (configurable up to 64); state operations still serialize through a store-wide mutex. | Separate transfer identifiers and private staging; concurrent independent uploads covered in backend/C++ integration tests in Phase 4.6H. | Current backend suite passed, but its concurrent coverage is automated local integration, not independent human clients. | **PARTIAL** |
| **H — Node-only compatibility** | UI routes zero-byte files through Node. For normal non-empty files it chooses engine resumable upload; it does not offer an automatic Node fallback when engine mode is off. | Legacy multipart route remains `POST /api/transfers/upload`. | Node computes SHA-256 while streaming, verifies size, publishes metadata, and uses the same share/download/cleanup APIs. | Repository state transitions covered by backend tests with test repositories. | Not required for this path. | Node application storage only. | Node-only upload, digest, share, range-download and cleanup tests passed in backend suite. Browser use still unverified. | **PARTIAL** |

**No scenario is labeled PASS** because none of the complete journeys was run from a real browser using isolated database credentials and a separate recipient session. The automated evidence is useful but narrower than real-user acceptance.

## Frontend usability findings

- The landing screen explains temporary sharing and exposes backend status plus a single-file upload panel.
- The upload panel displays selected name and size, hashes before upload, shows progress based on durable acknowledgements, and distinguishes transmitted from acknowledged bytes. It reports verification/publication stages and does not show 100% until READY.
- Cancel requests abort/cancel and waits for confirmation; if cancellation cannot be confirmed, the UI says the upload remains resumable and expires automatically.
- Refresh resume is discoverable through a pending-upload list and “Choose the original file to resume.” File content is not stored in IndexedDB. If IndexedDB is unavailable, the UI advises keeping the tab open. This behavior needs actual browser coverage.
- Share creation and revocation controls are present; the UI has a copy button and a manual select/copy fallback message. A recipient sees filename/size/expiry and a download link. Invalid-link feedback is generic, which avoids revealing private state.
- Capacity full is principally an API retryable 503; source does not indicate a dedicated capacity queue or a carefully timed retry UI. A user can be left with a paused upload and a generic service message.
- Product configuration mismatch: defaults disable the engine, but the main non-empty upload flow requires the engine. The health card can report backend/engine status, yet the upload panel does not clearly say that enabling/configuring the engine is required. This is a local setup/usability gap.
- Share creation permits one unrevoked database row per transfer. The repository check looks for `revoked_at IS NULL` without excluding expired rows. After a share expires but before transfer expiry, creating a replacement may return `ACTIVE_SHARE_EXISTS` until the owner revokes the expired row. This is a confirmed edge-case usability defect from query inspection; it does not make expired links downloadable. It was not changed in this audit.

## Security and reliability findings

### Controls present in the implementation

- Share links use 32 random bytes (256 bits) encoded as URL-safe opaque tokens; only a SHA-256 hash is stored. Management uses a separate capability sent in a bearer header, not a query parameter. Public access does not require an account.
- C++ protocol v2 uses mutual authentication proofs and fresh nonces; backend supervisor supplies the startup secret to the child process over its private startup channel. The engine is loopback-bound and has exclusive ownership of its private storage root through a process/root lock. Application and engine storage are separate.
- Public lookup requires an unrevoked, unexpired share, an unexpired READY transfer, and a completed file with digest metadata. Incomplete or unverified staging files are not public download targets.
- Upload size/metadata/chunk bounds are checked. Chunking avoids full-file buffering. C++ staging uses positioned writes, digest verification, checkpoints, private ACL/storage protections, path validation and reparse-point checks. Node download storage rejects traversal keys and missing files generically.
- Download responses set no-store and defensive headers, sanitize content disposition, support single HTTP ranges and HEAD, and avoid disclosing storage paths. MIME is supplied as metadata; it is not proof of safe content and the implementation does not scan files for malware.
- Cleanup is ordered to prevent a database row being dropped while engine release is pending; repeated cleanup and process restarts retain retry state. This is implemented and covered by tests with fakes, but live database failure behavior was not exercised here.

### Risks and gaps

- Tokens intentionally appear in the share URL, so anyone receiving the link can download until expiry/revocation. The frontend route reads the token from the path. Avoid sharing links in public channels; this is a bearer-link product.
- No account identity, sender authentication, malware scanning, content moderation, abuse controls, rate limiting, or production observability is established by this audit. Management capability possession is authorization.
- No browser-level proof of referrer behavior, clipboard handling, CORS policy, recipient download bytes, or refresh resumption was collected. Backend and source evidence is not a substitute for this.
- The audit did not test symlink/reparse attacks against a hostile same-user local process, administrator compromise, filesystem crash/power-loss behavior, or Linux behavior. The documented local threat boundary does not protect against a hostile administrator or same-user process with equivalent access.
- No live PostgreSQL concurrency, advisory-lock contention, rollback, or transaction-failure test was performed. Fake repository tests cannot prove Neon behavior under all failure timing.

## Limits and practical performance

| Capability | Current implementation / observed limit |
|---|---|
| Maximum application upload | 100 MiB by default (`MAX_UPLOAD_BYTES`); configurable to a positive safe integer. UI also labels 100 MB. |
| Zero-byte | Supported through Node-only upload; non-empty engine protocol requires positive file size. |
| Chunking | 512 KiB chunks, sequential within each file; max 20,480 chunks. Not parallel chunk upload. |
| Concurrent Node engine uploads | Default 2, configured range 1–3; immediate admission, no queue, retryable 503 on saturation. |
| Engine connections | Default worker bound 4; configured maximum 64. Store-wide mutex serializes state/storage operations. |
| Engine capacity | Engine defaults include 10 GiB aggregate staging, 8 active sessions, and 4096 retained files; operator configuration may vary. Effective product upload cap remains 100 MiB by default. |
| Retention | Default 7 days after the transfer becomes ready; share expires no later than transfer expiry and max 7 days after creation. Incomplete upload timeout defaults to 24 hours. |
| Download | Full, HEAD, and supported single byte ranges; multi-range requests are served as full response by policy. |
| Resume | Engine checkpoint is authoritative; browser persists capability/metadata only and requires file reselection/re-hash after reload. Browser behavior not E2E verified. |

The Phase 4.6H benchmark report used a Windows 11 local-filesystem harness (Node 22.16, GCC 16.2), one warmup and five measured samples, comparing two-upload Node-only and engine-backed paths at concurrency 1 and 2 for 1 MiB and 16 MiB files. It reported Node-only medians of 30 ms and 130.2 ms for 1 MiB and 16 MiB at concurrency 1; engine-backed medians were 151.1 ms and 1137.7 ms. At concurrency 2, Node-only medians were 17.2 ms and 133.9 ms; engine-backed medians were 102.7 ms and 691.2 ms. The report therefore observed Node-only was faster in this harness; it does not establish universal performance. CPU/RSS measured were for Node, not the engine. The tests exclude browser hashing, internet/network latency and Neon. Do not interpret these results as evidence that the C++ path is faster.

## Defects, untested scenarios, and readiness blockers

### Confirmed defect

An expired but not revoked share row still blocks creating a replacement link because the unique-active lookup uses `revoked_at IS NULL` and does not filter `expires_at > NOW()`. Reproduction: create a link, let its link expiry pass while the transfer remains valid, then request another link without revoking the old one; the repository raises `ACTIVE_SHARE_EXISTS`. Impact is limited to replacement-link usability; the expired token remains inaccessible. Recommend treating expired rows as inactive in the creation check/constraint strategy and adding a regression test before real-user use. Not changed in this audit.

### Untested or partially tested

- Real browser upload, recipient download, clipboard copy and page rendering.
- Browser refresh/tab closure, same-file reselection, IndexedDB denial/loss, and cross-browser resume.
- Real internet interruption during a chunk and process termination at the exact durable-write/ACK boundary.
- Full expiry sequence against an isolated real PostgreSQL database, including injected database failures and actual advisory lock contention.
- Linux build/runtime and cross-platform filesystem semantics.
- Engine process CPU and RSS; resource pressure with many files or slow disks.
- Malware scanning and production abuse/rate controls.
- Current C++ CTest run: unable to complete because local loopback sockets were denied in the restricted run; elevated retry was blocked by an approval-service usage limit. Historical Phase 4.6H reported 5/5 Debug and Release, but this does not replace current verification.

### Production-readiness issues carried forward from Phase 4.6H

- Browser automation, frontend lint and real-browser workflows are not configured.
- Live PostgreSQL failure injection is absent.
- Abrupt process termination at the chunk ACK boundary is unverified; process-crash recovery tests do not prove OS crash or power-loss durability.
- Linux has not been built or tested.
- Engine CPU/RSS is not measured.
- GCC `-Wconversion` warning at `relay-engine/src/transport/tcp_server.cpp:361` remains documented in Phase 4.6H.
- Engine-backed uploads are opt-in while the non-empty browser workflow depends on them; operators can misconfigure the demo and encounter failed uploads.
- Expired share rows can block replacement link creation as described above.

These are significant blockers for unattended real-user service, but the existing local installation is suitable for a controlled demonstration after the operator configures PostgreSQL, storage roots, engine, and environment variables. Do not connect this demo configuration to production data without resolving the outstanding items and adding operational controls.

## What a person can do with Relay today

A person can select a file up to 100 MiB, let Relay verify it, and create a temporary link they can send to someone else. The recipient can open the link without an account and download the file; the sender can revoke the link. For non-empty uploads, the operator must have enabled and configured the separate transfer engine. Interrupted uploads are designed to resume after the sender chooses the same file again. Expired transfers are blocked and cleaned up in the background. These flows are implemented and substantially covered by automated tests, but the complete experience has not yet been verified in a real browser or against a live PostgreSQL deployment.
