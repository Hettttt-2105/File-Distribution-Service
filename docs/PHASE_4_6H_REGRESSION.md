# Relay Phase 4.6H — Regression, Reliability and Benchmarking

## Findings and changes

The audit found one concrete Phase 4.6G concurrency defect. Resumable status requests acquired an upload-pool lease, so they could receive overload rejection when upload slots were all occupied, even though Node owns a separate authenticated control connection. Status reconciliation now uses `EngineSupervisor.getTransferStatus()` on that control connection. If its single in-flight status operation is already busy, the API returns a retryable 503 (`ENGINE_STATUS_BUSY`) instead of an unhandled 500. Publication triggered by an `ENGINE_READY` status still acquires an upload lease.

Added real-engine coverage proving that status works while all upload leases are held, and proving an acknowledged chunk prefix survives stopping and restarting the engine with the same storage root. The test resumes the remaining chunk, finalizes, verifies READY metadata and compares the published application file bytes. Existing C++ checkpoint recovery tests cover the lower-level persisted-checkpoint behavior.

No other production correctness defect was confirmed in this phase. No database migration or dependency was added. The Node-only upload path, protocol-v2 authentication, separate engine/application storage roots, public share/download behavior, and existing cleanup order remain in place.

## Coverage reviewed and invariants

Existing tests already cover many failure cases; the phase did not duplicate them. The full backend suite includes publication no-clobber and digest rejection, ambiguous READY database transition, engine-release failure, stale `EXPORTING` reconciliation, expiry ordering, application deletion/release/database deletion retries, cleanup lock contention/idempotency, Node-only upload success and failure, share-link lifecycle, download behavior, and HTTP range handling. The C++ suite covers framed TCP edge cases, bounded connections, chunk duplicate handling, durable checkpoint recovery, cleanup, and storage quotas.

The new real-engine integration test verifies that after restart the engine reports the durable accepted-chunk count, accepts the next chunk, and produces an application-published file with the expected size and SHA-256. Existing upload and share/download regression tests passed with the complete backend suite. No incomplete transfer was made publicly READY by these tests.

Coverage limits: the real restart integration uses orderly supervisor shutdown after a durable ACK, then starts a new engine on the same root. It does not kill the process in the narrow interval after disk/checkpoint persistence and before the ACK reaches Node. C++ checkpoint tests exercise recovery from persisted state, while service/controller fault tests use controlled fakes. Database transaction failure scenarios were not injected against a live Neon/PostgreSQL instance. Browser refresh, tab closure, reselection, IndexedDB loss and in-flight reload were not tested in a real browser.

## Verification results

- C++ MSYS2 UCRT64 GCC 16.2.0 clean Debug build: passed.
- Debug CTest: 5/5 passed.
- C++ MSYS2 UCRT64 GCC 16.2.0 clean Release build: passed.
- Release CTest: 5/5 passed.
- Backend TypeScript production build: passed.
- Complete backend suite with `RELAY_ENGINE_EXECUTABLE=..\relay-engine\build-46g-release\relay-engine.exe`: **12 test files passed; 96 passed, 1 skipped (97 total)**.
- The skipped backend test is `cleanup.worker.test.ts`'s symlink deletion case, intentionally skipped on Windows because its target behavior is POSIX-specific.
- Real engine upload tests are included in the full suite; the focused engine-upload integration previously passed 4/4 after adding restart recovery.
- Frontend TypeScript/Vite production build: passed.
- Frontend incremental SHA-256 test: 9/9 vectors passed.
- `git diff --check`: final result recorded after this document was written.

Frontend `package.json` has no lint script, browser test runner, or browser automation dependency. No large browser framework was added. There are no separate resumable-service or IndexedDB automated frontend tests; their behavior is covered only by source review, the SHA implementation vectors, and backend real-process/API integration where applicable.

No Linux environment was available or used. No cross-platform claim is made. Existing GCC builds emit a `-Wconversion` warning in `relay-engine/src/transport/tcp_server.cpp:361` converting the configured `size_t` chunk limit to `uint32_t`; it did not fail either build.

## Reproducible benchmark

Run from `backend/` after building the Release engine:

```powershell
$env:PATH = 'C:\msys64\ucrt64\bin;' + $env:PATH
$env:RELAY_ENGINE_EXECUTABLE = '..\relay-engine\build-46g-release\relay-engine.exe'
$env:RELAY_BENCH_REPETITIONS = '5'
$env:RELAY_BENCH_UPLOADS = '2'
npm run benchmark:engine
```

The script prints OS, CPU, logical core count, RAM, Node/engine versions, warm-up and repetition count. It runs one warm-up and five samples per case, with two files per sample, at concurrency one and two, for both 1 MiB and 16 MiB files. It reports median, min/max spread, per-upload times, aggregate throughput, Node CPU time and sampled peak Node RSS. It also measures engine restart plus checkpoint recovery; this timing includes process startup and cannot isolate recovery alone.

The Node-only case executes `TransferService` into application storage. The engine-backed case executes the engine upload, finalize, export, independent application-storage verification/publication and engine artifact release. Engine launch is excluded from upload timing. This is an end-to-end backend path comparison; Node-only writes its payload once while the engine path stages and then exports it, so the results describe the current product paths and should not be interpreted as a language-only comparison. File hashing and source generation are deterministic; generated storage is removed outside each timed sample.

Environment: Windows 11 (`Windows_NT 10.0.26300`), x64, Intel Core i5-13420H, 12 logical CPUs, approximately 16.8 GB RAM, Node v22.16.0, MSYS2 UCRT64 GCC 16.2.0, CMake 4.5.1, C++ Release executable. Results from five measured samples after one warm-up:

| Path | File size × uploads | Concurrent uploads | Median total | Min–max | Median aggregate throughput | Median Node CPU | Median peak Node RSS |
|---|---:|---:|---:|---:|---:|---:|---:|
| Node-only | 1 MiB × 2 | 1 | 30.0 ms | 26.2–39.6 ms | 66.70 MiB/s | 31 ms | 91.5 MiB |
| Engine-backed | 1 MiB × 2 | 1 | 151.1 ms | 123.0–179.2 ms | 13.24 MiB/s | 47 ms | 100.6 MiB |
| Node-only | 1 MiB × 2 | 2 | 17.2 ms | 16.6–20.5 ms | 116.49 MiB/s | 32 ms | 91.3 MiB |
| Engine-backed | 1 MiB × 2 | 2 | 102.7 ms | 95.2–106.6 ms | 19.47 MiB/s | 47 ms | 112.7 MiB |
| Node-only | 16 MiB × 2 | 1 | 130.2 ms | 126.5–206.1 ms | 245.70 MiB/s | 187 ms | 115.2 MiB |
| Engine-backed | 16 MiB × 2 | 1 | 1,137.7 ms | 999.3–1,718.4 ms | 28.13 MiB/s | 546 ms | 114.8 MiB |
| Node-only | 16 MiB × 2 | 2 | 133.9 ms | 118.8–156.1 ms | 238.91 MiB/s | 204 ms | 114.2 MiB |
| Engine-backed | 16 MiB × 2 | 2 | 691.2 ms | 674.6–708.9 ms | 46.30 MiB/s | 655 ms | 131.6 MiB |

The engine restart plus recovery sample was **83.9 ms** and restored one accepted chunk. The engine process's own CPU and RSS were not measured; CPU and memory columns are Node-process measurements only. Samples use local filesystems and do not include Neon or browser hashing/network latency. In these samples, the Node-only path completed faster; this is an observation for this hardware and harness, not a universal performance conclusion. The engine's store-wide mutex remains a likely concurrency bottleneck, and additional trials on other machines/filesystems are needed before tuning it.

## Changed files in Phase 4.6H

- `backend/src/modules/transfers/engine-upload.service.ts`
- `backend/src/modules/transfers/engine-resumable.controller.ts`
- `backend/tests/engine-resumable.controller.test.ts`
- `backend/tests/engine-resumable.test.ts`
- `backend/tests/engine-upload.integration.test.ts`
- `backend/scripts/engine-concurrency-benchmark.ts`
- `docs/PHASE_4_6H_REGRESSION.md`

The Phase 4.6G implementation is part of the repository baseline and is not repeated in this phase-specific file list.

## Remaining risks

Before production use, add real-browser refresh/reselection and cancellation coverage, database fault-injection/integration tests against PostgreSQL, abrupt process termination at protocol durability boundaries, repeat benchmarks with engine-process resource metrics, and Linux build/test verification. The current store mutex serializes state-changing work. C++ filesystem durability limits for OS crash and power loss remain as documented in `relay-engine/README.md`. No commit or push was performed.
