# Relay Phase 4.7 — Large File Support

**Status:** Implemented and verified locally through the 2 GiB engine-backed path. The engine does not parallelize chunks within one file; chunk requests remain sequential and resumable. No performance improvement is claimed.

## Scope and architecture

Phase 4.7 raises the engine-backed transfer ceiling while preserving bounded memory, storage, and protocol behavior. Browser uploads remain 512 KiB chunks sent sequentially; independent uploads use the existing bounded admission pool. The Node-only multipart compatibility route remains separately limited. Node owns HTTP/API policy, PostgreSQL metadata, application-storage publication, shares and downloads. The C++ engine owns its private staging files and chunk writes. Export copies bytes into the distinct Node-managed application storage; the two processes do not write the same file.

No database schema or migration change was needed. PostgreSQL file-size columns already use `BIGINT`; the application limits conversion to JavaScript `Number` to at most 2 GiB, which is exactly representable. Chunk sizes and offsets remain within the existing protocol types.

## Enforced limits

| Layer | Default / maximum | Notes |
| --- | --- | --- |
| Browser engine-upload picker | 2 GiB default; configurable with `VITE_MAX_ENGINE_UPLOAD_BYTES`, hard UI ceiling 2 GiB | Build-time browser setting should match or be below the backend setting. It is a usability guard, not the server security boundary. |
| Backend engine upload | 2 GiB default; configurable lower, schema rejects higher | `MAX_ENGINE_UPLOAD_BYTES`; used by one-shot and resumable engine upload endpoints. |
| Node-only multipart compatibility upload | 100 MiB default, independently configurable with `MAX_UPLOAD_BYTES` | Kept separate to avoid silently increasing memory/disk pressure on the compatibility route. |
| C++ engine file | 2 GiB default compiled configuration | Rejects larger BEGIN metadata. |
| Engine chunk | 512 KiB; 4096 chunks for 2 GiB | Sequential within a transfer; requests can be resumed from durable checkpoint receipts. |
| Engine private staging | 10 GiB declared aggregate bytes; 8 active sessions; 4096 retained files | Existing engine limits remain. The Node supervisor admits 2 concurrent uploads by default and permits configured values 1–3. |
| Upload / I/O deadlines | Node one-shot upload default 15 minutes; engine chunk inactivity 120 seconds; engine frame I/O default 30 seconds | Existing bounded deadlines; the frame default was raised from 5 seconds after large export testing showed a 1 GiB export could time out under backpressure. Maximum configured engine timeout remains bounded. |

The 2 GiB engine cap is below the 20,480 protocol chunk-count limit (4096 chunks at 512 KiB). The engine's 262,144 aggregate receipt limit remains in effect. Busboy uses a one-byte sentinel above the configured byte limit because its file-size event treats reaching the limit as truncation; the upload service still enforces the actual configured cap. This allows exact-limit files while rejecting larger content.

A full engine upload temporarily requires space for both the private staging artifact and the separate application-storage copy. At the 2 GiB maximum, plan for roughly 4 GiB of file data across those storage locations, plus filesystem and checkpoint overhead. The engine's 10 GiB quota accounts declared staging sizes, not guaranteed physical reservation. Application storage has no matching aggregate quota in this phase. Disk-full behavior is handled as a failed operation with publication cleanup/retry semantics, but was not fault-injected in the large-file tests.

The upload, hash, export, application publication and download paths stream data; they do not buffer the entire file in Node or the browser. The resumable chunk service holds at most one 512 KiB chunk plus stream/parser overhead. The 2 GiB browser upload uses incremental SHA-256 and per-chunk slicing. Range downloads stream only the requested range.

## Correctness fixes found during scale-up

- **Inclusive multipart boundary:** Busboy marks a file truncated at the configured `fileSize` threshold. Passing the exact application limit caused a valid exact-2-GiB multipart upload to fail with 413. Both multipart controllers now permit one sentinel byte; services reject beyond the configured limit. Regression coverage verifies exact-limit acceptance on the compatibility route and engine limit enforcement.
- **Slow large export deadline:** The 5-second default C++ frame I/O timeout expired during a 1 GiB export after the engine had sent approximately 256 MiB. Raising the default to 30 seconds keeps the operation bounded while tolerating local disk backpressure. The 512 MiB and 1 GiB complete lifecycles passed after this correction.

## Verification performed

### C++ engine

- Toolchain: MSYS2 UCRT64 GCC 16.2.0, CMake 4.5.1, Ninja 1.13.2, Windows 11.
- Fresh Debug and Release configurations and builds succeeded.
- Debug CTest: **5/5 passed**.
- Release CTest: **5/5 passed**.
- One existing `-Wconversion` warning in `tcp_server.cpp` remains; it did not fail either build.

### Backend and frontend

- Backend `npm run build`: passed.
- Complete backend suite with `RELAY_ENGINE_EXECUTABLE` set to the Release engine: **12 test files passed, 1 skipped; 105 tests passed, 3 skipped, 108 total**.
- Real-engine `engine-large-file.integration.test.ts` at 512 MiB and 1 GiB: **1 test file passed; 3 tests passed**. The tests generated deterministic fixture files incrementally and verified final size/hash, sharing, bounded range download and HEAD metadata. Timings below are from this run.
- Frontend `npm run build`: passed.
- Frontend SHA-256 boundary/streaming checks: **9 passed**.

### Largest tested transfer

A separate opt-in run completed the **2 GiB** real-engine one-shot path. It verified upload, engine finalization, export/publication to application storage, streaming SHA-256 and exact file size, share-link creation, a 32-byte HTTP Range response, and HEAD Content-Length. The 2 GiB run took **127.59 seconds** in the local test environment. A separate 2 GiB resumable test used sparse/preallocated staging, confirmed checkpoint recovery across an orderly engine restart, accepted the next chunk, and cancelled the upload. This resume test validates 4096-chunk metadata and recovery around a small number of actual chunks; it does not send all 4096 chunks.

The large lifecycle harness uses deterministic generated data, a local real C++ process, test in-memory metadata/repository adapters and local application storage. It does not use Neon or a browser automation run. No production data was read or modified.

## Local benchmark

The existing comparison benchmark was run on the same Windows host for **100 MiB**, the largest comparable workload supported by the default Node-only path, with one concurrent upload and three repetitions:

- Host: Windows 10.0.26300 x64, Intel Core i5-13420H, 12 logical CPUs, 16.8 GB RAM, Node 22.16.0.
- Node-only: median 313.8 ms (294.1–315.6 ms), approximately 318.68 MiB/s; Node CPU 484 ms; Node RSS 109.2 MiB.
- Engine-backed: median 4346.1 ms (4120.2–4382.3 ms), approximately 23.01 MiB/s; Node CPU 1391 ms; Node RSS 112.1 MiB.
- Engine process CPU/RSS was not measured. Recovery probe: 111.9 ms, one accepted chunk.

In this harness the Node-only route was faster. The result is a single-machine, small-sample local measurement, not a general performance conclusion; benchmark paths and work differ, and no improvement is claimed. The large-file lifecycle JSON reports Node RSS at completion, not peak RSS or C++ process resources. At 512 MiB the observed Node RSS was 119.5 MiB; at 1 GiB it was 124.5 MiB. Those figures support bounded streaming behavior in these runs but are not formal memory ceilings.

## Remaining limits and unverified areas

- The Node-only path was not raised above its 100 MiB default; engine-backed capacity is the 2 GiB path.
- No Linux build or Linux filesystem behavior was verified in this phase.
- Large-file runs used test adapters rather than live Neon/PostgreSQL, and browser behavior was not exercised by automated browser tests.
- The 2 GiB resumable restart test did not transmit a complete 2 GiB via all 4096 chunk requests; the complete 2 GiB one-shot path was separately verified end to end.
- No abrupt power-loss guarantee is claimed. Existing checkpoint documentation distinguishes process-crash recovery from OS-crash and power-loss durability.
- The tests do not measure peak engine RSS/CPU or simulate actual disk exhaustion and device/filesystem corruption.
- Multiple simultaneous maximum-sized uploads were not run. Existing admission, active-session and staging-byte caps remain the safeguards.
- The original C++ prototype directories were not modified. No commit or push was performed.
