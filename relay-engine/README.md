# Relay Engine — TCP Transport and Chunk Protocol

Phase 4.2 provides a local framed TCP transport. Phase 4.3 adds an application-level chunk protocol and bounded transfer state. Phase 4.4 creates staging files, writes validated chunks at positioned offsets, checks per-chunk SHA-256, and verifies the whole-file SHA-256 during finalization. This remains a local engine foundation rather than a production-ready service.

There is no download, chunk scheduling, persistent checkpointing, crash recovery, PostgreSQL or Node.js integration, authentication, or encryption. The original `Part1`, `Part2_Case1`, `Part2_Case2`, and `Part2_Case2_Enhanced` projects are separate and unchanged.

## Architecture

- `SocketRuntime` owns Winsock startup/cleanup on Windows and is a no-op RAII lifetime on Linux.
- `TcpSocket` is a move-only RAII TCP stream. Native `SOCKET` and POSIX descriptor types stay in `src/transport/tcp_socket.cpp`.
- `TcpListener` binds only IPv4 loopback addresses (`127.0.0.0/8`). The default is `127.0.0.1`; public/non-loopback binds are rejected.
- `TcpServer` handles one client at a time. It uses finite readiness waits, connection and whole-frame I/O deadlines, and no detached threads. A `SHUTDOWN` request acknowledges and stops the server loop.
- `TcpClient` connects, sends `PING`, checks `PONG` and the request ID, or sends a local `SHUTDOWN` request.
- Application message serialization lives in `transfer/protocol.*`; `TransferSessionStore` validates transfer geometry, coordinates storage, tracks accepted chunk metadata in memory, and dispatches acknowledgements.
- `LocalStorage` owns staging file handles. POSIX uses directory-relative opens with `O_NOFOLLOW`, `pwrite`, `pread`, and `fsync`; Windows uses reparse-point checks and positioned operations serialized around the file handle. Staging paths use validated UUIDs under `<storage-root>/staging/<transfer-id>/<file-id>.part`.
- SHA-256 uses OpenSSL EVP. A chunk is hashed before writing; the accepted receipt is recorded only after the positioned write and file sync succeed. Repeated matching chunks are rehashed and acknowledged without rewriting. Finalization hashes the complete staged file and compares the optional whole-file digest.
- `encode_frame`, `decode_frame_header`, and `decode_frame` are independent of sockets and can be unit-tested without networking. The header is checked against the configured payload limit before payload allocation.

The current local protocol has **no authentication**. Loopback binding limits remote exposure but does not protect against other local processes. Authentication and authorization are mandatory before exposing engine operations to backend requests.

## Frame format

The fixed header is 14 bytes. All multibyte fields use Big Endian/network byte order.

| Offset | Field | Size | Value/meaning |
|---:|---|---:|---|
| 0 | Magic | 4 bytes | ASCII `RLY1` |
| 4 | Protocol version | 1 byte | `0x01` |
| 5 | Opcode | 1 byte | `0x01` PING, `0x02` PONG, `0x03` ERROR, `0x04` SHUTDOWN, application opcodes `0x10`–`0x16` below |
| 6 | Request ID | 4 bytes | Unsigned Big Endian ID echoed in the response |
| 10 | Payload length | 4 bytes | Unsigned Big Endian byte count |

The payload follows immediately. The default maximum frame payload is 1 MiB. Incoming frame lengths are validated before frame payload allocation. All multibyte application fields are Big Endian. Strings use a 16-bit byte length followed by UTF-8 bytes; chunk payloads have a 32-bit length followed by exactly that many raw bytes. No application field relies on a terminator or whitespace parsing.

## Phase 4.3 application protocol

Existing transport opcodes `0x01`–`0x04` remain unchanged. New application opcodes occupy `0x10`–`0x16`:

| Opcode | Message | Payload fields (in order) |
|---:|---|---|
| `0x10` | `BEGIN_TRANSFER` | transfer ID string, file ID string, file size u64, chunk size u32, total chunks u64, hash-present u8, optional SHA-256 string |
| `0x11` | `BEGIN_TRANSFER_ACK` | transfer ID, file ID, accepted chunk size u32, total chunks u64, session state u8 |
| `0x12` | `CHUNK_DATA` | transfer ID, file ID, chunk index u64, offset u64, payload length u32, expected SHA-256 string, binary payload |
| `0x13` | `CHUNK_ACK` | transfer ID, file ID, chunk index u64, accepted u8, error code u16 (zero when accepted) |
| `0x14` | `FINALIZE_TRANSFER` | transfer ID, file ID |
| `0x15` | `FINALIZE_TRANSFER_ACK` | transfer ID, file ID, finalized u8, missing chunk count u64 |
| `0x16` | `TRANSFER_ERROR` | error code u16, message string |

Transfer and file IDs must be canonical 36-character UUID text. SHA-256 fields must be 64 hexadecimal characters, but the digest is **not computed or checked** in this phase. Empty files are not supported; file size and chunk count must be positive. Chunk count must equal `ceil(file_size / chunk_size)`. Chunk indices are zero-based, and offset is `index * chunk_size`; only the last chunk may be shorter.

### State and retry behavior

```text
CREATED -> RECEIVING -> READY_TO_FINALIZE -> FINALIZED
    \_____________________ conflict __________________> FAILED
```

Receiving a valid chunk moves the session to `RECEIVING`; accepting all chunks moves it to `READY_TO_FINALIZE`. Finalization with missing chunks returns an acknowledgement with the missing count and leaves the session open. A complete transfer can be finalized once. A repeated chunk is accepted if offset, length, and expected hash match the recorded metadata. A conflicting duplicate marks the session `FAILED`. Chunks after finalization and all chunks for failed sessions are rejected. Since bytes are neither retained nor hashed, this is metadata-level idempotency only, not content integrity.

### Resource limits

Defaults in `EngineConfig`: maximum file size 10 GiB, aggregate declared staging size 10 GiB, chunk size 512 KiB, 20,480 chunks per transfer, 8 in-memory sessions, and 1 MiB application/frame payload. The total possible chunk receipt count across configured sessions is capped at 262,144. Chunk size is additionally constrained by the 162-byte chunk metadata and configured frame payload. These limits are configurable through `EngineConfig`, validated at server start, and constrain allocations/state growth. The engine does not evict sessions in this phase; reaching a cap rejects new transfers.

### Example message flow

```text
BEGIN_TRANSFER -> BEGIN_TRANSFER_ACK(CREATED)
CHUNK_DATA(0)  -> CHUNK_ACK(accepted)
...            -> ...
CHUNK_DATA(last)-> CHUNK_ACK(accepted), session becomes READY_TO_FINALIZE
FINALIZE_TRANSFER -> FINALIZE_TRANSFER_ACK(finalized)
```

The protocol is exercised over loopback TCP and writes validated chunks into staging files. Chunk SHA-256 is verified before writes; the whole-file digest is calculated at finalization and compared when supplied. Session metadata is not durable: after process exit, the engine cannot determine which chunks were accepted, and leftover staging files are not reconciled or cleaned up. Bounded parallel chunk workers, authentication, and Node.js integration remain future work. Authentication and authorization must be implemented before backend integration.

## Build on Windows with MSYS2 UCRT64

Use the installed UCRT64 toolchain from an MSYS2 UCRT64 shell, or invoke its tools by full path. No package installation is performed by this project. Required tools are GCC 16+, CMake, Ninja, and OpenSSL Crypto development files (OpenSSL 1.1.1 or newer).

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

Start the server in one terminal. The default bind is `127.0.0.1:5056`.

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
& .\relay-engine\build\relay-engine.exe --server --host 127.0.0.1 --port 5056 --io-timeout-ms 5000
& .\relay-engine\build\relay-engine.exe --client --host 127.0.0.1 --port 5056 --connection-timeout-ms 3000
```

Other supported configuration arguments are `--worker-threads`, `--max-frame-bytes`, and `--max-payload-bytes`. `worker-threads` is retained configuration for the future engine; the current synchronous server does not create a worker pool.

The default staging root is `relay-data` relative to the current working directory. Set it explicitly with `--storage-root C:\RelayData`. Generated staging files are ignored by Git. This phase leaves finalized files in the staging tree; it does not publish or clean them up.

## Tests

```powershell
ctest --test-dir relay-engine/build --output-on-failure
```

CTest registers unit tests for framing, application serialization, Big Endian fields, transfer validation/state/idempotency, staging writes, SHA-256, configuration, version, and chunk metadata. The loopback integration test uses an OS-selected port and checks PING/PONG, application begin/chunk/finalize, malformed application messages and their per-connection rejection limit, client disconnect, I/O timeout handling, and graceful shutdown. Tests require no internet access or external test framework.

## Current limitations

- Synchronous, one-client-at-a-time server; no worker pool, queue, or overload control.
- Loopback TCP only; no authentication, TLS, or remote listener.
- `SHUTDOWN` is intentionally unauthenticated and any local process able to connect can request it. Do not expose the port outside the host.
- Timeout is applied to each complete frame read/write, not as an overall multi-frame session deadline.
- Staging bytes are written and hashed, but session metadata is in memory only. There is no checkpoint journal, restart recovery, or orphan cleanup.
- No bounded parallel worker pool, authentication, or backend integration.
- Linux implementation is kept portable in source but has not been verified by a Linux build in this milestone.
