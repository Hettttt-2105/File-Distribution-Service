# Relay — Competitive Analysis & Differentiation

**Document Version:** 1.0.0  
**Date:** 2026-12-07  
**Project Name:** Relay — *Transfer files. Not limitations.*

---

## Table of Contents

1. [Research Methodology & Caveats](#1-research-methodology--caveats)
2. [Competitor Overview & 14-Dimension Matrix](#2-competitor-overview--14-dimension-matrix)
3. [Relay's Proposed Differentiation (Honest Engineering Analysis)](#3-relays-proposed-differentiation-honest-engineering-analysis)
4. [Honest Competitive Positioning](#4-honest-competitive-positioning)
5. [Honest Conclusion](#5-honest-conclusion)
6. [References & Source URLs](#6-references--source-urls)

---

## 1. Research Methodology & Caveats

This analysis compares **Relay (proposed design)** against four established temporary file-transfer services: **WeTransfer**, **Wormhole**, **Smash**, and **SwissTransfer**.

To maintain technical honesty:
1. **Public Documentation vs. Internal Implementation:** Competitor internals (such as exact server-side chunk sizes, proprietary CDN retry heuristics, or private TCP tuning) are closed-source unless explicitly documented (e.g., Wormhole's client-side encryption architecture). We never claim a competitor lacks an internal feature unless verified.
2. **Dynamic Plan & Regional Limits:** Free-tier quotas, retention windows, and feature gates change frequently by plan and region; figures below reflect publicly documented policies as of 2025–2026.
3. **Proposed vs. Proven:** Relay's web platform is **planned**. Relay does **not** currently outperform established services in production speed or reliability; any claimed differentiation must later be validated via controlled benchmarks.

---

## 2. Competitor Overview & 14-Dimension Matrix

| Dimension | WeTransfer (Free Tier) | Wormhole (`wormhole.app`) | Smash (`fromsmash.com`) | SwissTransfer (`swisstransfer.com`) | Relay *(Proposed MVP)* |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **1. Temporary Sharing** | Yes (core focus) | Yes (core focus) | Yes (core focus) | Yes (core focus) | Yes (core focus) |
| **2. Guest Access (Send / Receive)** | Recipients: No account; Senders: email verification / free tier policies apply | Send & receive without account | Send & receive without account | Send & receive without account (email verification/notification used on send) | Guest send (`manage_token`) & zero-registration receive |
| **3. Maximum File Size (Free)** | Up to **3 GB** total across **10 transfers** per rolling 30-day window | Up to **10 GB** total per link (<= 5 GB server-stored; 5–10 GB P2P) | **No hard limit** on free tier (> 2 GB placed in lower-priority queue) | Up to **50 GB** per transfer, unlimited monthly transfers | **1 GB** (Guest) / **2 GB** (Registered) MVP default (configurable) |
| **4. File Expiration (Free)** | **3 days** on free tier | **24 hours** automatic deletion | **7 days** (up to 30 days on paid plans) | Configurable **1, 3, 7, 15, or 30 days** | **7 days** default (after verification; configurable presets) |
| **5. Pause & Resume** | Browser HTTP uploads; lacks robust cross-crash resume on free web uploads | Standard browser upload; P2P 5–10 GB requires keeping sender tab open | Standard web upload; lacks persistent cross-session resume state on web | Standard web upload; interruptions on free web UI typically restart | **Planned core feature:** persistent chunk state & pause/resume |
| **6. Chunk-Based Transfers** | Internal web upload chunking details not publicly exposed as user control | Streams encrypted chunks (uses RFC 8188 streaming encryption) | Internal upload mechanics not publicly documented | Internal upload mechanics not publicly documented | **Explicit & observable:** `4 MiB` chunks with DB + C++ bitmap state |
| **7. Parallel Transfer Mechanism** | Not exposed to users | Not exposed as user-configurable parallelism | Priority queuing (> 2 GB queued on free tier) | Not exposed as user-configurable parallelism | **Planned:** configurable parallel chunk workers (`3–4` default) |
| **8. Download Experience** | Individual files or "Download all" archive | Individual or archive; 5–10 GB P2P requires sender online | Individual or archive download | Individual or ZIP ("Download All" capped around **10 GB** for ZIP) | Individual (HTTP `Range` resumable) + memory-bounded streaming ZIP |
| **9. Sharing Controls** | Password protection on supported tiers; expired recovery paid-only | Link + key in URL fragment (`#key`); minimal policy toggles | Free password protection (min 4 chars); custom expiry on paid | Optional password; download limits (`1, 20, 100, 250` on free) | Optional password, custom TTL, revocation, optional download limits |
| **10. Transfer Integrity** | Standard TLS/HTTPS transport | Client-side **128-bit AES-GCM** authenticated encryption | Standard TLS/HTTPS transport | Standard TLS/HTTPS transport | Per-chunk + whole-file **SHA-256** verification + HTTPS |
| **11. Network Failure Recovery** | Limited on free browser upload drops | Tab-dependent for > 5 GB P2P | Sensitive to session drops on large transfers | Sensitive to browser/network drops on massive free transfers | **Core design goal:** per-chunk auto-retry + server-restart recovery |
| **12. Technical Transparency** | Closed commercial SaaS | Publishes cryptographic design details | Closed commercial SaaS | Closed commercial SaaS (Infomaniak) | Open architecture, visible retry/speed/chunk telemetry |
| **13. Privacy & Security** | TLS + server-side storage (no zero-knowledge E2EE) | **True zero-knowledge E2EE** (key stays in URL `#fragment`) | TLS + password option (password not stored in plaintext) | TLS + Swiss hosting (Infomaniak privacy focus) + password | TLS + Argon2id passwords + hashed tokens (not E2EE in MVP) |
| **14. Custom Transfer Engine** | Cloud/CDN HTTP pipeline | WebRTC P2P + encrypted blob store | Cloud HTTP pipeline + priority queue | Cloud HTTP pipeline | **Dedicated C++ engine (`relay-engine`)** |

---

## 3. Relay's Proposed Differentiation (Honest Engineering Analysis)

### A. Custom C++ Transfer Engine
- **Architectural Value:** Offloads heavy byte-stream framing, `pwrite()` positioned disk I/O, SHA-256 verification, and WAL/checkpoint state from the Node.js event loop into a bounded C++ worker pool. Also enables direct fault-injection testing (`should_fail`) carried forward from the Computer Networks foundation.
- **Limitations:** Web browsers still communicate with Node.js over HTTPS rather than raw TCP directly into C++, meaning the C++ engine sits behind the API gateway rather than eliminating HTTP overhead on the client-to-server hop.

### B. Resumable Chunk-Based Transfers
- Existing quick-share web services emphasize one-shot convenience and often force restarts when a browser tab crashes or Wi-Fi drops mid-upload.
- Relay persists every committed chunk in PostgreSQL + `relay-engine` checkpoints so interrupted transfers resume cleanly across both client disconnects and backend restarts—a direct upgrade over the existing C++ `Part2_Case2` prototype (where server restart wiped in-memory `server_sessions`).

### C. Parallel Chunk Processing — Benefits, Trade-offs & When It Does NOT Help
- **Expected Benefits:** Reduces head-of-line blocking on lossy/high-BDP connections and accelerates multi-gigabyte single files compared to `Part2_Case2_Enhanced`'s whole-file partitioning.
- **Trade-offs:** Higher memory/FD concurrency on the server, random-offset disk I/O (`pwrite` fragmentation), and browser per-origin HTTP/1.1 connection limits (mitigated by HTTP/2).
- **When Parallelism Does NOT Help:**
  1. **Small files (`<= chunk_size`):** Synchronization and connection overhead outweigh gains.
  2. **Saturated local uplink:** If a user's home ISP upload bandwidth (`e.g., 10 Mbps`) is already 100% utilized by 1 TCP stream, 4 parallel streams will not exceed `10 Mbps` and only add contention.
  3. **Slow HDD / IOPS-bound server disk:** Concurrent `pwrite()` calls across multiple files can degrade throughput on spinning disks due to head seeking.

### D. Engineering-Focused Reliability
- Explicit per-chunk and whole-file SHA-256 verification (`FR-09`), idempotent chunk retries (`FR-07`), and live retry/speed telemetry (`FR-18`) turn reliability into a visible, testable engineering feature rather than a black box.

### E. Guest-First Sharing
- Senders upload without accounts using a cryptographically random `manage_token` (`FR-22b`), and recipients download without registration (`FR-15`, `FR-16`).

### F. Temporary Storage Model
- Default 7-day post-verification TTL (`FR-21`) plus 24-hour incomplete-upload cleanup (`FR-24`) caps steady-state storage growth.
- **Cost Reality:** Temporary retention minimizes *long-term storage* costs, **not** peak disk bursts or *egress bandwidth* costs—which remain significant unless paired with zero-egress storage (e.g., Cloudflare R2 in Phase 7).

---

## 4. Honest Competitive Positioning

| Competitor | Primary Purpose | Verified Features | Documented Limitations | Relay's Proposed Approach | Areas Where Relay Has NO Proven Advantage Yet |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **WeTransfer** | Mainstream commercial file transfer | Polished UX, 3 GB/10 transfers per 30 days free, password options | 3-day free expiry; weak free-tier interrupted-upload resume; paid gate for larger quotas/recovery | 7-day default expiry, explicit chunk resume, open engineering telemetry | Brand trust, global CDN edge PoPs, mobile apps, email delivery workflows |
| **Wormhole** | Privacy-first ephemeral sharing | Up to 10 GB free; true client-side 128-bit AES-GCM E2EE (`#key` in URL); 5–10 GB P2P | 24-hour max expiry; P2P transfers > 5 GB require sender tab to stay open | 7-day expiry, asynchronous server-backed delivery without keeping sender tab open | **Zero-knowledge E2EE** (Relay MVP verifies SHA-256 server-side and does not implement browser E2EE) |
| **Smash** | Unlimited-size creative file sharing | No hard free size cap; free password protection; 7-day free retention | Free transfers > 2 GB placed in lower-priority queue | Predictable bounded quotas (`1 GB`/`2 GB` MVP) with immediate processing | Handling arbitrary 20–100+ GB free transfers out of the box |
| **SwissTransfer** | High-capacity privacy-conscious free transfer | Up to **50 GB** free; 1–30 day expiry; free download limits (`1–250`) & passwords | Download-All ZIP capped around 10 GB; limited resilience on interrupted free web uploads | Explicit chunk-level resume, server-restart recovery, live telemetry | **50 GB free capacity**, Infomaniak's Swiss data-center infrastructure & zero-cost funding model |

---

## 5. Honest Conclusion

### What Can Realistically Make Relay Stand Out
1. **Systems & Networking Depth:** As an engineering/portfolio platform, Relay's custom C++ transfer engine (`relay-engine`), formal chunk protocol, fault-injection test harness, and transparent chunk/retry telemetry differentiate it sharply from standard CRUD/S3-wrapper web apps.
2. **True Resumability Under Unstable Networks:** Explicit persistent chunk tracking surviving both client drops and server restarts addresses a genuine pain point in free browser transfer tools.
3. **Clean Guest-First Lifecycle:** Combining `manage_token` guest ownership, HTTP `Range` downloads, streaming ZIP, and automated 7-day/24-hour cleanup delivers a focused, cohesive product.

### What Will Be Difficult to Compete With
- **Massive Free Quotas & Global Edge Infrastructure:** Relay cannot match SwissTransfer's 50 GB free limit or WeTransfer/Cloudflare's global CDN edge PoPs on a zero-cost single-VPS budget.
- **Zero-Knowledge Cryptography (vs. Wormhole):** Until optional client-side E2EE is added in a later phase, Wormhole remains stronger on cryptographic privacy.

### What Must Be Demonstrated Through Benchmarks & Testing
To back up Relay's claims empirically, Phases 3–6 must produce reproducible results demonstrating:
1. **Throughput Parity/Speedup:** Parallel chunk uploads saturating high-BDP or lossy links faster than single-stream uploads.
2. **Fault-Recovery Efficiency:** Near-zero redundant byte retransmission under `1%–10%` injected chunk/socket failures.
3. **Resource Bounds:** Constant server RSS during `2 GB` uploads and `2 GB` streaming ZIP downloads.
4. **Bit-Exact Integrity:** `100%` SHA-256 match rate across forced server/network crash tests.

---

## 6. References & Source URLs

- **WeTransfer** (Free tier limits, expiration, passwords, recovery):
  - WeTransfer Pricing & Plans: https://wetransfer.com/pricing
  - WeTransfer Help / Password & Recoverable Transfers: https://wetransfer.zendesk.com/
  - Smash comparison of WeTransfer free limits (3 GB / 10 transfers / 3 days): https://fromsmash.com/
  - Fast.io & TechCrunch coverage of WeTransfer 30-day rolling cap updates
- **Wormhole** (10 GB limit, 5 GB stored vs. 5–10 GB P2P, 24h expiry, 128-bit AES-GCM & RFC 8188):
  - Wormhole Official & FAQ: https://wormhole.app/
  - Wormhole Security Model (URL fragment key & AES-GCM): https://wormhole.app/security
- **Smash** (No free size limit, > 2 GB queue, 7-day expiry, 4+ char password):
  - Smash Official & Pricing/Features: https://fromsmash.com/
  - Smash Help Center (Password protection & queue behavior): https://en.fromsmash.com/
- **SwissTransfer** (50 GB limit, 1–30 day expiry, 1–250 download cap, password, ~10 GB ZIP limit):
  - SwissTransfer Official: https://www.swisstransfer.com/
  - Infomaniak SwissTransfer Documentation & FAQ: https://www.infomaniak.com/en/support/faq/
