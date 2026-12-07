# Relay — Engineering Documentation Index

**Project:** Relay — *Transfer files. Not limitations.*  
**Version:** 1.0.0  
**Date:** 2026-12-07

---

## Documentation Suite

| Document | Purpose | Link |
| :--- | :--- | :--- |
| **Software Requirements Specification** | Product overview, problem statement, vision, scope, user types & use cases, MVP limits, `FR-01`–`FR-24`, `NFR-01`–`NFR-09`, and traceability matrix. | [REQUIREMENTS.md](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/docs/REQUIREMENTS.md) |
| **System Design & Architecture** | Audit of the existing C++ foundation, planned full-stack architecture, 10 Mermaid diagrams, PostgreSQL ER & schema, REST/WS API, redesigned C++ transfer engine (`relay-engine`), chunk protocol, storage/streaming ZIP, security threat model, testing strategy, deployment, 7-phase roadmap, limitations, and 14 open technical decisions. | [SYSTEM_DESIGN.md](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/docs/SYSTEM_DESIGN.md) |
| **Competitive Analysis** | Evidence-based comparison against WeTransfer, Wormhole, Smash, and SwissTransfer across 14 dimensions, differentiation analysis, honest positioning matrix, and citations. | [COMPETITIVE_ANALYSIS.md](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/docs/COMPETITIVE_ANALYSIS.md) |

---

## Existing Repository Foundation vs. Planned Relay Platform

The root repository contains the existing Computer Networks C++17 TCP file-distribution codebase ([Part1](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part1), [Part2_Case1](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part2_Case1), [Part2_Case2](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part2_Case2), [Part2_Case2_Enhanced](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Part2_Case2_Enhanced)), benchmark CSVs/charts ([Results](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/Results)), and [README.md](file:///c:/Users/HP/Desktop/Sem-V/CN/FinalSubmission_Group_056_069/README.md).

All files in `docs/` strictly distinguish **Existing** C++ prototype behavior from **Planned** Relay platform features. No source code, build scripts, or existing project files were modified while authoring these specifications.
