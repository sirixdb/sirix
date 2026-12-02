---
kind: row
---
| A synchronous revision-cache view waited under resource locks for a load on the common pool occupied by its own callers. | A synchronous cache view must never depend on the common pool, including writer-supplied futures: publish already-computed metadata with a completed future. Ordinary tests must use an owned executor for blocking product calls, and a forked regression must pin low pool sizes. Flush timeout evidence and halt rather than trusting interruption or shutdown hooks. | [Replacement starvation](postmortems/2026-12-replacement-common-pool-starvation.md), `ResourceReplacementForkedJvmTest`, `TimeoutThreadDumpExtensionTest` |
