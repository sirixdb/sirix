---
kind: row
---
| Truncation reuses revision numbers, but nothing asked who still held a removed revision: open readers lost their pages, and a pool of idle readers inside the engine answered for a number that meant another revision by then. A refused call had already changed the writer. | When a number or an offset is reused, name every holder of the old meaning, idle ones the engine owns included, and let holder and reuse meet in one place: each side publishes itself before it looks at the other. Put every check that can refuse, the limits of the platform included, before the first change. | [Truncation under open readers](postmortems/2026-12-truncate-under-open-readers.md), `TruncateReaderFenceConformanceTest` |
