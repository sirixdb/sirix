---
kind: row
---
| A storage codec leaked its packed wire representation into ordinary cached leaves while value round trips stayed correct. | When warm state must stay unchanged, test full reads and cache-copy publication against the ordinary decoded grammar, including slot bytes and ownership; value equality alone cannot prove the boundary. | [HOT decoded cache](postmortems/2026-11-28-hot-leaf-decoded-cache.md), `HOTLeafDecodedCacheTest` |
