---
kind: row
---
| Representation-specific fixtures silently became mode-zero fixtures after a writer-policy change; other goldens and benchmarks still required the former default. | Pin the production writer policy separately from reader formats. Build defined packed inputs under an explicit test policy and assert the representation before checking behavior; give benchmark controls matching logical contents. | [Packed fixture coverage](postmortems/2026-11-29-hot-leaf-packed-fixture-coverage.md), `GoldenCompositePageTest`, `HOTLeafPagePackedKeyBitsTest`, `HOTPackedPostingDeltaTest` |
