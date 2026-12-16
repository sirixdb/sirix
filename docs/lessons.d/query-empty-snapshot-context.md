---
kind: row
---
| Revision-zero document absence was enforced by collection lookup but resource context binding materialized a bootstrap root. | Apply absence at context binding as well as document lookup, including explicit key 0; keep missing-node validation and explicit-revision behavior covered. | [Retained context identity](postmortems/2026-12-query-retained-context-identity.md), `QueryRevisionPagingTest` |
