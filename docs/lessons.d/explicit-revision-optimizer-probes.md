---
kind: row
---
| Optimizer metadata interpreted unresolved explicit revision/time operands as implicit head reads and added snapshot pins even when rewriting declined. | Preserve selection provenance alongside unresolved values; test both results and resolver/token effects, including resource replacement after an explicitly versioned page. | [Explicit optimizer probes](postmortems/2026-12-explicit-revision-optimizer-pins.md), `ImplicitRevisionResolverTest`, `QueryRevisionPagingTest` |
