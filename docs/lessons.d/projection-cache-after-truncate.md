---
kind: row
---
| Decoded projections are cached by revision number; a truncate frees such a number and the next commit takes it again. | Whatever is cached by revision number has to be dropped where the numbers are given out again. Test a truncate together with each reader that keeps something between two queries. | [Projection after a truncate](postmortems/projection-cache-after-truncate.md), `ProjectionAfterTruncateTest`, `WholeFormatHistoryDifferentialTest` |
