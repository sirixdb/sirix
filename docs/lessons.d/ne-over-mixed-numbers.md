---
kind: row
---
| A comparison operator got its own code, and one of the evaluators that a page can fall back to had no case for it: the query failed only on pages that mix whole numbers and decimals. | A differential test of a predicate crosses every operator with every class of values, so that each evaluator sees each operator; a switch over operator codes that throws by default is no test. | [`ne` over mixed numbers](postmortems/ne-over-mixed-numbers.md), `NotEqualOverMixedNumbersTest`, `RowScanValuesConformanceTest` |
