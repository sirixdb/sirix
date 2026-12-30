---
kind: row
---
| A comparison operator got its own code, and one of the evaluators that a page can fall back to had no case for it: the query failed only on pages that mix whole numbers and decimals. A step that all evaluators share had none either, and was silently false. | A differential test of a predicate crosses every operator with every class of values, so that each evaluator sees each operator, and a model that shares no code with them says what is right; two routes that agree can both be wrong. A switch over operator codes that throws by default is no test, and one that answers by default hides the gap. | [`ne` over mixed numbers](postmortems/ne-over-mixed-numbers.md), `NotEqualOverMixedNumbersTest`, `RowPredicateConformanceTest` |
