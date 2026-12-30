---
kind: row
---
| A scan of rows compared the UTF-8 form of a constant that has none: half of a surrogate pair became a question mark, and the answer was that for another text. The scan of projections had the check for this, and the new scan did not ask it. | Put the check where a constant becomes bytes, or ask it in each reader of these bytes, and run the odd constants over each form of page. | [Half of a surrogate pair in a scan of rows](postmortems/half-of-a-pair-in-a-row-scan.md), `RowPredicateConformanceTest.halfOfASurrogatePairIsNotComparedAsBytes` |
