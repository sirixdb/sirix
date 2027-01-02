---
kind: row
---
| The executor compared only the names of a path, so a field of an object at `/a` was summed for `$d.a[]`. A pruned index build stopped at objects without a name, and a second walk over the whole document hid that. A load missed a named array whose first element was an array. | Compare every step of a path, also the steps without a name. A fast walk that finds nothing must be right, not repeated by a slow one. Generate the other kinds of value at the place that a query names. | [Record path](postmortems/projection-record-path.md), `JsonProjectionRecordPathQueryTest`, `ProjectionBuildWalkWorkBudgetTest` |
