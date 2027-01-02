# Bug: a grouping of more than 4,096 texts never ended

- Fix / issue: the commit that adds this file; found while the scans of the row form were built.
- Symptom: `for $r in … let $t := $r.t group by $t return {"t": $t, "count": count($r)}` without an `order by` ran
  forever, with every worker busy, when `t` had more than 4,096 different texts.
- Trigger: 4,097 records with 4,097 different texts, no projection index. With 4,096 texts the query ended.
- Root cause: `ScanResult.GroupByResult` was a hash table of 4,096 slots that never grew. Its probe loop ends at
  the key or at a free slot. In a full table a new key meets neither. The distinct count had a table of its own
  because of this limit, with a comment that named it; the grouping stayed as it was. The hash read the length and
  the first 16 bytes only, so texts with one common beginning shared a probe chain and cost a step per pair.
- Why tests missed it: no test grouped by more than some hundred texts, and none by texts that share a beginning.
- Regression test: `GroupByManyValuesTest`. On the code before, 4,097 and 9,000 values and 5,000 addresses with a
  common beginning ran into the time limit of 60 seconds; 4,095 and 4,096 passed. `GroupTableAllocationBudgetTest`
  bounds the memory.
- Follow-up: the hash of the first repair folded its upper half down once at the end of its loop and once more after
  it. The second fold undoes the first, so texts of eight bytes and more that differ in the last bytes of a word
  only shared one slot: 1 of 4,096 slots used, where random keys use 2,589. `GroupTableTest` compares the table with
  a map and the spread of eight families of keys with random slots.
- Lesson: a comment that names a limit of a neighbour is a bug report
  ([lesson](../lessons.d/groupings-and-membership.md)).
