# Bug: the reference count of a path wrapped to a negative number

- Fix / issue: finding M2 of the [format audit](../FORMAT_FREEZE_AUDIT.md#m2-counts-that-wrap); repaired by
  [FMT-502](../../spec/FMT-disk-format.md#fmt-502--reference-counts-of-paths-and-names).
- Symptom: after the 2,147,483,648th value of one path the path summary could not be read any more
  (`references must be >= 0!`), so the store could not be opened normally. No commit had failed.
- Trigger: one path with more than 2^31 - 1 values. All rows of a table share a path, and an array of numbers
  reaches the limit with a few bytes per value.
- Root cause: `PathNode.references` and the count of a name were an `int`, stored as i32, and incremented
  with `++`. The counts of children and descendants beside them were 64 bits wide. The check for a negative
  count stood only in the constructor, so the reader noticed what the writer had stored in silence. Two places
  that gather counts first and add them in one step held `int` as well.
- Why tests missed it: no test set a count near its limit, and the property tests of the path summary compared
  it with a model that also used `int`.
- Regression test: `ReferenceCountLimitTest` sets a count to the limit in a store, adds one value, and opens
  the store again (`./gradlew :sirix-core:test --tests '*ReferenceCountLimitTest'`). Before the change the JSON
  case fails with `references must be >= 0!`. `ReferenceCountPropertyTest` compares random sequences with exact
  integers.
- Lesson: a persisted counter gets the width of what it counts and an exact increment; see
  [LESSONS](../LESSONS.md).
