# Bug: A load wrote a dictionary's lookup index again at every flush

- Fix / issue: [#1658](https://github.com/sirixdb/sirix/issues/1658), FMT-307 and FMT-308.
- Symptom: A resource with a projection over a string column of many distinct values was much larger
  than its content. In a load of one million JSONBench documents the global value dictionary took
  167 of 479 MB for 180,100 values of 5.8 MB, and in a load of 500,000 ClickBench rows 462 of
  705 MB for about 168,500 values. Every query was right; only the space and the bytes written were
  wrong.
- Trigger: a load through a transaction that flushes its intent log
  (`KEEP_OPEN_ASYNC_FLUSH`, the mode of every bulk loader) into a resource with a projection whose
  string column gets a global value dictionary, beyond the first 32 row groups. The same happened at
  the flushes of a long transaction of that mode on an existing projection.
- Root cause: The dictionary's lookup index is a radix tree over the hashes of the values, stored as
  immutable records under new keys. Each flush appended the few hundred values that had arrived
  since the last one. Hashes are spread evenly, so those few values reached nearly all of the 256
  second-level nodes and a third-level node each, and every node they reached was copied. The copies
  of the earlier flushes stayed in the file, unreachable from the published header. A flush also
  closed the current value block, the current id bucket and the current page of the name tree early,
  and those were written again too. The work was proportional to the number of flushes times the size
  of the upper index, and not to the number of values.

  Changing the unpublished nodes in place would not have helped: the flush before has already written
  their page to the file, and a changed page is written again as a whole.
- Fix: The load holds every value in a resident map anyway, to give out ids. It now writes only full
  batches of values while it runs and builds the lookup index once, at its end, from that map. A
  transaction on an existing projection has to make its rows readable at each flush; it writes the
  values there and holds only their lookup entries, within a memory budget, until the commit or
  until a query inside the transaction opens the projection. Until these are written the stored
  header has no lookup index, so a lookup is told "unknown" and never a wrong "absent".
- Why tests missed it: The suites compare answers, and the answers were right. No work budget counted
  what a load leaves in the file. The dictionary's own measurements (64.7 bytes per entry at 275,000
  values, 173 at 2.6 million, noted in `ValueDictionaryHeaderNode`) were taken as a property of the
  structure and were used to justify dictionaries without a lookup index elsewhere.
- Regression test: `GlobalValueDictionaryWriteWorkBudgetTest` counts every dictionary record a
  transaction leaves in the store, reachable or not:
  `./gradlew :sirix-core:test --tests 'io.sirix.budget.GlobalValueDictionaryWriteWorkBudgetTest'`.
  Without the fix all three tests fail (59,404 lookup nodes for 40,000 values where the bound allows
  40,267); with it all pass. `GlobalValueDictionaryHistoryTest` and
  `GlobalValueDictionaryHistoryPropertyTest` pass before and after: they pin that no revision answers
  differently.
- Lesson: Count what a write leaves behind, including the records nothing refers to any more, and
  vary how often the transaction flushes. Use values whose hashes are spread: values that count up
  (`c1`, `c2`, …) hash next to each other here and hid the defect from the first version of the
  budget test. See [LESSONS.md](../LESSONS.md).
