# Bug: a nested repeated ID takes its ancestor's history

- Symptom: importing `<l><s id="x"><p id="x">unique unchanged text</p></s></l>`
  as `<l><s id="y"><p id="x">unique unchanged text</p></s></l>` gives the unchanged
  paragraph the old section's key, against JAPI-309.
- Root cause: the snapshot retained the nearest ID but discarded whether it belonged to the
  current element. Inferring ownership from a difference from the parent's inherited ID hid
  nested occurrences, so duplicate counting incorrectly forced a match to the ancestor.
- Fix: retain ownership in a primitive boolean array, allocated alongside the first ID array
  and grown with it. Both duplicate counting and forced matching use that ownership; inherited
  IDs still constrain ordinary matching. Documents without IDs allocate neither array.
- Why tests missed it: repeated IDs were tested on siblings, and nested IDs had different values.
- Regression test: `ImportIdentityConformanceTest.aNestedRepeatedIdDoesNotTakeItsAncestorsKey`
  checks the reported documents, an intervening element and both directions through the public
  identifier-aware FMSE import. The independent oracles are JAPI-309 (the unchanged paragraph
  retains its key) and the literal imported document (JAPI-310); the fixture checks both stored
  revisions by serialization. Additional cases check array growth and changed content under a
  unique nested ID.
- Verification: restoring the original `TreeSnapshot` from `bab246837` made all four nesting
  and direction cases fail with different node keys (Gradle exit 1). Restoring the fix passed
  243 tests, with no failures or skips (exit 0): `ImportIdentityConformanceTest`,
  `TreeSnapshotTest`, `TreeMatcherTest`, `*ImportWorkBudgetTest` and
  `ImportAllocationBudgetTest`. Runs were sequential, using a focused Gradle `Test` task with
  the standard test JVM options and no unrelated startup prerequisites. Logs are retained locally
  in `.gradle/review-id/before.log` and `.gradle/review-id/after.log`. The equivalent test selection is:

  ```sh
  ./gradlew :sirix-core:test --tests '*ImportIdentityConformanceTest' --tests '*TreeSnapshotTest' --tests '*TreeMatcherTest' --tests '*ImportWorkBudgetTest'
  ./gradlew :sirix-core:zeroAllocationBudgetTest --tests '*ImportAllocationBudgetTest'
  ```
- Lesson: inherited context cannot establish ownership; see the
  [lesson fragment](../lessons.d/nested-repeated-import-id.md), collected into
  [LESSONS.md](../LESSONS.md).
