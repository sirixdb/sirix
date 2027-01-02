# Bug: an allocation test failed in a JVM that had mocked a page

- Fix / issue: `ChangeLogStorageTest.aLookupAllocatesOnlyTheRowItReturns`, found by running the whole
  suite over the joined 1.0 format. The test came with the change log of FMT-238.
- Symptom: a lookup in the change log that has to allocate nothing took 552 bytes. Alone, the test
  passed; behind 45 other test classes in one process it failed, with or without the other parts of the
  format.
- Trigger: any earlier test in the process that mocks a class of the leaf page.
- Root cause: the mocking library rewrites the methods of a mocked class for the rest of the process.
  Each of them then asks whether its object is a mock and creates a key for that question. A recording of
  the allocations shows `WeakConcurrentMap$LatentKey` below the methods of `HOTLeafPage` and
  `HOTTrieReader`, and no object of the database.
- Why tests missed it: the part ran the test in small groups of classes, none of which mocked a leaf.
- Regression test: the test is `ChangeLogLookupAllocationBudgetTest` now and runs in the clean JVM of
  `zeroAllocationBudgetTest` (CONV-306), not in the shared one.
- Lesson: see the fragment `allocation-test-beside-mocks.md` in [lessons.d](../lessons.d/README.md).
