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

## Second occurrence — a static mock of the label encoder

- Symptom: `ProjectionOrderLabelTest.placingARunAllocatesOnlyItsSlotsAndReadingItOnlyItsResults` counted
  280 bytes for each label read, where 104 are allowed. Alone, the test passed.
- Trigger: `DeweyIdLengthLimitTest` earlier in the same process. It mocks the static methods of
  `DeweyIDEncoder` to count the calls. The mock is closed after each use, but the class stays rewritten,
  so every later label allocates for the mocking library.
- How it was found: the 448 classes that ran before the test in that process were reduced to those with a
  mock, and those by halving. `DeweyIdLengthLimitTest` alone before the test is enough.
- Why tests missed it: both tests came to the main branch on the same day in different changes, and the
  build server runs the index classes and the transaction classes in different processes. Only a run of
  the whole module in one process has both.
- Regression test: the test is `ProjectionOrderLabelAllocationTest` now, with the same bounds, and runs in
  the clean JVM of `dictionaryReadViewAllocationTest`.
- Follow-up: moving the test treated one victim. `ProjectionStructuralOrderAllocationTest` failed in the same way, with
  four tests, as soon as the mutation lane put it behind `DeweyIdLengthLimitTest`; the core suite had put them into two
  processes. The cause is gone now: `DeweyIdLengthLimitTest` counts the calls of the encoder with the method trace of the
  JVM, which leaves no class rewritten. All 19 allocation tests that share a process pass behind it.
