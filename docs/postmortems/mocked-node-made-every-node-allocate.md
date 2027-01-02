# Bug: a mocked node makes every node of the test process allocate

- Fix / issue: found on 2027-01-02 in a run of all tests of `sirix-core`; only tests were wrong, the product was not.
- Symptom: `DocumentRootHeapEncodingTest.repeatedEncodingReusesScratchWithoutAllocatingPerRecord` counted 960,000 bytes for 20,000 records, 48 for each, where it allows 1,024. Alone it passes.
- Trigger: `NamedUnreadablePageTest.indexBuildersReportAPageTheyCannotRead` ran before it in the same process.
- Root cause: that test mocked `ObjectNamedStringNode`. An inline mock of Mockito rewrites the methods of the class and of all classes above it, final ones too, for as long as the process lives.
  `AbstractFlyweightNode#getHeapOffsets`, which each node calls for every record it writes, then allocated in each call, for real nodes as well.
- Why tests missed it: the two tests pass alone and in every run that has the second one first or in another process. The failure had been noted as one that comes and goes, with a smaller number of bytes (5,320); whether
  those come from a mock too is not known.
- Repair: the test uses a real node. The budget lanes of `bundles/sirix-core/build.gradle` have processes of their own for the same reason.
- Regression test: both classes in one process, `NamedUnreadablePageTest` first: one failure before, none after.
- Lesson: [mocks of hot classes](../lessons.d/mocked-node-made-every-node-allocate.md)
