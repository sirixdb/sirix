# Bug: one refused grant ended the test process

- Fix: `GroupMemory` and `GroupTableSpillPassPlanTest`. Found while the core tests of projections and
  budgets were run as one selection of 300 classes.
- Symptom: `flushRecyclesTheWorkerTable` threw `OutOfMemoryError: aggregation region of 2097152 exceeds
  grant (capacity=4194304, used=4194304)`. Gradle reported an unexpected problem of the test process, and
  the 190 classes behind it never ran. Alone the class passed.
- Trigger: little is left of the aggregation budget when the class starts. The allocator of the process
  had 512 MiB, because it is clamped to what the machine has beside the 5 GiB heap of the build. Group
  tables can have an eighth, 64 MiB. Tables that earlier tests had dropped open held most of it.
- Root cause: two.
  - The tests took their memory from the budget of the process, so their result depended on the classes
    before them. Since `6359976e3` those classes close their tables, but
    `sharedTablesAreCreatedAtThePlannedShare` still needed 57 of the 64 MiB for itself.
  - A refused grant is an `OutOfMemoryError`. JUnit takes each of them for the end of the process and
    rethrows it, before it asks an exception handler of an extension. A full budget was therefore as bad as a
    full heap.
- Why tests missed it: the order of the classes in the whole suite is another one, and the stop of the
  process is reported as a problem of the worker, not as the failure of a test.
- Repair: each test of the class has an allocator of its own with 1 GiB of address space, of which group
  tables can have 128 MiB, and the end of the test checks that nothing of it is still granted. In all classes
  that use `GroupMemory` a refused grant is the failure of the one test. An exhausted heap still ends the
  process.
- Regression tests: `GroupMemoryTest`. With a class in front that leaves 4 MiB of the budget, the class ended
  the process before and passes now.
- Lesson: a test that takes from a budget of the process brings a budget of its own. See
  [Lessons](../LESSONS.md).
