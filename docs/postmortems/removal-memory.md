# Bug: removing one large subtree ran out of off-heap memory

- Fix / issue: the commit that adds this file
  ([TXN-710](../../spec/TXN-transactions-durability.md#txn-710--a-removal-needs-bounded-memory)).
- Symptom: `remove()` of a subtree of 300,000 records, JSON or XML, ended with
  `OutOfMemoryError: FrameSlotAllocator: size class 4 exhausted` in a pool of 64 MiB. With a CAS index 100,000 records
  were enough. An import of the same document had worked since [TXN-709](import-memory-pass.md).
- Trigger: one removal, or one replacement, whose subtree has more pages than the pool.
- Root cause: two.
  - A removal is one mutation. The transaction asks for a flush when it accounts for a mutation, so the removal asked
    once, before its first descendant, and then changed every page of the subtree. It could not simply ask more often:
    it held the record of the subtree's root bound to its page the whole time, and a flush takes that page away.
  - A changed leaf of an index stayed in memory until the commit, whatever a flush did. In a plain transaction this
    held for each one, with asynchronous flushes for each one that has a stored version. The leaves did not count as
    pages of the intent log either, so no bound saw them.
- Why tests missed it: the tests for bounded memory import. An import creates index leaves in bulk or changes few of
  them; a removal changes every one, and only stored ones.
- Fix: the removal asks before each descendant and reads the root again after a flush. Changed index leaves count
  against the same bound; when they reach it, a flush writes them to the spill file and a leaf comes back when somebody
  asks for it.
- Regression test: `RemovalMemoryBoundTest`, in pages and leaves held, against a removal that never flushes. On the
  code before, all 14 cases of the bound fail. `ParkedIndexLeavesPropertyTest`, `ParkedIndexLeafFailureTest` and
  `RemovalPowerLossTest` hold the repair itself.
- Price: a removal whose changed index leaves do not fit one eighth of the pool writes and reads them again, one leaf
  for nearly each descendant if the texts have no order. Below that bound nothing is written.
- Lesson: a bound counts what is held, whoever holds it ([lesson](../lessons.d/removal-memory.md)).
