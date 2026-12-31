# Creating an index exhausted the memory pool

- Symptom: `createIndexes` with a CAS index over 200,000 records ended with an exhausted pool of 64 MiB, for JSON and
  for XML. A valid-time index did so over 60,000 records.
- Requirement: [TXN-711](../../spec/TXN-transactions-durability.md#txn-711--creating-an-index-needs-bounded-memory).
- Root cause: a new index is built in one pass when the walk over the document has ended. The pass made every leaf,
  each in a frame of 64 KiB of the pool, and only then handed the finished tree to the intent log. The bound of
  changed index leaves (TXN-710) counts what the log holds, so it saw nothing until it was too late. A valid-time
  index grows record by record during the walk, and nobody asked for a flush during that walk.
- Why tests missed it: the bound of TXN-710 was tested with changes of stored indexes. Every creation in a test was
  small, or had the default pool.
- Fix: the intent log takes the leaves of each index node when that node is complete, and the build asks for a flush
  then. For a valid-time index the walk asks before each node too. Page keys, order and content of the pages do not change.
- Regression test: `IndexCreationMemoryBoundTest`, in frames of the pool at the moment the finished index is
  published. On the code before, all twelve cases of PATH, CAS and NAME creation and the three of valid time fail.
  `RemovalPowerLossTest` and `ParkedIndexLeafFailureTest` cover a power loss and a failed write in the middle.
- Price: an index whose leaves do not fit one eighth of the pool is written to the spill file and read once more by
  the commit. A smaller one costs one question for each of its nodes, and a
  valid-time index one for each node of the document. Three indexes over 5,000 records take 0.5704 thousand
  million instructions before and 0.5710 after (Valgrind, first compiler tier, 29 creations less 9).
- Also found: the byte comparison of `RemovalMemoryBoundTest` took the length of the data file, which grows in steps
  of 8 MiB. Both tests now compare the bytes that the commit used.
- Lesson: a bound sees only what has been handed over ([lesson](../lessons.d/index-creation-memory.md)).
