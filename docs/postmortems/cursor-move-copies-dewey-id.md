# Bug: Every cursor move copied the node's DeweyID

- Fix / issue: [#1655](https://github.com/sirixdb/sirix/issues/1655);
  [JAPI-114](../../spec/JAPI-java-api.md#japi-114--deweyid-of-a-cursor-position).
- Symptom: On a resource that stores DeweyIDs, a cursor move allocated about 183 bytes for the
  DeweyID of the node it reached, whether or not anything read it. The same move over the same
  document without stored DeweyIDs allocated nothing. The values returned were right.
- Trigger: `ResourceConfiguration.newBuilder(name).useDeweyIDs(true)` and any `moveTo`, by a read or
  a write transaction. The issue names XML; JSON resources with stored DeweyIDs did the same.
- Root cause: A cursor binds one reused node object per kind to the page and reads every field from
  there on demand. The DeweyID lies behind the record in the same page, but the three places that
  bind the cursor's node called `setDeweyIDBytes(page.getDeweyIdAsByteArray(slot))`, which creates
  a view of the page and a byte array. Only the parsing was deferred. The copy also served as the
  reset of the DeweyID of the node the object was bound to before, so it could not simply be left
  out. `bindWriteSingleton` of the XML and the JSON node factory did the same for every record a
  write transaction prepares for modification: siblings with the same cause, fixed here.
- Fix: The bound node marks its DeweyID as left on the page and reads it through the slot directory
  with the first call that needs it. `unbind()` copies it with the other fields. The state and its
  accessors, which 18 node classes repeated, are in `AbstractFlyweightNode`; no object grew.
- Why tests missed it: The allocation budgets of cursor scans ran on resources without DeweyIDs.
  Tests with DeweyIDs compared values only.
- Regression test: `CursorDeweyIdAllocationBudgetTest`, run by
  `./gradlew :sirix-core:zeroAllocationBudgetTest --tests 'io.sirix.budget.CursorDeweyIdAllocationBudgetTest'`.
  Before the change its eight cases that involve stored DeweyIDs fail: 3,003,984 bytes for 16,384 XML moves
  and as many for 16,384 prepared XML records, 3,008,768 for JSON, where zero is required. In
  the ordinary test task `CursorDeweyIdTest.aScanThatAsksForNoDeweyIdCopiesNone` compares a scan with
  and without stored DeweyIDs and fails before the change as well. The other tests of
  `CursorDeweyIdTest`, and `XmlCursorDeweyIdPropertyTest`, hold the values.
- Lesson: Compare what a hot path allocates with an optional feature on and off, over the same
  document; see [LESSONS.md](../LESSONS.md).

## Counts per move

Read cursor, moves within one page over every node kind (284 XML nodes, 523 JSON nodes), each move
followed by a read of the parent key. Each figure is the difference between a JVM that makes 500,000
moves and one that makes 100,000, divided by 400,000. Bytes are the thread's allocated bytes;
instructions are the guest instructions Valgrind's `lackey` counts for the whole process, so they
include the collections that the garbage causes. JDK 25, C1 only, serial collector, one run per cell.
The instruction figures are exact for one run and vary a little between runs with the work of the
JVM's own threads: the rows without DeweyIDs show by how much.

| Resource | Bytes before | Bytes after | Instructions before | Instructions after |
| --- | ---: | ---: | ---: | ---: |
| XML, DeweyIDs stored | 183 | 0 | 4,517 | 1,681 |
| XML, no DeweyIDs | 0 | 0 | 1,660 | 1,659 |
| JSON, DeweyIDs stored | 184 | 0 | 4,676 | 1,844 |
| JSON, no DeweyIDs | 0 | 0 | 1,820 | 1,823 |

## Left as it is

- `NodeStorageEngineReader` copies the DeweyID of a record it creates for a caller. That record is a
  new object which may outlive the page, so the copy is part of taking the record out.
- A slot that holds the record persister's own image, and a record on an overflow page, are read
  into objects with their DeweyID, as JAPI-114 states.
