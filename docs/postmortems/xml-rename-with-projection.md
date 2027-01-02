# Bug: an XML rename does not tell the projection index that the paths are others

- Fix / issue: case 21 of the [loss search](../../LOSS-SEARCH.md); TXN-914.
- Symptom, by what is renamed:
  - the element around the records: "XML projection record N at path class M is not at a record-set root path". The
    transaction has to be rolled back;
  - an element that becomes a field, after a change of its text in the same transaction: no error, and the index misses the
    changes of the text that follow.
- What is lost: the changes since the last commit, with the error. In the second case nothing of the document; the index gives
  the value of before to a program that reads it. No query reads the projection index of an XML resource.
- Trigger: a projection index over XML and a rename.
- Root cause: `ProjectionIndexChangeListener` keeps the numbers of the path classes of records and fields, and of those that are
  neither. If the only node of a class is renamed, the class keeps its number. `JsonNodeTrxImpl` calls
  `pathSummaryImported(true)` after the path summary has changed, and the listener looks the numbers up again;
  `XmlNodeTrxImpl.setName` did not.
- Repair: it does, for every kind of node that has a name, before the new name is put into the indexes. In the
  [joined repairs](../JOINED_REPAIRS.md) the branch with XML projections had made the same repair before (`6dbdbc2d8`), for moves as
  well, so that only the tests were added there.
- How it was found: a random history with XML projection indexes (seed 81000113).
- Since when: main at 622ca44054 has the fault.
- Why tests missed it: the projection tests in XML move and insert records, and rename nothing.
- Cost: a rename with a projection index looks the path classes up again, 0.8 % of what the rename cost before; none without.
- Stored bytes: unchanged.
- Regression test: `XmlRenameProjectionTest`, ten histories of renames of a record set, a record, a field and an attribute,
  in one transaction and with a commit each, and one with changes between the renames. Five fail without the repair.
- Lesson: a listener that caches by number must hear of everything that gives the number another meaning
  ([lesson](../LESSONS.md), fragment `xml-rename-with-projection`).

Instructions of the writing thread for 500 renames in 1,500 records of an XML resource, half of them of a projected field. The
smaller of two intervals, in two runs for the first row and one for the second:

| | Before | After |
| --- | --- | --- |
| Path and CAS index | 166.6 and 167.4 million | 160.3 and 160.6 million |
| Projection index | 2,701 million | 2,723 million |
