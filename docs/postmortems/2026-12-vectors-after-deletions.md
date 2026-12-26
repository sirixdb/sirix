# Bug: vectors inserted after deletions were not found

- Fix / issue: `HnswGraph.delete` and `HnswGraph.searchLayer`; for the second symptom
  `NodeStorageEngineReader.getPageReference`; found by the validation of the
  [vectors of later commits](2026-12-vectors-of-later-commits.md). The beta releases up to 1.0.0-beta7
  have the fault; 1.0 does not read their stores (FMT-401).
- Symptom: a search found none of three vectors inserted after the only one had been deleted. In larger
  indexes nearly all were lost after everything had been deleted, and up to a tenth after 90 percent. The records
  were stored, and no error was raised. A search in a revision that had no vector index yet threw
  `IllegalArgumentException: Negative position`.
- Trigger: create a vector index, insert a vector, delete it, insert three more, search.
- Root cause: a deletion only set a flag. The deleted vector stayed the entry point and kept its links,
  but the search that looks for neighbours of a new vector leaves deleted ones out of its result, so a
  vector that reached only deleted ones was linked with nobody. The same search stopped as soon as the next
  candidate was farther than the farthest result, although deleted candidates had kept the result
  short. Even without deletions a full list dropped its worst link without asking whether that was the last
  one to the vector on the other end. Nothing stated what holds the graph together, so nothing could keep
  it. The search without an index followed the reference to a page that was never written.
- Why tests missed it: the deletion tests asked that a deleted vector is not found, never that the
  others still are, and none inserted after a deletion. Recall was measured only for a new index.
- Regression test: `HnswGraphDeletionPropertyTest` and `VectorIndexHistoryPropertyTest` compare random
  histories with a map, `VectorIndexDeletionTest` names the cases above,
  `VectorIndexRecallAfterChangesTest` measures the recall after each kind of change and
  `VectorIndexWorkBudgetTest` counts the work. Against `main` without the
  change (`cd4e2fc1c`) 31 or 32 of the 40 tests of this change fail: 8 or 9 of 9 in
  `VectorIndexDeletionTest`, 17 of 23 in `VectorIndexRecallAfterChangesTest`, 3 of 4 in
  `VectorIndexWorkBudgetTest` and the three properties, the third being `HnswGraphLinkChoicePropertyTest`;
  with the change all pass. The number varies because the layer of a vector is drawn at random: one drawn
  above the deleted entry point takes its place and is found by luck.
  This run was made by hand with `HnswGraph.delete`, which did not exist, replaced by the former
  `VectorStore.markDeleted`: a test source that does not compile at the base cannot be proven by
  `fail_before.py`
  ([CONV-308](../../spec/CONV-conventions.md)).
- Lesson: see the fragment `vectors-after-deletions.md` in [lessons.d](../lessons.d/README.md).
