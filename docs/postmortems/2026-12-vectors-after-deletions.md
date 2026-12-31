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
  On the storage base of 1.0 (`cec07aba`; `fc127dff` changes nothing in it) without the change the fault is the same: 32 of the 40
  tests fail, run in the same way.
  A 41st test came later, `aSearchStartsWhereItEndedOnTheLayerAboveAndStopsAtTheNearest`. It passes without the change too:
  the rule was kept already, but no requirement said it and no test would have seen it broken.
- Mutants of the changed lines: 223. The tests kill 214 and stop 5 more in an endless loop; 4 are equivalent, each with
  its reason in `.github/mutation-dispositions.toml`. 14 of the 214 were built and run by hand against
  `VectorIndexWorkBudgetTest`, `VectorIndexRecallAfterChangesTest` and `VectorIndexStoredGraphTest`, because the lane needs
  more than its 40 minutes for these tests on the machine used. Two of them lived until the 41st test was there.
- Lesson: see the fragment `vectors-after-deletions.md` in [lessons.d](../lessons.d/README.md).

## Work

Counted for a stored index of 1,000 vectors with 32 dimensions on the storage base, per operation, on
one thread and without a top compilation tier, which counts each allocation as it is written. The
layers are drawn at random, so the numbers vary by a few percent. A resource without a vector index
allocates, reads and writes what it did.

| Operation | Allocated, before | Allocated, after | Written, before | Written, after |
|---|---|---|---|---|
| Search | 1,783 KB | 1,266 KB | 0 | 0 |
| Search after deleting half | 2,271 KB | 1,157 KB | 0 | 0 |
| Insertion, one transaction | 10,233 KB | 9,115 KB | 0 | 0 |
| Insertion, 5 per commit | 15,147 KB | 10,312 KB | 32.6 KB | 31.6 KB |
| **Deletion, one transaction** | **0.7 KB** | **564 KB** | 0 | 0 |
| **Deletion, 5 per commit** | **53 KB** | **500 KB** | **24.9 KB** | **48.2 KB** |

A deletion costs more, because it now repairs the links it used to leave broken. `VectorIndexWorkBudgetTest`
bounds the vectors it reads and the lists it changes.

## Choices a maintainer could make differently

| Choice | Taken | The other one and its price |
|---|---|---|
| Work of a deletion | a deletion takes the vector out of the graph and repairs the links around it, so it reads some hundred records instead of one | Keep the deleted vector as a way station: a deletion stays cheap, but each later search and insertion reads the deleted ones too, and a job in the background has to remove them |
| Default `efSearch` | stays 50; the promised recall is 0.95 for up to 1,000 vectors | 100: recall 0.95 for up to 5,000 evenly spread vectors of 128 dimensions, for about twice the distance computations of every search |
| Many copies of one vector | a group of copies as large as `efSearch` can be missed as a whole, which VER-503 states | Store one graph vector for all its copies: needs a list of document nodes in the record, so another stored form |
| Vector indexes with deletions that a development version wrote | have to be built again; they are not recognised | Repair them when they are opened: a reader for older stores, which the format rules out (FMT-401) |
