# Bug: Histories with mixed page forms never mixed them

- Fix / issue: the commit that adds this file; a fault of a test, no product code is concerned.
- Symptom: `ModelHistoryConformanceTest` has a setting `MIXED`, in which each stored page is a row page or a slotted one at
  random. For seeds 2 to 51, 197 of 200 pages would have had the same form in 12 revisions, and for seeds 201 to 212 all of
  48. Chains of fragments with both forms were hardly ever read by the histories, although the reports said so.
- Trigger: any run; it was noticed when a run with other seeds stored 3,751 row pages, and one of the same size 5,081.
- Root cause: the form was `new Random(31 * (31 * seed + pageKey) + revision).nextBoolean()`. `java.util.Random` starts from
  the seed with a fixed pattern of bits, multiplies once and gives the top bit. Seeds that differ in their
  low bits only do not reach the top bit in one step.
- Why tests missed it: the run printed how many pages of each form it had stored, in all settings together, and the sum looked right.
  Nothing asserted that a page changes its form. `RowFragmentMergePropertyTest` does mix the forms in one chain, without a store.
- Regression test: `ModelHistoryConformanceTest.aPageChangesItsFormFromRevisionToRevision` asks for 45 to 55 % of row pages and
  for fewer than 4 of 400 pages with one form in 12 revisions. With the old choice it fails.
- Lesson: [histories-that-never-mixed](../LESSONS.md) (fragment `docs/lessons.d/histories-that-never-mixed.md`).
