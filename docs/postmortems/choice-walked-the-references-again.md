# Bug: the choice of a page's form went through its overflow references once more

- Fix / issue: `29f3ed63d`; it came with `3929a0fb8` on the same branch and never was on `main`.
- Symptom: a page that names overflow pages and is made in both forms allocated 368 bytes more than without the choice. The budget of FMT-271 allows 312.
- Trigger: any document page with at least one overflow page that the writer asks for its form.
- Root cause: the sizes of both forms in front of their bodies need the width of the references, which takes one pass over them. The new rule asked for the second size too, and each size made the pass by itself. Each pass allocates an iterator of 56 bytes.
- Why tests missed it: `RowFormChoiceAllocationBudgetTest` measures this, but it runs in a lane of its own, which the run of all classes leaves out. I ran that and the near tests after the change, and the lanes only at the end. The
  test could not show it either: its pages of long texts were slotted by the old rule and are rows by the new one, so it failed before it measured.
- Regression test: `RowFormChoiceAllocationBudgetTest.aPageThatIsMadeInBothFormsAllocatesAsBefore`, 368 bytes before and 312 after; `./gradlew :sirix-core:zeroAllocationBudgetTest --tests '*RowFormChoiceAllocationBudgetTest'`.
- Lesson: see [LESSONS.md](../LESSONS.md) (see the [fragment convention](../../changelog.d/README.md)).
