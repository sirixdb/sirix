# Bug: a replaced page left its shapes in the table

- Fix / issue: found on the branch of the row form, before a release had it. FMT-265, *a spilled page*.
- Symptom: a plain JSON transaction that is large enough to spill pages stores another shape table than one that keeps
  its pages in memory: with shapes that no page has, and with other numbers for those that pages have. Every read is right.
  `StorageEpochStoreIdentityTest` failed in 7 of 7 tests, `StorageEpochDifferentialTest` and
  `StorageEpochFsstInlineDecisionTest` in those that compare whole files.
- Trigger: a page that is spilled as rows, is changed again in the same transaction and keeps the slotted form then.
- Root cause: a page added its shapes to the table when its image was made. That holds for an image that goes into the data
  file. A spill file holds images that may never get there, and the table cannot take a shape back, because later pages
  may have been given higher numbers. The specification named it and accepted it ("the shapes of the first image stay") without
  a difference between the two files.
- Why tests missed it: the tests that compare whole files run in a lane of their own, which `test` leaves out, and the
  part of the writer was tested by its histories, which compare what is read and not what is stored.
- Regression test: `SpilledRowPagesConformanceTest` writes one history with and without spilled pages and
  requires equal files, under a table that has no room for the shape of a replaced image too, and with a rollback. Before the
  repair the three lanes above fail; `./gradlew :sirix-core:storageEpochStoreIdentityTest` runs all of them.
- Lesson: [LESSONS.md](../LESSONS.md), from `docs/lessons.d/spilled-page-shapes.md`.

## Repair

A transaction that spills has two sets of shape numbers. A spilled image names its shapes by numbers of the spill file, which
begin with those of the table. The commit copies the image and puts the numbers of the table into it; all numbers
have the same width, so nothing moves. If the table lacks a shape, the page is asked for its form again.
Nothing of the first set outlives the transaction.
