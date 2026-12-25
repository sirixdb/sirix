# Bug: a property test required a case that its draws reached only by chance

- Fix / issue: no issue; found by CI on the pull request that adds this file and fixed there.
- Symptom: `FilteredNumberAggregateProperty` failed with "no page came from the columns of several
  fragments". All 40 random documents had passed; the check after the last one failed.
- Trigger: the jqwik seed `-4001215345228577233` with the test as it was. It fails in every run.
- Root cause: the check needed one page merged from fragments in the whole run, and nothing made a draw
  contain one. About 30 of 590 random queries read such a page. Opening a document merges its first
  page, so a document of one page never shows a merge, and jqwik favours small numbers. A differential
  store also writes some revisions in full.
- Why tests missed it: a run with another seed passes, and the local runs had other seeds. The routes
  agreed throughout, so no answer was wrong.
- Regression test: revision 2 of every drawn document changes a value on every page, and the number of
  records is drawn uniformly. Each draw that has to merge a page is checked for it: more than two
  pages, a store with fragments, no fraction, no smallest long. In 400 documents all 65 such draws
  merged.

  ```sh
  ./gradlew :sirix-query:test --tests '*FilteredNumberAggregateProperty'
  ```

- Siblings checked: the other new test classes of the pull request assert their page counts on fixed
  documents.
- Lesson: a property that has to reach a case constructs it in the draw. The permanent destination is
  [LESSONS.md](../LESSONS.md), added through
  [the lesson fragment](../lessons.d/random-draw-coverage-check.md).
