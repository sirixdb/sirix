# Bug: a restore window above 256 failed after 256 commits

- Fix / issue: no issue. Requirement:
  [VER-307](../../spec/VER-versioning-bitemporal.md#ver-307--what-a-restore-window-promises).
- Symptom: `maxNumberOfRevisionsToRestore(257)` was accepted. Under `INCREMENTAL` and
  `SLIDING_SNAPSHOT` the commit that would name the 256th older fragment of a page failed with "Too many
  page fragments to serialize: 256 (max 255)", and so did every later commit that changed this page.
  With a very large window, such as `Integer.MAX_VALUE`, reads ran out of memory.
- Trigger: a window above 256 and 256 commits that change one page; or a very large window and one read
  of a page with fragments.
- Root cause: a page reference stores the number of older fragments in one byte. The window was never
  compared with that limit: the chain grew until it could not be stored. Separately, the reader sized a
  list by the window instead of by the fragments the page has.
- Why tests missed it: no test used a window larger than 8.
- Regression test: `aWindowAboveTheLongestStoredChainStaysUsable` in `RestoreWindowConformanceTest`,
  for windows of 256, 257 and `Integer.MAX_VALUE`, on document pages and HOT leaves:
  `./gradlew :sirix-core:test --tests '*RestoreWindowConformanceTest'`.
- Lesson: see [Lessons](../LESSONS.md). A setting's largest accepted value has to fit the stored form it
  controls.

## The change

A chain holds at most 255 older fragments, whatever the window. A window above 256 therefore works like
a window of 256. The reader sizes its list by the fragments of the page, and `getRevisionRoots`, which
names the revisions a window spans, takes that limit as the initial size of its list instead of the
window; the list itself follows the revisions that exist. Nothing changes for windows up to 256, and no
result changes.
