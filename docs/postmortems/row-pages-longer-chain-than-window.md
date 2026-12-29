# Bug: a chain of fragments longer than the restore window was joined when it had rows

- Fix / issue: the commit that adds this file; no issue. Requirement
  [VER-307](../../spec/VER-versioning-bitemporal.md#ver-307--what-a-restore-window-promises). In no release: it needs row pages in a
  store and the refusal, which met when the joined format branch was merged into the writer of the row form.
- Symptom: a store whose pages name more fragments than its restore window admits is read as if it were complete. No
  error, although records can be missing.
- Trigger: INCREMENTAL or SLIDING_SNAPSHOT, a page of which at least one fragment has rows, and a window smaller than the
  chain. No writer of 1.0 makes such a store; only a damaged setting or a store of an earlier version would.
- Root cause: the refusal is a call inside of each `combineRecordPages` of `VersioningType`. Fragments of rows are joined
  beside these methods, by `KeyValueLeafPage.mergeRows`, and that way had no such call. The two changes were written on different
  branches. Neither conflicted with the other in the text, and the review of the merge looked for new ways to read a page, not for new
  duties of the old way.
- Fix: `VersioningType.requireCompleteChain`, which the reader calls before it joins rows. A write goes through the
  methods of `VersioningType` and was refused before, too.
- Why tests missed it: they did not. `RestoreWindowConformanceTest` came with the merge and failed on the first run of the suite after
  it, because the writer chose rows for the page of the test.
- Regression test: `RestoreWindowConformanceTest`, case `rows true`. It asks each form of the page by name, so it does not depend
  on what the writer chooses.
- Lesson: see [LESSONS](../LESSONS.md); its text is in `docs/lessons.d/row-pages-longer-chain-than-window.md`.
