# Bug: corpus inventory retained native scratch per page

- Fix / issue: PR #1733, core non-index CI interruption investigation.
- Symptom: one inventory scan requested 3,484 separate 8 MiB body buffers (27.22 GiB).
- Trigger: scanning the pages of a multi-revision corpus resource.
- Root cause: automatic arenas deferred native reclamation to GC while every decode allocated
  another maximum-size output buffer and another native LZ4 input copy. Native work depended on
  page count rather than the maximum body size.
- Why tests missed it: inventory assertions checked stored forms, without a native allocation budget.
- Regression test: `StoredFormsBudgetTest` scans `json-full-8` through a counting allocator;
  its independent budget is specified in `spec/FMT-corpus-inventory.md`. It also decodes a shorter
  body after a longer body for every codec, checking contents and rejecting access past the end.
  Run `./gradlew :sirix-core:test --tests 'io.sirix.format.corpus.StoredFormsBudgetTest'`.
- Lesson: bind scratch ownership to a resource scan, consume borrowed views before reuse and
  measure native allocation separately from Java heap allocation; see [LESSONS](../LESSONS.md).

## Verification

The targeted core command above, with `-PcoreTestLane=non-index`, passed, including its
attached startup, ownership, storage-identity and allocation checks. Both regression tests passed.
The fragment validator and `git diff --check` passed.

PIT targets production classes; this scanner is test code. Two isolated copied-scanner
counterfactuals were exercised through the same regression tests: allocating the output on
each body decode through the measured allocator failed at 25,165,888 requested native bytes;
returning the entire output instead of the decoded-length slice failed the length assertion.
The allocation counterfactual stops before the excess allocation, avoiding a replay of the
reported 27.22 GiB exhaustion. No counterfactual was applied to product code.

Vision check: the corpus still observes the stored format and writes histories through public
interfaces; this change bounds test-tool scratch and changes no library behavior or defaults.
