# Bug: comment-only edits widened the PR mutation run

- Fix / issue: follow-up to [PR 1352](https://github.com/sirixdb/sirix/pull/1352) and its
  [scope write-up](pr-fastpath-comment-scope.md), which removed the comment edits and left the
  selector unchanged.
- Symptom: after a comment-only edit of `ScaleBenchMain`, the query analysis grew from 21 to 44 test
  patterns and exceeded its 941 s share, so the PR had no complete mutation verdict.
- Trigger: change a comment in any main Java source, most visibly in one without a test of its own
  name, whose package tests are then selected.
- Root cause: the selector took every main source in `git diff --name-only` as changed code. The
  changed-line restriction (CONV-205) later removed the mutants of such a source, but only after
  its classes and tests had joined the analysis, and coverage runs every selected test.
- Fix: in the pull-request lane, a Java source with the same tokens at the merge base and in the
  working tree selects neither classes nor tests. It stays in the changed-line map, the summary
  and `results.json`, and its dispositions entries are judged as before. Only a class whose
  generated set this run completed can now show a mutant absent, so neither a comment-only
  source's entry nor one of a module that timed out is told to remap or delete a mutant nothing
  measured (CONV-202 rule 5). The scheduled full-scope report (CONV-206) still mutates such a
  source, so its pre-existing debt stays visible.
- Why tests missed it: selection tests used edits that changed code, or treated a comment edit as an
  ordinary change; no requirement said what a comment edit selects.
- Regression test: `test_pr_mutation_comment_only.py`, derived from CONV-205 and CONV-202.
  18 of its 30 tests fail against the selector as it was: all 27 comment and white-space cases,
  the generated re-commenting property, every lane-level scope test but the scheduled report's,
  and the two entries - of an unmutated class and of a module its deadline killed - that must not
  be told to remap. After the fix all pass. The edits that must stay selected, the scheduled
  full-scope report and the censused entry of a changed method pass before and after.
- Independent check: javac's own scanner and the selector's tokens agree on every Java file of the
  repository and on both versions of 6,784 past edits, 1,391 of them comment-only.
- Lesson: decide what to analyse from a comparison of the program, not from the list of files. See
  [Lessons](../LESSONS.md).

## The per-class mutant limit was not broken

The same report said that `+CLASSLIMIT(limit[9])` from
[PR 1356](https://github.com/sirixdb/sirix/pull/1356) never reached PIT, because a local run with
limit 9 reported 3,576 mutants, 2,014 of them in `PageKind$1`. That run used a scratch clone whose
checkout came from another PR's head, older than PR 1356. Its `gradle/pr-mutation.gradle` had no
`CLASSLIMIT` line, and Gradle ignores an unknown `-PprMutationMaxMutations` without a message.

On the current script and PIT 1.30.2, a focused run of `PageKind`, `PageKind$1` and `NamePageHash`
gives:

| `prMutationMaxMutations` | `PageKind` | `PageKind$1` | `NamePageHash` | Total |
| --- | --- | --- | --- | --- |
| not set | 873 | 2,004 | 5 | 2,882 |
| 9 | 7 | 7 | 5 | 19 |

The limit binds, so nothing was changed. The PR lane has not used it since
[PR 1487](https://github.com/sirixdb/sirix/pull/1487): it mutates changed lines only, and CONV-205
forbids a per-class limit there. The limit remains for focused local reruns.
