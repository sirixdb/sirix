# Bug: corpus index answers could certify incomplete coverage

- Symptom: the vector member recorded no nearest-neighbor answers, and missing temporal groups
  could become their own expected output.
- Trigger: generate the vector or temporal aggregate history and reopen it for answer capture.
- Root cause: vector storage creation bypassed catalogue ownership; aggregate validation visited
  only returned groups and omitted the declared maximum. CI tests also mistook source tokens and
  command fragments for executable selection evidence.
- Why tests missed it: generation and conformance shared an incomplete oracle, and selection tests
  checked implementation spelling rather than executable output.
- Regression: `CorpusIndexAnswersTest` exercises reopened histories; the reader checks the complete
  model group set. The CI tooling tests normalize executable commands and conditions; the existing
  JVM lane compares Gradle dry-run XML with `work_budget_inventory.json`.
- Lesson: independently enumerate expected answers before iterating observed answers; see the
  [lesson fragment](../lessons.d/corpus-index-answer-coverage.md).

## Review verification

The focused Python checks passed (44 CI scope, 44 documentation references, 30 mutation parts,
and four budget contract checks). Spotless formatted the changed Java tests.

Vector catalogue registration remains unresolved: the running engine rejects VECTOR definitions
through both standard creation and new listener registration. The attempted `JsonHistory.index`
registration threw `UnsupportedOperationException` in `CorpusIndexAnswersTest`; it was removed.
The retained reopened-vector regression requires three answers per distance and exposes the
original omission. A supported explicit vector catalogue API requires an engine decision; no
production class or persisted format was changed. No before/after corpus digests were certified.

The corpus verification was stopped after confirming the engine API blocker. The complete corpus
package and the Gradle inventory dry-run have not completed; the latter was interrupted during
compilation. The outer validation phases must treat these as unverified, not passing evidence.

## Subsequent resolution

The caller-owned-definition decision supersedes the earlier catalogue blocker. The corpus now
supplies the member's explicit definitions to reopened readers without changing the engine; see
[the follow-up](corpus-vector-and-ci-evidence.md).
