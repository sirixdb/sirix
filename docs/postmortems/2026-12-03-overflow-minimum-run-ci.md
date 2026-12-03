# Bug: incomplete minimum-run coverage and contradicted dispositions blocked CI

- Fix / issue: [PR 1454](https://github.com/sirixdb/sirix/pull/1454), CI fix for
  [PIT run 46984543316](https://github.com/sirixdb/sirix/actions/runs/46984543316).
- Symptom: the complete changed-line analysis generated 1,518 mutants, with no uncovered
  mutants, but failed on two undetected run-token boundary changes and nine contradicted
  equivalence entries.
- Trigger: FMT-216 accepts opcode `80` as two zero bytes, and accepts a run count of exactly
  two. The existing overflow accept-fixtures used longer runs, so a reader that interpreted
  `80` as a literal or rejected two-byte runs could pass them. The disposition checker also
  found nine exact identities recorded as equivalent despite their current `KILLED` status.
- Root cause: acceptance coverage omitted the minimum legal length across the run opcode
  families and verification routes. Dispositions were retained after current in-lane detection
  contradicted them. These are separate acceptance obligations: FMT-216's byte contract and
  CONV-202 rule 4's evidence contract.
- Why tests missed it: the existing fixtures exercised 64-byte runs and malformed counts, but
  did not enumerate valid two-byte short and long runs. Older disposition arguments were not
  reconciled with the completed report before delivery.
- Fix: add independent, hand-authored tokens for all six short/long zero and nonzero run forms,
  alone and between literals. Assert exact payload bytes and projection mode on ordinary and
  projection envelopes through both the bounded-decode and scan-first readers. Remove the four
  side-reference scratch, one overflow-header and four LZ77-extension dispositions reported as
  contradicted; preserve all other records. Production behavior and budgets stay unchanged.
- Regression test: `PageKindOverflowFrameBoundsTest.minimumLengthRunsRemainReadableInEveryRunOpcodeForm`.
  The oracle is FMT-216's opcode table, independent of the writer. It rejects treating opcode
  `80` as a literal or refusing the minimum run count. The hosted pre-fix report records both
  boundary mutations as `SURVIVED`; a focused local PIT run records both as `KILLED` by this new
  behavior test (four mutations generated, four killed, none uncovered).
- Verification: `./gradlew :sirix-core:test --tests io.sirix.page.PageKindOverflowFrameBoundsTest
  --tests io.sirix.index.hot.page.HOTTombstoneEvictionTest --max-workers=2 --no-daemon
  -Dorg.gradle.jvmargs=-Xmx2g` passed: 13 overflow tests and five tombstone cases, plus Gradle's
  attached allocation, startup, ownership and storage-epoch suites. The repository's disposition
  parser and verdict consumer rejudged all 47 remaining entries in the compiled, mutated core
  scope against the complete hosted XML and census: zero failing entries. Single-file Spotless
  formatting and `git diff --check` passed. Local logs and downloaded reports are under
  `.ci-evidence/`; the outer executor owns the full hosted CI rerun.
- Smoke diagnosis: [run 46984543112](https://github.com/sirixdb/sirix/actions/runs/46984543112)
  stopped during Gradle plugin dependency resolution with Maven Central HTTP 429 responses,
  before compilation or native-image execution. This is external to the PR; no dependency,
  workflow, retry or native-smoke behavior is changed to mask it.
- Lesson: [fragment](../lessons.d/overflow-minimum-run-ci.md), collected into
  [LESSONS.md](../LESSONS.md).
- Vision check: this strengthens evidence that valid persisted frames remain readable, without
  changing the engine's bytes, defaults, allocation behavior or work bounds.

## CI follow-up: lesson fragment omitted front matter

- Symptom and trigger: the `Changelog fragments` check rejected
  `docs/lessons.d/overflow-minimum-run-ci.md` before checking the shared-file diff.
- Root cause: the previous CI fix created a Markdown note without the mandatory fragment
  front matter. Both validation and release collection require every lesson to declare its kind;
  an otherwise readable note is not a valid fragment.
- Why tests missed it: the previous fix ran engine and mutation checks but omitted the fragment
  checker after adding its lesson. The existing parser tests already reject missing front matter.
- Fix: declare `kind: note`, preserving the lesson as a note rather than a table row. All 103
  changelog and lesson fragments were inspected with the real parser; this was the only invalid one.
- Regression evidence: `python3 .github/scripts/changelog_fragments.py check --base-sha
  34aa40880ae7c7ab4f76ae5b1976d8f463f4ff35` reproduced the hosted error with exit 2 before
  the fix. The acceptance oracle is the front-matter contract in `changelog.d/README.md`;
  the same command passed after the fix (exit 0). A temporary collection fixture appended the
  exact note body to `docs/LESSONS.md` without metadata, deleted the consumed fragment, and
  left the result unchanged on a second collection. All 63 tests passed with `python3 -m unittest
  discover -s .github/scripts/tests -p test_changelog_fragments.py`; `git diff --check` passed.
- Lesson: validate newly added lesson artifacts with their actual consumer; see
  [LESSONS.md](../LESSONS.md) after collection.
- Vision check: documentation metadata only; no engine behavior, default or work budget changes.
