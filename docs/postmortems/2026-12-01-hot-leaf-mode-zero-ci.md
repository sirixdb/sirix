# Bug: packed-reader CI coverage after the mode-zero writer decision

- Fix / issue: PR #1454; failed CI run 46524966729.
- Symptom: changed-source PIT completed but reported 17 unresolved mutants. SonarCloud's
  reliability rating was B because a projection cursor offset added two ints before widening.
- Trigger: validate the mode-zero writer and retained KEY_U8, VALUE_U8 and POSTING_FRAMES readers.
- Root cause: default-writer tests no longer reached packed cache admission or packed singleton
  deltas, and existing packed tests did not independently bound expanded ordinary capacity,
  compare unequal suffixes through every bound API, or copy ordinary values into a destination.
  The cache-admission behavior test existed but its name was absent from the reader's mutation
  associations. Projection images also duplicated the packed-body reader's array setup and bounds
  checks instead of consuming the same bounded cursor interface as the full reader.
- Why tests missed it: mode-zero commits still returned correct results; equal-key comparisons and
  packed base chunks did not exercise unequal packed bounds or packed delta values. Repeated
  writer fixtures with the same entry count did not check independence from scratch history.
- Regression tests: `HOTLeafCacheAdmissionTest`, `HOTLeafBodyEncodingTest`,
  `HOTLeafPagePackedKeyBitsTest` and `HOTPackedPostingDeltaTest`. These execute codecs, public leaf
  accessors and the cache-admission boundary. Expected results come from FMT-210/211/212/214/217,
  explicit wire bytes, JDK unsigned byte ordering and independently enumerated posting ordinals.
  PIT supplies counterfactual evidence for the missing assertions; the unmutated implementation
  already meets those behaviors. The Sonar arithmetic change preserves the existing bounded-input
  behavior, so no artificial overflow fixture is claimed to reproduce a reachable storage defect.
- Lesson: [keep defined-reader evidence independent of the default writer policy](../lessons.d/hot-leaf-mode-zero-ci.md);
  the permanent collection is [Lessons](../LESSONS.md).

## Invariants and scope

Every defined packed mode must preserve logical keys, values and ordinary capacity independently
of the production writer policy. The tests cover packed/raw ordinary value copying, framed value
copying, CAS/VALIDTIME singleton deltas and multi-ordinal delta refusal, and both bound overloads,
prefix comparison and trailer-trimmed comparison. A 512-slot wire fixture independently exercises
exactly 65,536 ordinary bytes and an oversized expansion. Writer selection must depend only on
current slots; a wide leaf followed by a smaller narrow leaf checks scratch reuse.

Projection range arithmetic must widen before addition. The ordinary image cursor now uses a long
operand; the packed image consumes `HOTLeafBody.read(BytesIn, ...)`, as `PageKind` already does.
The redundant array overload is removed. Both paths finish at the same side-reference trailer;
array input still borrows its owned bytes and no parsing cursor escapes. Full, compact and cached
projection-image tests check malformed slot boundaries. No format, writer default, work bound,
compatibility path or runtime setting changes.

The constructor is reached by `copyIfFits` (owned bytes without the kind byte, start zero) and
`copyVerifiedFrame` (the checksummed complete frame, start one). Both establish the directory cursor
before the shared read. `PageKind.deserializeHOTLeaf` uses that same read for ordinary and compact
leaf construction; borrowed projection selection uses its `readRegion` boundary too. Native,
array-backed and foreign cursor inputs retain their existing borrowing/copying rules. A malformed
initial offset still fails before publication, and the next side-reference count is never consumed
as a slot byte. Removing the array overload leaves no caller or alternate parser behind.

Vision check: keeps the single strict format and mode-zero cached reads, removes duplicate parsing,
and preserves allocation-free borrowing of owned projection bytes.

## Verification

- The four targeted regression suites passed: 56 tests, no failures or skips. Command:
  `./gradlew :sirix-core:test --tests io.sirix.page.HOTLeafBodyEncodingTest --tests io.sirix.index.hot.page.HOTLeafPagePackedKeyBitsTest --tests io.sirix.index.hot.HOTPackedPostingDeltaTest --tests io.sirix.access.trx.page.HOTLeafCacheAdmissionTest --max-workers=2 -Dorg.gradle.jvmargs=-Xmx3g`.
- The standard task's clean normal-width and narrow-vector allocation forks passed: 49 and 12 tests.
- Official core work budgets plus projection-image suites passed: 384 passed, 8 planned cases skipped,
  no failures. Command:
  `./gradlew :sirix-core:test --tests 'io.sirix.budget.*' --tests 'io.sirix.index.projection.*WorkBudgetTest' --tests io.sirix.access.trx.page.RefusedOverflowLeafTableTest --tests io.sirix.index.hot.page.HOTProjectionImageTest --tests io.sirix.index.hot.page.HOTProjectionImageSelectBoundsTest --max-workers=2 -Dorg.gradle.jvmargs=-Xmx3g`.
- Focused changed-line PIT completed for HOTLeafBody, HOTLeafBodyWriter, HOTLeafPage,
  HOTProjectionImage, NodeReferencesSerializer and NodeStorageEngineReader: 807 mutants,
  773 KILLED, 11 TIMED_OUT, 23 covered by existing reviewed dispositions, zero NO_COVERAGE and
  zero unresolved mutants. Of the original 17 failures, 15 are now KILLED and two belong to the
  removed array-reader overload. No disposition was added or changed. The run used the repository's
  `pr_mutation.py select` / `run --seconds 1800 --blocking` consumer, with the selection restricted
  to those six classes and their current changed lines, using its normal test associations.
  The global verdict still exits 1: non-core modules have not been compiled locally, and new
  branch dispositions for classes outside this focused selection cannot be confirmed by this
  report. These are local completeness limits; the original full CI artifact reported zero
  failing disposition entries. The result above describes the focused mutant verdict, not a
  repository-wide clean verdict.
- `:sirix-core:spotlessJavaApply`, `:sirix-core:spotlessJavaCheck` and `git diff --check` passed.

Hosted Sonar analysis must be repeated by outer CI on the revised head; no remote analysis is
published from this phase.

## Follow-up: lesson fragment rejected by CI

- Symptom / trigger: the Changelog fragments check in run 46535633287 rejected
  `hot-leaf-mode-zero-ci.md` because its first line was a Markdown heading.
- Root cause: the lesson was written as a standalone document, omitting the required
  `kind: note` front matter. Its postmortem link also used the fragment directory rather than
  the collected `docs/LESSONS.md` destination as its base.
- Why verification missed it: the preceding CI fix ran Java, mutation and formatting checks but
  did not run the fragment guard after adding the lesson.
- Regression evidence: the workflow's exact command,
  `python3 .github/scripts/changelog_fragments.py check --base-sha a3234a4b006205e8c2682200d30c8e9465e02e16`,
  reproduced the missing-delimiter failure before the correction. The existing
  `test_missing_front_matter_is_rejected` regression checks that format rule; the fragment suite
  also exercises note collection. After the correction the guard passed, as did all 63 tests in
  `python3 -m unittest discover -s .github/scripts/tests -p test_changelog_fragments.py`.
- Scope: both `check` and release `collect` load all changelog and lesson fragments using the
  same format contract. The audit found one invalid fragment among 30 changelog and 63 lesson
  fragments; correcting its metadata preserves its note body for collection.
- Lesson: validate new fragments with the guard and resolve links from their collected destination
  (see [Lessons](../LESSONS.md)). Vision check: this restores the existing documentation contract
  without changing storage behavior, writer defaults or measured paths.
