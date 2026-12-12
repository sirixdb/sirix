# Bugs: temporal reader ownership and deleted snapshot contexts

## Temporal ceiling

- Fix / issue: review finding `temporal-ceiling-discards-open-reader`; QRY-801 / REST-403.
- Symptom: counting a forward history under a pin retained a hidden transaction for each row;
  prefetch also opened revisions beyond the snapshot, even when they were never serialized.
- Trigger: pin revision 1, commit revision 2, then evaluate `count(jn:future($item))` repeatedly.
  The same boundary applies to all-times and include-self navigation, for structural and value items.
- Root cause: a result-stream filter owned the bound, while the temporal axis owned opening and
  prefetching. Filtering after ownership transferred could neither prevent forbidden opens nor
  release the discarded yielded reader. A partial fix that closed that reader still prefetched
  outside the pin.
- Correction: give the existing prefetched forward axes an explicit maximum revision. Their default
  constructors still capture the head. JSON navigation passes the resolved ceiling before any
  prefetch starts and materializes each yielded reader through the item's existing view factory.
  The discard stream and its second ownership boundary are removed. No resolver enters core and
  XML query-axis semantics are unchanged.
- Why tests missed it: result counts proved which items escaped the wrapper, but did not measure
  reader ownership or which revisions the underlying session opened.
- Regression tests: `ImplicitRevisionResolverTest.aRunTheCeilingCutsRetainsOnlyYieldedReaders`
  asserts one document reader plus one per yielded item, from QRY-801's ownership contract;
  `aBoundedRunPreservesArrayViews` asserts literal slice, key and value results.
  `closingABoundedHistoryKeepsOnlyItsYieldedReader` closes a partially consumed history, checks
  that pending readers are released and reads the accepted item afterwards, across seven item
  representations and both forward ranges. This covers QRY-801's early-close ownership contract,
  which full-iteration tests do not exercise.
  `PrefetchedFutureAxisTest` and `PrefetchedAllTimeAxisTest` execute real sessions through a spy
  at the transaction-opening boundary, checking literal revision lists, the highest opened
  revision and active transaction counts for ceilings 0, 1, 2 and 3. They reject opening a
  forbidden revision even if a later filter drops it. Existing default-axis and navigation tests
  cover ordinary unpinned reads, deletion and backwards navigation.
- Lesson: put a work bound at the producer that opens resources; a result filter cannot enforce
  ownership or prevent speculative work. See the [lesson fragment](../lessons.d/query-temporal-reader-ownership.md).

## Deleted resource context

- Fix / issue: review finding `resource-context-gone-before-snapshot-check`; REST-403.
- Symptom: continuing a resource-scoped page after deleting its resource or database returned 500,
  instead of the required 410 with no serialized result.
- Trigger: page `/db/res`, delete `res` or `db`, then continue with the issued snapshot token.
- Root cause: resource-scoped requests opened the context before parsing the snapshot. Collection
  lookups enforced absence independently, so their fix left the resource context outside the rule.
- Correction: parse and validate the snapshot at the shared request boundary, check a recorded
  database before opening it and recorded resources before opening the session, then pass the
  same snapshot to evaluation. QuerySnapshot owns the checks shared by resource contexts and
  JSON/XML collection lookups. The removed record-list getters and duplicate store loops have
  no remaining callers. Both GET query parameters and POST body windows use the boundary.
- Why tests missed it: gone-target coverage queried documents via collection lookup, while
  resource-context coverage kept its target present.
- Regression test: `QueryRevisionPagingTest.aResourceScopedSnapshotOfATargetThatIsGoneAnswers410`
  obtains real tokens over HTTP, deletes a real resource or database, and asserts REST-403's
  literal 410 and absent snapshot response header, across JSON/XML and GET/POST continuations.
  This rejects the reported open failure becoming 500. QuerySnapshotTest and pinned collection
  tests also exercise the shared checks.
- Lesson: enumerate context binding alongside document lookup when a read contract moves to a
  shared resolver. See the [lesson fragment](../lessons.d/query-snapshot-context-absence.md).

## Caller trace after correction

Future and AllTimes lazily construct one bounded stream, consume yielded items and close that
stream. The axes never schedule a revision above the supplied maximum; full exhaustion and early
close retain the existing prefetch ownership rule. A starting revision at/above the pin produces
no future item unless include-self permits the pin itself. All-times still starts at revision 1.
Array slices and object key/value arrays rebuild their existing representation; scalar and field
name items use JsonItemFactory. Past keeps its direction and structural dispatch. Last shares the
same materialization routine and still opens exactly the resolved revision.

The authenticated GET/POST routes still run Auth before GetHandler. Path and node-id validation
still precede resource opening. Resource queries validate window/token pairs before checking
recorded absence and opening their context. Unpaged resource reads carry no snapshot; global
queries call the same snapshot reader before evaluation. Explicit revision context selection and
incarnation/pruned-revision error mapping are unchanged. Session stores authorize lookup before
calling the same gone-target checks. No removed helper has a remaining caller.

## Vision check

Contract class: **restore**. These changes enforce the existing snapshot and ownership contracts.

| Vision rule | Verdict | Diff evidence |
| --- | --- | --- |
| The advantages to protect | aligns | Explicit axis ceilings preserve exact historical reads and bounded work. |
| History is the data model | aligns | REST-403 returns 410 for removed targets; no persisted data changes. |
| Speed is part of correctness | aligns | Producer bounds prevent speculative opens; no extra per-item adapter allocation. Bounded-axis tests count opens. |
| A fast answer is the same answer | aligns | View tests preserve slices, keys and values under the same ceiling. |
| The specification decides behaviour | aligns | QRY-801 and REST-403 were clarified before the implementation edits. |
| One format, one route | aligns | Shared QuerySnapshot checks replace store-specific loops; no format changes. |
| A library first | aligns | Core accepts a primitive maximum revision and remains independent of REST/resolvers. |
| Scope | aligns | Changes stay within temporal query reads and snapshot context error handling. |

## Verification

The focused test selection passed 12 axis tests, 890 query tests and 200 REST tests across the
initial execution and corrected POST query fixture rerun. Their configured startup/allocation
prerequisites also passed. Seven additional early-close parameter cases passed in the focused
20-case query recheck. The test oracles are the QRY-801 ownership/bound contract, the literal data
written by createHistory and REST-403's specified status; none inspects implementation text.

The local pre-fix comparison temporarily substituted the starting commit's query/REST source files,
ran only the named ownership and gone-target cases, and restored the exact saved files in a
finally block. The additive core constructor overloads remained present; the old query source does
not call them. All 13 ownership cases reproduced one extra retained reader. All eight gone-target
cases returned 500 instead of 410. With the fixes restored, all 20 query cases and eight REST cases
passed. The pre-fix query run also exposed one field-name quoting mistake in the new early-close
fixture; its corrected oracle compares the field-name value directly, and that fixture failure is
not evidence of the reported bug. The unchanged 13 ownership regressions are the failing-before
proof. Saved source hashes were checked after restoration.

Commands, reports and individual outcomes are under `build/review-snapshot/`: `tests.log`,
`rest-recheck.log`, `regression-results.json`, the before/after logs, and per-module PIT directories.
PIT uses the repository's changed-line and generated-code filters, exact compiled target classes,
and 3 GB minions. Core killed all four changed-line mutants; REST killed all 27. The first query
run exposed the missing early-close coverage, which was added from QRY-801's ownership rule;
`query-initial-mutations.xml` preserves that observation. The query recheck records the final result
in `sirix-query/report/mutations.xml`: all seven killed, including the early-close mutant.
All 38 changed-line mutants across the three modules are killed, with no uncovered mutants or
changed-line/generated-filter census violations; no dispositions were needed. The independently
checked counts and censuses are in `verification-results.json`.

This is local evidence for the assigned review phase. The outer executor owns the authoritative
pipeline checks and commit-bound evidence manifests. No complete repository test or lint suite was
run. The earlier comparison report named by the intent is absent from this worktree; it was not
sought in another checkout. The explicit recorded decisions and QRY-801/REST-403 define this fix's
scope.

## Review follow-up: a rejected probe reader outlived the call that opened it

- Fix / issue: review finding `last-existing-leaks-reader-on-deleted-node`; maintainer decision
  019; QRY-801 reader ownership.
- Symptom: `jn:last-existing` retained one hidden transaction per call on a removed record. The
  reader it opens at the record's last change revision is neither yielded nor closed when the move
  into it fails, and the answer comes from a second reader on the revision before it, so a
  long-lived embedded session accumulated readers without bound while every answer stayed right.
- Trigger: evaluate `jn:last-existing($item)` repeatedly for an item whose record was removed - the
  function's main case, and the same mechanism `sdb:is-deleted` reads.
- Root cause: the branch that proves the deletion was the one branch of the function that accounted
  for nothing. Its two siblings close or transfer the reader, and the fallback scan below closes on
  failure; a failed move reads as "not here" rather than as "this reader is now mine to release",
  so the discard was invisible at the call site. The pin made it less frequent, not absent: a
  snapshot earlier than the removal answers from the pinned revision instead.
- Correction: close that reader before falling back. Ownership of the returned reader, the
  historical values and the pinned behaviour are untouched.
- Why tests missed it: `LastExistingTest` asserted the answered revision for exactly this case, and
  the answer is right either way; no test watched the session's readers across repeated calls.
- Regression: `LastExistingTest.repeatedCallsOnARemovedRecordRetainOnlyTheirAnswer` binds the
  removed record once and calls the function three times, asserting that the session's
  `activeTrxCount` grows by exactly the one reader each call yields. The oracle is QRY-801's
  ownership rule; before the fix the count grows by two per call.
- Lesson: [temporal reader ownership](../lessons.d/query-temporal-reader-ownership.md).

