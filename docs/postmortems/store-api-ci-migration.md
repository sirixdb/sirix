# Bug: store API fixtures and recovery admission expectations were not migrated

- Fix / issue: [PR #1527](https://github.com/sirixdb/sirix/pull/1527), CI fix for the flag-free store/load API and TXN-405 recovery.
- Symptom: all query platforms reported the same 12 failures before reaching their temporal
  and ordering assertions. Core lanes reported 16 failures while opening a database with an
  unreadable resource directory. The core failure also invalidated PIT's baseline run.
- Trigger: execute `ValidTimeAdmissionTest`, `ValidTimeCasFallbackTest`,
  `ValidTimeContainerMoveQueryTest`, `SparseSumOrderingOriginTest`, or the initial-scan cases
  in `DatabasesInMemoryLifetimeTest` and `InMemoryLifetimeForkedJvmTest`.
- Root cause: four query fixtures retained the retired boolean argument, including dynamically
  constructed arguments. Two core fixtures expected a handle before discovery completed, even
  though TXN-405 now requires replacement recovery to scan successfully before admitting it.
  The API migration changed both boundaries without migrating these sibling callers. A separate
  replacement fixture used an ASCII trailing space that Windows rejects before recovery executes;
  leading ASCII and trailing Unicode whitespace exercise the same exact-name contract on every OS.
  The [JDK 25 Windows path parser](https://github.com/openjdk/jdk25u/blob/master/src/java.base/windows/classes/sun/nio/fs/WindowsPathParser.java)
  rejects a literal trailing ASCII space, rather than all Unicode whitespace.
- Why tests missed it: earlier focused store/replacement suites did not execute these callers.
  The default CI lanes caught the omission. Mutation selection also omitted existing XML
  timestamp and collection regression suites.
- Regression test: the existing query cases failed locally, 12/12, before removing their flags;
  the initial-scan cases failed locally, 16/16, before expecting refusal at database open.
  The repaired tests retain their temporal results, exact ordering, persistent history and
  fresh RAM-state assertions. Their independent oracles are the store/load function contract,
  TXN-405 recovery admission and TXN-615 lifetime rules, rather than implementation text.
  Run the four query classes with `:sirix-query:test --tests <class>` and the two initial-scan
  methods with `:sirix-core:test --tests <class.method>`. The final local runs passed 62 query
  cases, 61 core cases (including all 45 original replacement cases), and 10 REST precondition cases.
  The final run after the whitespace and durability test edits passed all 48 replacement cases
  and 86 query cases, including the associated XML suites. The original 16 initial scan cases and
  12 temporal/ordering cases passed in earlier local runs. No selected case was skipped.
- Mutation evidence: the bounded 2,400-second consumer completed core with 127 killed, 38 surviving,
  four uncovered and one timed-out mutant; query and REST exceeded their module execution shares.
  A focused, complete 28-mutant ReplacementNames run after the durability test additions killed
  both missing-barrier mutants (22 killed, six surviving, none uncovered). Their killing tests are
  aFailedDecisionBarrierLeavesTheOldResourceIntact and aFailedPublishedMarkerBarrierKeepsTheNewHistory.
  The full mutation gate remains unresolved; these coverage improvements do not establish a green verdict.
- Lesson: migrate executable fixtures at every changed public boundary, including generated
  argument expressions and stronger error precedence. Keep mutation associations aligned with
  the existing behavior suites. See [lessons](../LESSONS.md).
