# Bug: overflow retention change did not complete its mutation lane

- Fix / issue: PR #1739, PIT run 52784472503.
- Symptom: the changed-source analysis reached its 2,400-second deadline with incomplete results
  and undetected changes to overflow retention behavior.
- Trigger: mutation analysis selected the unseeded `FullPageWritePropertyTest` alongside the
  deterministic ownership suites. Its large random histories are appropriate for exploration,
  but not a repeatable mutation baseline.
- Root cause: exploration was not excluded like the other random property suites. The cache's
  existing examples also omitted exact capacity, durable offset zero, repeated multi-entry
  eviction, nonmatching database owners and admission after retirement. Buffer-manager clearing
  also needs to retire retained carriers outside the frame caches, independently of leaf eviction.
  Guarded lookup retained an eager-overflow overload that no production caller used. Extra
  account-retirement hooks were also added to field rewrites that accept only bound inline values;
  the engine resolves overflow descriptors before binding mutable flyweights.
- Why tests missed it: the cache examples exercised typical capacity and release sequences
  without the boundary cases. The deterministic storage-epoch store-identity oracle was excluded
  with the clean allocation forks, so PIT could not observe changes to FSST spill restoration.
  Select that oracle with the deterministic codec policy its regular fork requires.
  The follow-up CI run also caught missing lesson front matter, a lesson link written relative
  to the fragment instead of its collected destination, and Java formatting violations. The scoped
  mutation and runtime checks did not consume those documentation and formatting contracts;
  the existing fragment, document-reference and Spotless checks reproduce these failures.
- Regression tests: `StoredOverflowPagesTest`, `OverflowRecordOwnershipTest`,
  `KeyValueLeafPageSlotInstallationTest`, and `OverflowPageSwizzleTest`; the cache tests use MEM-204's byte bound and ownership contract as
  their oracle. Existing ownership suites exercise commit, rollback, spill and failed-write paths;
  the clean-JVM heap regression bounds the original large-value history. Replacement tests cover
  all three inline installation APIs, both fused value kinds, heap/native input and DeweyID modes;
  descriptor copying is also checked with a full target frame.
- Fix: keep the complete random property in ordinary testing, exclude it from PIT discovery,
  remove the unused lookup mode, and use the cache's post-publication ownership check as the
  single admission check so retirement is checked at the publication boundary. Restore spilled
  and missing unwritten carriers for FSST preparation,
  independently of their leaf's table binding; already-written carriers stay detached. The
  clean-JVM storage-epoch equivalence suites guard this distinction. Preserve the existing
  inline-only field-resize cleanup without the extra account hooks; retained payload ownership is
  retired at whole-record replacement, inline installation and page retirement boundaries.
  The merge into the storage base later gave the field-resize paths and the overwriting of a history
  run the same release as every other removal of a reference, so that no removal has to be judged by itself.
- Validation: final-source scoped PIT killed all 85 changed-line mutants, with no uncovered
  mutants or dispositions. The filtered core run completed 682 tests with zero failures and two
  existing skips; the clean allocation fork passed 67 tests and storage-epoch equivalence passed
  26. The original history completed in its clean 1 GiB JVM, including the live-heap checkpoints.
  Run the regression suites with `./gradlew :sirix-core:test --tests io.sirix.page.StoredOverflowPagesTest
  --tests io.sirix.page.KeyValueLeafPageSlotInstallationTest
  --tests io.sirix.access.trx.page.OverflowRecordOwnershipTest
  --tests io.sirix.access.trx.node.OverflowHistoryHeapTest`; the lane commands are in
  [VERIFICATION.md](../VERIFICATION.md#pr-mutation-testing).
  The CI follow-up passed the 72-task compile/package invocation, 1,055 Python tooling tests,
  267 specification-tool tests, the combined 85% coverage gate (99% measured), fragment validation
  and document-reference validation (859 documents, no faults).
- Lesson: [lesson fragment](../lessons.d/overflow-mutation-lane.md), collected into
  [LESSONS.md](../LESSONS.md): mutation baselines need repeatable behavior tests, including the
  resource-cost contract, rather than random exploration.
