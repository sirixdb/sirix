# Bug: creation-time indexes retained unnecessary statistics invalidation

- Fix / issue: PR #1571; PIT changed-source check in Actions run 48413135450.
- Symptom: three changed-line mutants survived in `CreationIndexes`, all concerning the
  valid-time statistics-invalidation branch. The index and revision assertions still passed.
- Trigger: create a resource with valid-time indexes, optionally together with name indexes.
- Root cause: combining the valid-time and name definitions in a shared builder also retained
  the old statistics-invalidation branch. Creation and staged replacement have no registered
  statistics to invalidate; scanning the catalogue is unnecessary. The same shared boundary
  serves new/existing databases, content-less resources, replacement, parallel shards and REST.
- Why tests missed it: fresh-resource fixtures had no catalogue entry, so retaining or removing
  the invalidation produced the same observable state. Index results alone cannot distinguish it.
- Regression test: `CreationIndexesTest.creationSignalsPlansWithoutInvalidatingStatistics`
  seeds the public catalogue, invokes the compatible valid-time creation entry point, and checks
  catalogue retention, plan-cache signalling, caller-owned commit and persisted index kinds.
  Its oracle is the creation-time cache contract in `docs/STORE_LOAD_FUNCTIONS_SPEC.md`, not an
  internal call assertion. Run with
  `./gradlew :sirix-query:test --tests io.sirix.query.json.CreationIndexesTest`.
  Against the exact PR head `65aadf03d11ead554d9ee26c8c92fa07a220ae0f`, the test fails
  because the registered histogram becomes `null`; with the correction it passes. Local
  before/after logs and the failing JUnit report are under `.ci-evidence/local/` (ignored).
  Changed-line PIT kills all remaining mutants: core 4/4 and query 33/33. After compiling
  the CLI prerequisites, disposition rechecking reports 71 valid entries and zero errors;
  no disposition was added or changed. The 22 store/load/replacement name-index cases,
  fresh valid-time allocation test and REST Kotlin compilation also pass.
  Both work-budget commands from `docs/VERIFICATION.md` pass, including their allocation
  companion tasks (`.ci-evidence/local/budgets.log`). The native smoke admission check
  refuses the local run because available disk is below its 10 GiB CI floor.
- Correction: remove creation-time statistics invalidation and its unused database-name plumbing.
  Explicit index creation on existing data keeps invalidation. Existing store/load/replace
  regressions continue to check name lookups and single-revision creation.
- Separate CI failure: native smoke run 48413135534 failed during Gradle plugin resolution with
  Maven Central HTTP 429 responses, before compilation. It requires no code correction.
- Vision check: removing unnecessary catalogue work protects the engine's cost contract and
  keeps indexes versioned with the data; no new default or persisted behaviour is introduced.
- Lesson: distinguish creation-time cache effects from schema changes on existing resources;
  remove work with no applicable state instead of manufacturing a fallback. See
  [lessons](../LESSONS.md).
