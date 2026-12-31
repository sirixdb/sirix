# Import CI isolation and mutation evidence

- Fix / issue: PR #1744, CI run 52874800325.
- Symptom: storage and three cross-platform core jobs rejected an otherwise successful JSON
  import cleanup test; a Windows query reader test sometimes performed no checks. PIT reported
  unobserved behavior and obsolete REST dispositions.
- Trigger: run import cleanup after other database tests in the same JVM; finish the writer before
  reader threads are scheduled; run the changed-source PIT lane.
- Root cause: the cleanup oracle reinitialized process-global state, requiring unrelated database
  handles to be closed. The actual TXN-307 contract concerns the target and staged databases only.
  Both XML and JSON tests now inspect the existing database ownership diagnostic under their own
  canonical test directory. The reader test had no completion handshake before its stop flag.
  Its existing assertion also summed all readers instead of checking each reader. Similarity
  examples omitted equal actual shares ranked differently by the common-word proposal.
  File imports did not assert their returned revision; matching and text-separation examples
  omitted rename-before-copy and moving an element between two retained texts.
- Correction: constrain cleanup evidence to the owned paths; await one completed check per reader
  and assert each result. Assert document-order ties in common-word matching. Assert revision
  numbers and old/new document contents for file imports and identity in the two matching cases.
  Remove duplicate root unmatched-list collection (the shared callee already refreshes it). Remove REST dispositions
  for the deleted writer `use` scopes. Record three exact per-mutant equivalence arguments for
  unreachable equality inputs and uniform proposal-score scaling.
- Why tests missed it: focused runs had no unrelated handles; thread scheduling often started
  readers early; matching examples lacked discriminating proposal and edit sequences.
- Regression test: JsonNewVersionFailureTest and ImportCommitFailureTest inspect ownership without
  changing global cache configuration. ProjectionIndexStressTest checks reader completion.
  ImportConformanceTest, TreeMatcherTest, ImportIdentityConformanceTest and
  SimilarPairsPropertyTest execute the import and matching contracts with independent examples.
- A wrong first repair: a surviving mutant in the path resolution of a moved `null` was taken for dead code, and the
  resolution was removed, because a `null` has no index entry. But it also tells a numeric CAS index that its path no
  longer holds only numbers, and queries answer from the index only while it does. The resolution is back, and
  JsonMoveNumericCoverageTest compares a moved `null` with an inserted one (JAPI-313).
- Lesson: [test scope and matching coverage](../LESSONS.md) (fragment `import-ci-isolation.md`).
- Vision check: this preserves the [queryable history and stable identity](../../STRATEGY.md#vision)
  contract without adding a default or changing stored data. The import work and allocation budgets
  retain their existing bounds.
- Verification: 234 focused core regressions passed, followed by the refined XML case and the
  similarity suite with its original jqwik annotations. The concurrent-reader regression and both
  import allocation cases passed. Focused PIT over the reported sites generated 19 mutants:
  16 killed, no uncovered mutants, and three survivors matching the per-identity equivalence
  records. In particular, removing the separator, the rename-before-copy pass, the tie ordering,
  or the file import's revision result is detected by the corresponding behavioral example.
  The existing storage-epoch and allocation prerequisite suites also passed. Cross-platform
  reruns remain CI evidence; local execution was on Linux.
  Final core/query Spotless checks and Error Prone production/test compilation passed; fragment
  validation and `git diff --check` passed. Local logs and PIT reports are retained in the ignored
  `build/ci-1744` directory.
