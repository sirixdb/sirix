# Bug: REST CI retained superseded contracts and redundant parsing

- Fix / issue: PR #1750 (REST-229, REST-231, JAPI-103).
- Symptom: the Python lane expected the former logout bugs; REST mutation analysis failed.
- Trigger: run the pinned Python client against the corrected logout endpoint, or mutate the
  REST XML drain and path-summary database cleanup.
- Root cause: the pinned client recorded 400/500 logout failures rather than the current 200/400
  contract. The REST layer also drained XML after the shared shredder had already consumed the
  document. Path-summary tests checked answers without checking released database ownership.
- Why tests missed it: the external test pin froze its old oracle; redundant XML validation had
  no reachable work; path-summary success tests did not observe the database registry.
- Regression test: the pinned suite receives a patch derived from REST-229 before pytest runs,
  retaining both direct and wrapped logout cases. The original expectations failed in CI run
  53233532055 (200 versus 400 and 400 versus 500). `ReadAnswerParityTest.pathSummaryReleasesOwnershipBeforeAnswering`
  asserts no request-owned handle remains after success or refusal, for JSON and XML. Existing
  `XmlContentRestTest`, `RefusalStatusHttpTest` and `MultipartResourceUploadTest` check whole-document
  acceptance, trailing-content refusal and unchanged stored revisions.
- Lesson: [LESSONS.md](../LESSONS.md); update pinned external contract tests alongside intentional
  wire changes, and observe resource ownership as well as response content.

Local verification: the original pinned PY-084 tests reproduced both failures (2 failed); the
patched complete Python suite against real Keycloak and the rebuilt server passed (374 passed,
1 skipped). The patch is applied by `git apply`, the same consumer CI uses.
The focused JVM run passed all 152 cases. REST work budgets passed (26 tests, 4 planned skips),
and focused PIT killed the single database-cleanup mutant with the ownership test. Mutation
selection tooling passed 9 tests; documentation reference checking reported 998 documents and
zero faults.
