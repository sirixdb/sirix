# Bug: CI used two different bases for paths

- Fix / issue: PR #1709, CI run 52702958821.
- Symptom: both loss modes of `ResourceReplacementForkedJvmTest` committed successfully instead of injecting a force failure on macOS. Python tooling and specification traceability also failed on one lesson link. The aggregate CI verdict reported these failures.
- Trigger: a temporary root reached through the macOS `/var` symlink; a lesson fragment containing a link relative to its own directory.
- Root cause: the database canonicalizes its root before opening channels, but the crash fixture registered its fault injector under the lexical temporary root. Those prefixes name the same directory but do not match. Separately, lesson bodies are collected verbatim into `docs/LESSONS.md`, so a parent-relative postmortem link escaped `docs` when the validator resolved it from that destination.
- Why tests missed it: the ordinary Linux temporary directory has no symlink alias. The crash fixture omitted the canonicalization already used by `ResourceReplacementTest`. The lesson was not checked with the document validator before delivery.
- Regression test: the existing crash test checks TXN-705 clause 5 through both KEPT and LOST outcomes, then compares target bytes and reads every crash image in a fresh process. Running it with a symlinked `java.io.tmpdir` reproduces the alias mismatch locally. Its oracle rejects a successful uncertain commit or any lost or modified old target. The existing document validator and `WorkflowTest.test_the_documents_of_this_repository_pass` reject the dead link under CONV-107. No source-text assertions are added.
- Correction: canonicalize the fixture root before either test uses it, covering injector registration, database paths, crash images and subprocess temporary paths. Resolve the lesson link from its collected destination; all other links in this change's fragments already use that base. No production paths, defaults or performance budgets change.
- Lesson: extend the existing [CI path-identity lesson](../LESSONS.md); use physical roots for path-filtered fault injection and validate links from their consumer's base.

## Verification

The existing crash test failed locally in both loss modes before canonicalization with
`java.io.tmpdir` pointing at a symlink inside the worktree, reproducing the macOS report.
After canonicalization, all four cases of `ResourceReplacementForkedJvmTest` passed with
that same alias, and `:sirix-core:spotlessJavaCheck` passed. The first run completed the
core task's startup, lifetime and allocation prerequisites successfully; the focused
rerun excluded those already-passing prerequisites.

The CI Python commands passed all 1,045 repository tooling tests and 267 specification-tool
tests, with 99% branch-inclusive coverage (the threshold remains 85%). The 44 document
reference tests passed separately. The document checker reports 842 documents and zero
faults, and the fragment guard passes against the PR base.

All four Java cases also passed with the ordinary temporary root in a forced test-task
execution. Logs and local verification inputs are retained under ignored
`build/ci-fix-52702958821/`.
