# Bug: REST mutation gate measures discarded XML transaction returns

- Symptom: the REST mutation verdict fails on two surviving null-return mutations in XML creation.
- Trigger: multipart XML upload or a streamed XML PUT invokes a Java insertion method inside a generic parsing lambda, then discards its transaction result.
- Invariant: effect-only parsing callbacks return Unit; decoding callbacks retain the decoded value.
- Root cause: both XML creation callbacks inferred the Java transaction return type even though only their insertion effects matter. Replacing that discarded return cannot change REST-231's observable result. XML updates already use Unit staging methods; JSON creation ends in a Unit assertion, while decoding callbacks need their values.
- Why tests missed it: the existing HTTP tests correctly observe committed documents and malformed-body refusals, not an unused intermediate value.
- Correction: give both effect-only XML creation callbacks the Unit type. Parsing, exception translation, commit order and resource ownership remain the same.
- Regression evidence: existing `XmlContentRestTest`, `MultipartResourceUploadTest` and `XmlCreateUploadCleanupTest` exercise successful publication, malformed input, format refusal and cleanup. Focused PIT verifies that the discarded-result mutants are removed. No behavior test can distinguish an unused return value.
- Evidence follow-up: source changes invalidate all five fail-before records under CONV-307; regenerate them after the final executable change, using their recorded baselines. Do not relabel old runs as fresh.
- Private text: the failed PR-body line contains an internal tool name. Prepare sanitized text for the owning delivery phase; no repository allow-list exception is justified.
- Lesson: choose Unit for effect-only generic callbacks; record evidence only after executable changes settle. See [LESSONS](../LESSONS.md).
- Vision check: this removes unused intermediate return values without changing REST behavior, defaults, storage or work bounds.

## Verification

- Focused offline HTTP suites: 90 tests passed (16 XML document, 63 multipart, 11 upload cleanup).
- Focused full-class PIT: 12 mutants, 9 killed, 3 surviving close calls on unchanged lines (109, 154, 156); no uncovered mutants. Both reported null-return mutants are absent. The changed-line CI verdict remains with the outer executor.
- Mechanical fail-before refresh: head failures/tests versus baseline failures/tests were 0/14 versus 6/14 for refusal status, 0/2 versus 2/2 for multipart format, 0/2 versus 2/2 for XML documents, and 0/1 versus 1/1 for each named query-range and logout regression. All five verdicts are proven.
- Private-text validation passes for the repository diff and the sanitized PR body prepared in `build/ci-fix/pr-body-sanitized.md`. The delivery owner must apply that body; this CI phase does not edit the remote PR.

## CI follow-up: reachable evidence and collected links

- Symptom: the evidence manifest, document traceability and Python tooling jobs failed; the CI verdict propagated their failures.
- Root cause: all five proof records cited an unpushed commit replaced by a commit with the same tree. A local object lookup passed, but a full-history CI checkout could not resolve the original object. Separately, the lesson fragment used a link relative to its source directory rather than its collected destination, `docs/LESSONS.md`.
- Why local checks missed it: local evidence validation could see the original object, and the final lesson fragment was not checked with the document consumer. The Python job's existing repository-document test caught the same dead link as traceability; its printed fragment refusal fixtures were expected output, not additional defects.
- Correction: mechanically rerun all five proofs on submitted commit `96bd13467ecf2c6a7e778e9272cf265780610a8b`, retaining their baselines and filters, and resolve the lesson link from the collected destination. No executable source or test changes are needed.
- Regression evidence: `test_doc_references.WorkflowTest.test_the_documents_of_this_repository_pass` and `doc_references.py check` both reproduced the dead link before correction. The refreshed proof counts remain those listed above; `evidence_manifest.py check` validates all five records against the submitted history.
- Private text: the current remote PR body passes the local private-text gate; the reported PR-body failure is superseded. No remote PR edit is needed in this round.
- Lesson: proof commits must remain available in submitted history, and fragment links follow the collected document's location. See [LESSONS](../LESSONS.md).
- Vision check: this repairs evidence provenance and documentation links without changing product behavior, defaults or work bounds.
- Verification: 1,084 repository Python tooling tests and 267 specification-tool tests passed with 99% combined branch coverage; document references reported 1,000 documents and zero faults, and specification traceability reported zero defects.
