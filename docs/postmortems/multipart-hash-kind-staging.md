# Bug: Unsupported multipart hash kinds stage uploads before rejection

- Fix / issue: R1, REST-216; `fix: Validate multipart hashes before staging`.
- Symptom: A multipart POST with `hashType=POSTORDER` returned 400 but created temporary
  upload files before rejecting the request.
- Trigger: Send JSON or XML file-part headers and content to `POST /uploads?hashType=POSTORDER`
  while withholding the final multipart boundary.
- Root cause: Hash-kind validation lived in the creation handlers, downstream of the route's
  body handler. Staging is itself a filesystem effect, so validation at the database boundary
  could not satisfy REST-216's refusal-before-any-effect invariant.
- Why tests missed it: Existing conformance cases inspected upload directories after the
  response; response-end cleanup removed the evidence of premature staging.
- Regression test: `MultipartHashKindValidationTest` watches upload creation events during an
  unfinished request, requires the specified 400 body before completion, compares it with PUT,
  and checks that absent, NONE and ROLLING still stage and import both representations.
  The old ordering creates a watched file and waits for body completion before validation;
  the corrected ordering rejects before the body handler. Focused command:
  `./gradlew :sirix-rest-api:offlineTest --tests 'io.sirix.rest.crud.MultipartHashKindValidationTest' --tests 'io.sirix.rest.crud.MultipartResourceUploadTest' --tests 'io.sirix.rest.crud.RestHashKindParameterConformanceTest'`.
  Execution results are recorded by the review phase; no pre-fix run is claimed here.
- Lesson: Validate inputs before the first side-effecting middleware, and observe transient
  effects during the request rather than only after cleanup. See [LESSONS.md](../LESSONS.md).
- Vision check: Rejecting an unsupported setting before staging preserves the fail-closed
  contract with one shared parser, no new default, and no per-record work.
