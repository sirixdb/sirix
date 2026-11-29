# Bug: descendant-count conformance could reject correct stores or accept broken ones

- Fix / issue: review findings R01–R13 on `fm/sirix-descendant-count-tests`.
- Symptom: planned format/import tests could fail before reaching their assertions, while recovery,
  OpenAPI, path-summary and allocation checks could accept violations of FMT-501, REST-214/216,
  TXN-901 and TXN-908.
- Trigger: repeat a format-fixture creation; encode zero after another zero field; insert a first
  child; import to the left of an anchor; reuse a chain after inserting into its first level; run an
  import below its auto-commit threshold; exceed nesting beside a JSON document root; exit a crash
  child before its target; put schema-like prose in YAML; encode a PATH count with zigzag; defer
  path-summary maintenance until commit; allocate during benchmark invocation setup.
- Root cause: fixture identity and legal structural changes were treated as fixed, thresholds and
  crash preconditions were assumed instead of asserted, and source spelling, round trips or
  iteration-wide totals stood in for independent behavioral oracles. Duplicate domains and fixtures
  made those assumptions harder to correct consistently.
- Why tests missed it: the implementation is deliberately absent and the conformance tests remain
  planned. Their supporting assertions had no executable normalization check or allocation-boundary
  regression, and committed summary checks omitted the writer's live view.
- Regression test: corrected planned format, import, recovery and maintenance tests retain their
  requirement IDs; `DescendantCountOpenApiSupportTest` rejects description decoys and accepts
  equivalent YAML; `OperationAllocationProfilerTest` checks a 1 MiB operation excludes 16 MiB of
  preparation. The format oracle now uses handwritten unsigned vectors for PATH and document records,
  including zero at the offset located by a nonzero vector. Feature conformance remains pending and
  is not claimed as runtime evidence before implementation.
- Lesson: [independent oracles and verified preconditions](../lessons.d/descendant-count-conformance.md),
  collected into [LESSONS.md](../LESSONS.md). Assert that the intended boundary occurred, preserve
  fixture keys across mutation, and measure only the operation whose contract is being judged.
