# Bug: descendant-count conformance could reject correct stores or accept broken ones

- Fix / issue: review findings R01–R24 on `fm/sirix-descendant-count-tests`.
- Symptom: planned format/import tests could fail before reaching their assertions, while recovery,
  OpenAPI, path-summary and allocation checks could accept violations of FMT-501, REST-214/216,
  TXN-901 and TXN-908.
- Trigger: repeat a format-fixture creation; encode zero after another zero field; insert a first
  child; import to the left of an anchor; reuse a chain after inserting into its first level; run an
  import below its auto-commit threshold; exceed nesting beside a JSON document root; exit a crash
  child before its target; put schema-like prose in YAML; encode a PATH count with zigzag; defer
  path-summary maintenance until commit; allocate during benchmark invocation setup; generate a
  nested JSON chain deeper than one level; select a leaf without descending from the document root;
  stamp an imported container twice at one boundary; encode only the codec correctly while leaving
  the native heap wrong; import through an untested streaming entry point; traverse spilled records
  before sampling import reads; return metadata-free limited output or omit a requested revision;
  assume XML inherits JSON's nesting default.
- Root cause: fixture identity and legal structural changes were treated as fixed, thresholds and
  crash preconditions were assumed instead of asserted, and source spelling, round trips or
  iteration-wide totals stood in for independent behavioral oracles. Duplicate domains and fixtures
  made those assumptions harder to correct consistently. Codec-only byte checks and aggregate work
  limits omitted another representation and the individual boundaries of the contract; invented CLI
  and standalone-verdict inputs expanded the public contract beyond the specification. Encoder-derived
  zero images left fixed layout errors invisible, oracle traversals contaminated re-read budgets, and
  metadata checks lacked branch-specific presence assertions.
- Why tests missed it: the implementation is deliberately absent and the conformance tests remain
  planned. Their supporting assertions had no executable normalization check or allocation-boundary
  regression, and committed summary checks omitted the writer's live view.
- Regression test: corrected planned format, import, recovery and maintenance tests retain their
  requirement IDs; `DescendantCountOpenApiSupportTest` rejects description decoys and accepts
  equivalent YAML; `OperationAllocationProfilerTest` checks a 1 MiB operation excludes 16 MiB of
  preparation. The format oracle now uses handwritten unsigned vectors for PATH and document records,
  including zero at the offset located by a nonzero vector. Feature conformance remains pending and
  is not claimed as runtime evidence before implementation. The slotted-record suite applies the
  same vectors to native page bytes, reads corrupt slots through the real page reader and resizes
  bound records while preserving neighbouring slots. Import diagnostics must group every event by
  boundary without discarding imported keys. REST, Jackson, Item and LDJSON imports use the shared
  per-record reference. Complete codec and heap literals now pin every container and leaf under each
  legal setting; their field ledger is `descendant-count-golden-layout.md`. Import work is sampled
  through commit before correctness traversal. `DescendantCountMetadataCoverageTest` rejects plain
  JSON and missing range revisions, while each serializer branch requires its fixture keys.
  `configuredXmlParserEnforcesTheFiniteTestLimit` accepts the deliberately configured XML depth
  and refuses one more; reservation assertions use that same value. `leafSelectorsDescendFromTheDocumentRoot` and
  `recoveryChainsAreValidAtEveryDepth` exercise the previously broken fixture paths without the
  future descendant-count option. Focused commands include
  `./gradlew :sirix-query:test --tests '*DescendantCountFunctionConformanceTest'` and
  `python3 -m unittest discover -s bundles/sirix-query/bench/descendant-counts`.

- Lesson: [independent oracles and verified preconditions](../lessons.d/descendant-count-conformance.md),
  collected into [LESSONS.md](../LESSONS.md). Assert that the intended boundary occurred, preserve
  fixture keys across mutation, and measure only the operation whose contract is being judged.
