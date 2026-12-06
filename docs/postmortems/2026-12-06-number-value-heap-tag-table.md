# Bug: NUMBER_VALUE heap images numbered the number types with a second table

- Fix / issue: branch `fm/sirix-number-tag-unify` (FMT-219); found while writing golden record images
  for descendant-count step 2.
- Symptom: `ColumnarPageExtractor.extractNumbersFromPage` returned wrong values for every
  `NUMBER_VALUE` record. An integer `7` in an array came back as the double whose low byte was the
  varint `0x0e`, a `Long` was decoded as a `Float`, a `Float` as an `Integer` varint, and a `Double`
  as a `Long` varint. Fused `OBJECT_NAMED_NUMBER` records were decoded correctly. Expected: the
  stored value for every record kind that carries a number. The extractor is public API of
  `sirix-core`; its query user (`ColumnarScanAxis` under `VectorizedPipelineExpr`) is reached only
  when the vectorized optimizer stages are enabled, and they are commented out in `SirixOptimizer`,
  so default queries did not return wrong results.
- Trigger: any slotted page holding a `NUMBER_VALUE` record of type `Integer`, `Long`, `Float` or
  `Double`, passed to `extractNumbersFromPage`.
- Root cause: the number payload's tag byte had two numberings. `NodeKind.serializeNumber` (the
  record codec) used Double 0, Float 1, Integer 2, Long 3, BigInteger 4, BigDecimal 5, and the
  fused `OBJECT_NAMED_NUMBER` heap image reused that codec. `NumberNode.serializeNumberToSegment`,
  written later for the `NUMBER_VALUE` flyweight, invented its own order (Integer 0, Long 1,
  Float 2, Double 3, BigDecimal 4, BigInteger 5). Each node class decoded only its own writer's
  bytes, so every round trip passed. The extractor was written against the codec table, as its
  comment says, and applied it to both kinds. Each class kept the tags as private literals, so
  nothing tied the numbering to one place, and no specification named it. The same writer also
  invented its own `BigInteger` and `BigDecimal` bodies (a zigzag length, and the scale before the
  unscaled value); FMT-219 now defines one body per type and the heap image writes the codec's.
- Why tests missed it: every number test was a round trip through one class, which cannot see the
  numbering it shares with itself. `ColumnarPageExtractorTest` covered strings only. No test compared
  a tag byte with a table written independently of the encoders. The repository already carried a
  lesson for this hazard from the [numeric-tag postmortem](2026-12-diff-read-lazy-number-tags.md),
  where a lazy reader decoded a `NodeKind` stream with the packed page's tags: compare numeric reads
  in every representation. That rule did not prevent this bug because it binds readers, and the
  divergence here was between two writers; it also left both numberings standing, so a reader
  following it could still be verified against whichever table its own writer used.
- Regression test: `ColumnarPageExtractorTest.numberValueRecordsDecodeWithTheOneTagTable` (all six
  types in both record kinds) and `NumberTypeTagConformanceTest` (the tag byte of every type, in
  the record codec and both heap images, against a hand-written table).
  `./gradlew :sirix-core:test --tests io.sirix.page.ColumnarPageExtractorTest --tests
  io.sirix.format.NumberTypeTagConformanceTest`. Before the fix both fail on the `NUMBER_VALUE`
  cases; after it, they pass.
- Lesson: a persisted enumeration has one definition, which every writer and reader references,
  and a test pins it against a table written by hand. This strengthens the earlier
  [numeric-tag lesson](../lessons.d/diff-read-lazy-number-tags.md), which asked for the same value
  to be compared across representations: comparing reads cannot retire a second numbering, while
  one shared definition removes the divergence the comparison was watching for. See
  [LESSONS.md](../LESSONS.md) (the [fragment convention](../../changelog.d/README.md)).
