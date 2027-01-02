# Known limitations and disabled tests

This document inventories every `@Disabled` / `@Ignore` test in `sirix-core`,
explains *why* it's off, and points at the tracking artifact (issue,
documented gap, or follow-up plan). The point: a future reader should never
have to guess whether a disabled test is hiding a real bug.

Categories used:

- **bench/manual** — long-running performance benchmark. Disabled in CI;
  expected to be removed locally and run on-demand. **Not** a correctness gap.
- **manual-utility** — helper tooling (e.g., dumps a canonical encoded
  frame for an external bench). Not a regression risk.
- **known-gap** — real correctness or capability gap, intentionally disabled
  until the underlying feature lands. Each entry below names the tracking
  doc.
- **legacy** — refers to a code path that has been superseded; the test
  documents behavior of removed/replaced code and is kept only for archeology.
  Should be deleted on next cleanup pass.

---

## sirix-core

| Test | Category | Notes |
|---|---|---|
| `service/xml/xpath/FunctionsTest.java#testPosition` through `#testElementAttributeInReturn` (19× `@Ignore`) | legacy | Tests for *not-yet-implemented* XPath 1.0 functions in sirix-core's own legacy XPath axis. XQuery is now dispatched through Brackit; this legacy axis is no longer the canonical query path. Safe to delete on a cleanup pass — they document feature gaps of a deprecated component, not active bugs. |
| `service/json/shredder/JsonShredderTest.java#testChicagoDescendantAxisParallel`, `#testChicagoDescendantAxis`, `#testShredderAndTraverseChicago`, `#testParseChicago` | bench/manual | Four Chicago-dataset shredder benchmarks (3.6 GB JSON corpus, not in CI). Use `removeAnnotation` locally + ≥ 16 GB RAM. |
| `service/json/shredder/JsonShredderTest.java#testBusinessServiceProviders` | known-gap | "Duplicate keys" — JSON spec allows duplicate object keys; Sirix's shredder de-duplicates. Test documents the behavior gap; no current customer ask. |
| `service/json/shredder/JacksonJsonShredderTest.java#testHistoricalEventsEnglish` | known-gap | Same "Duplicate keys" gap as above (Jackson variant). |
| `service/json/shredder/JacksonJsonShredderTest.java#testPerformanceComparison`, `#testShredderAndTraverseChicago`, `#testShredderAndTraverseChicagoAsyncAutoCommit` | bench/manual | Manual large-file shredding benchmarks. |
| `access/node/json/JsonNodeTrxInsertTest.java#testInsertingTopLevelDocuments`, `#testSerializeTopLevelDocuments` | bench/manual | 650 000-document insertion benchmarks with `println` instrumentation — pure scratch tests. Should be tagged `@Tag("benchmark")`. |
| ~~`index/IndexIntegrationTest.java#testHOTNameIndexAllKeys`~~ | re-enabled | NAME-with-HOT variable-length key serialization issue — verified to pass against the current HOT strict-Binna conformance work (see `docs/HOT_PAPER_IMPOSSIBILITY.md`). Test re-enabled this session. |
| ~~`index/hot/HOTFormalVerificationTest.java#comprehensiveBimodal5KPlus5K`~~ | re-enabled | Was "SirixIOException: leaf page capacity exhaustion at high-dup counts". Root cause found while fixing the projection grow-rebuild bug: stale swizzled `PageReference` copies kept reading `HOTLeafPage` instances the TIL had closed after a CoW overwrite (use-after-close on recycled 64 KiB frames → garbage keys → runaway splits / spurious capacity exhaustion). `PageReference.getPage()` now treats a closed HOT leaf as a cache miss and callers re-resolve via `logKey`. Test re-enabled and green (≈72 s). |
| ~~`index/hot/HOTFormalVerificationTest.java#scaleAscending200K`~~ | re-enabled | Was "FrameSlotAllocator size-class-4 exhaustion at 100K random" — same stale-swizzle use-after-close root cause as :3123 (the runaway splits exhausted the 64 KiB frame class). Re-enabled and green (≈3 s). |
| `index/hot/HOTMicrobenchmark.java` (class-level) | bench/manual | HOT microbenchmark suite. Designed to pollute the regular suite — enable manually. |
| `index/hot/HOTIndexIntegrationTest.java#testHOTPathIndexMultiRevisionVersioning` | (not actually disabled) | The `@Disabled` here is in a comment, not on a test. False positive in `grep`. |
| `page/SirixLZ77DumpEncodedTest.java#dumpEncodedFrameForNativeBench` | manual-utility | Utility that dumps a canonical encoded frame for the standalone C bench. Not a test. |
| ~~`io/ChecksumVerificationTest.java#CorruptionExceptionTests`~~ | re-enabled | 4 `SirixCorruptionException` constructor tests — re-enabled this session; all pass. |
| ~~`access/AsyncAutoCommitTest.java:asyncAutoCommit_underDocumentedConstraints_works`~~ | re-enabled | Surfaced the `KeyedTrieWriter.prepareIndirectPage` ClassCastException under `KEEP_OPEN_ASYNC_FLUSH` — root cause was a cross-generation `logKey` collision in `TransactionIntentLog.put`. Fixed this session by adding an `activeTilGeneration == currentGeneration` guard before reusing `existingKey`. Test now passes. |

### Async pre-flush (`KEEP_OPEN_ASYNC_FLUSH`) caveats

- **Rollback and reused offsets (fixed):** rollback now fences outstanding async flush
  work and invalidates caches for aborted, uncommitted writes before the offsets can
  be reused. Preallocated commits remain enabled by default; disabling them is no
  longer required for retryable async imports. See
  [`NodeStorageEngineWriter.invalidateCachesForAbortedUncommittedWrites` and `rollback`](../bundles/sirix-core/src/main/java/io/sirix/access/trx/page/NodeStorageEngineWriter.java)
  and the all-versioning-strategies regression
  [`AsyncFlushColdReopenVersioningTest.rollbackInvalidatesReclaimableAsyncPageOffsets`](../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/AsyncFlushColdReopenVersioningTest.java).
- **Pages without a reader:** an import that maintains CAS, path or name indexes writes changed index
  pages ahead of the commit and may write them again later; the former images stay in the file: 21.5 %
  of a store of 20,000 rows of 20 fields with two CAS indexes, a path, a name and a projection index.
  Record pages no longer do this
  ([TXN-314](../spec/TXN-transactions-durability.md#txn-314--what-a-flush-writes-before-the-commit)).
- **Crash durability:** async-flush imports mint NO intermediate revisions — nothing of
  the import is durable until the single final commit publishes. The synchronous
  auto-commit mode (`-Dsirix.import.asyncFlush=false`) restores
  progress-checkpoint revisions where a crash loses only the tail.

### A repeated member name in a resource without a path summary

If an object has a name twice, a query sees the first member
([QRY-940](../spec/QRY-query-execution.md#qry-940--an-index-gives-what-the-scan-gives)). The path summary says which names
are repeated. A resource that was created without one (`buildPathSummary(false)`) cannot say it, and the vectorized executor
still serves its aggregates, filters and groups: `sum(for $r in D[] return $r.a)` over `[{"a":1,"a":2}]` is 3 there, not 1.
The default is a path summary. Leaving every such resource to the scan would take the fast path from documents that have no
repeated name ([REPEATED_NAMES.md](REPEATED_NAMES.md#a-resource-without-a-path-summary)).

### The 1.0 format

Left open by the [joined format](FORMAT_INTEGRATION.md). Each costs work or space and gives no wrong answer. The numbers compare with the
code before the format and were [counted there](FORMAT_INTEGRATION.md#what-costs-more-than-on-main), not again since.

- **A half of a split index leaf is stored again although its bytes equal the stored leaf**, in every index: the file grows by that leaf; nothing is lost
  ([TXN-313](../spec/TXN-transactions-durability.md#txn-313--a-commit-stores-no-hot-page-that-did-not-change) compares no contents).
- **Reading one value by its index takes more instructions:** up to 6.3 % for a text and 2.2 % for a number; such queries get a little slower.
- **Reading a whole value index or grouping over a projection takes 1.7 % and 0.5 % more instructions in the first revision** of a resource; in the
  last one they take fewer.
- **The extrema of all groups read 12 % more bytes from the file with empty caches**, in 18 % fewer calls: the first such query after a start reads more.
- **Index pages above the leaves are larger by 8 bytes for each child**, 9.8 % in the store that was measured, and each leaf of a path or name index by 3
  bytes: the checksums need that space.
- **A commit of thousands of records takes 0.5 % more instructions**, for the sections of its index leaves and the check of the pages it reads.
- **Inserting and removing the flags of a record in the change log takes 40 to 60 % more instructions, changing them 8 to 18 %:** up to 13,000 in a
  commit of 58 million. For a row outside the first part of its block it is five to ten times as much; none of the measured stores has one.
- **A change-log slab with one value far from all others allocates 41,936 bytes, not 24,000:** a little more work for the garbage collector after such a commit.
- **XML resources store no node history**, whatever `storeNodeHistory` says: `sdb:item-history` looks at the last change of the record instead and can name a
  revision in which only a neighbour or a child changed ([VER-207](../spec/VER-versioning-bitemporal.md#ver-207--node-history-across-reverts)).

### Memory of a replacement

- **Replacing a resource with 2 GB of JSON needs more than 512 MB of heap.** With that heap the process ends
  with an `OutOfMemoryError`; the old content stays. An import into a new or an existing resource has no such
  limit. A replacement fills its copy in a plain transaction, whose bound is a number of pages that does not
  regard the heap ([TXN-407](../spec/TXN-transactions-durability.md#txn-407--a-store-adds-its-resources-complete-or-not-at-all),
  gap note). REST `PUT`, the command line and the MCP server use plain transactions as well. That is read in
  the code; what they need was not measured. Give such a process a larger heap.

## Platform

- **Windows + MEMORY_MAPPED storage: interrupted-first-commit recovery cannot re-initialize in
  place.** Windows hard-locks memory-mapped files, so the recovery path that truncates and
  re-bootstraps a damaged bootstrap-only resource fails while any mapping may still be live.
  Use the default `FILE_CHANNEL` backend on Windows (recovery is fully covered there); the
  corresponding `InterruptedFirstCommitRecoveryTest` cases are skipped on Windows.
- **Windows + MEMORY_MAPPED storage: recovery after a commit with an unknown outcome cannot
  truncate.** For the same reason the first writer after the reopen fails with "Recovery ...
  failed during truncation" when the candidate revision left bytes to remove
  ([TXN-705](../spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry)).
  Use `FILE_CHANNEL` on Windows; the `MEMORY_MAPPED` cases of
  `UnknownCommitOutcomeConformanceTest` and `UnknownCommitOutcomePropertyTest` that fail a commit
  barrier are skipped on Windows.
- **Pipelined commit (`KEEP_OPEN_ASYNC_COMMIT`): a running mutation can report a read error
  before the unknown outcome.** While the background hardening of an intermediate commit fails,
  a mutation that is already running does not wait for it. If the failed barrier lost bytes the
  mutation reads back, it fails with "Corrupt page reference"; the rollback or the close of
  that writer then reports the `CommitOutcomeUnknownException`, and every later write is
  refused with it
  ([TXN-705](../spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry),
  clause 2). After a failed mutation in this mode, roll back or close the writer before judging
  the failure.
- **Windows + MEMORY_MAPPED storage: `truncateTo` is refused.** For the same reason an explicit
  truncation throws `UnsupportedOperationException` there and changes nothing, open readers or not
  ([TXN-404](../spec/TXN-transactions-durability.md#txn-404--explicit-truncate)). A coordinated
  commit over several resources cannot withdraw the commit of such a resource and reports incomplete
  compensation. Crash recovery fails with the files as they were if it has uncommitted bytes to cut
  off. Use `FILE_CHANNEL` for a resource that must be truncated.

## Disabled-but-by-design

A handful of test classes ship `@Disabled` at the class level intentionally —
they're soak / stress harnesses gated behind a system property. These are
**not** in the table above because they're CI-correct by design:

- `stress/BitemporalSoakStressTest.java` — soak driver, gated on
  `-Dhot.soak.run=true`. Default path is `@EnabledIfSystemProperty`; class-level
  `@Disabled` is absent.
- `index/hot/HOTSoakTest` family — similarly gated.

## CI-enforced

The full sirix-core test suite (with the disabled tests excluded) runs on
every PR. Disabled tests count toward "skipped" in the JUnit XML output but do
not block CI. A future improvement: a CI step that asserts the count of
`@Disabled` does not increase between commits without an accompanying entry
here.

## Vectorized executor (analytical fast paths)

The `SirixVectorizedExecutor` fast paths (group-by, filtered count, aggregates,
count-distinct, multi-key group-by) only claim a pipeline when the brackit
detection proves the query's shape matches what the executor emits — anything
else falls back to the generic (always correct) pipeline.

### Fixed gaps (no longer limitations)

- **Moved subtree kept its old pathNodeKey when the target path already
  existed (path summary).** The move-maintenance contract is documented at
  [`PathSummaryWriter#adaptPathForMovedSubtree`](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/PathSummaryWriter.java).
  Regression coverage: [`PathSummaryMoveTest`](../bundles/sirix-core/src/test/java/io/sirix/index/path/summary/PathSummaryMoveTest.java).
- **Unscoped name sweep after re-open (generic aggregate path).** The
  path-scoped aggregate resolves its target path node by matching named
  ancestors, but read `PathNode#getName()` directly — which is only populated
  for path nodes created in the CURRENT process. On a deserialized summary
  every named ancestor looked anonymous, resolution failed, and the aggregate
  fell back to an UNSCOPED name sweep: `sum($doc.records[].age)` also counted
  `age` fields under OTHER roots (e.g. records moved out to an archive array).
  Names now resolve through the positioned `PathSummaryReader` (nameKey
  lookup), with the `__array__` sentinel treated as anonymous so fresh and
  re-opened summaries walk identically. Caught by the
  `ProjectionIndexStressTest` drop/recreate cycle (post-drop fallback
  answered 55 instead of 54).
- **Stale in-process registry serving after invalidation (projection paths).**
  The committed lookup fell back from the revision-scoped catalog to the
  in-memory `ProjectionIndexRegistry`, whose handles are gated only by
  `validFromRevision` — so after an invalidating commit (e.g. a subtree move
  out of the record set) a warm registry handle installed at create time kept
  serving the PRE-tombstone snapshot to every later revision in the same
  process. The catalog is authoritative whenever the resource carries
  catalogued projection definitions at the executor's revision: a catalog miss
  there means "not usable here" and a registry handle may not answer. Direct
  registry handles are isolated kernel-test fixtures, not a benchmark or
  production discovery route. Caught by the `ProjectionIndexStressTest`
  drop/recreate fresh-id cycle soak.
- **Sparse fields (projection paths).** Projection leaves now carry per-column
  presence bitmaps + per-column "unrepresentable value" flags (leaf format v2,
  self-describing tail — see `ProjectionIndexLeafPage`). Predicates over a
  missing field are false (the stored default never matches), group-by routes
  missing keys to the missing bucket (`'m'` segment / null group key),
  aggregates skip missing rows. Columns that ever saw null/object/array/
  kind-mismatched values are flagged and the projection paths decline them
  (typed kernels / generic pipeline answer correctly instead). An
  array-valued field is only unrepresentable when declared as a *scalar*
  column — declared with a trailing array step (`'/[]/genres/[]'`) it
  becomes a set column serving membership predicates (see
  `PROJECTION_INDEXES.md`).
- **Sparse group fields (scan path, single key).** The typed kernel
  synthesizes the missing-key group from `recordCount - visited` for
  top-level-array sources (this used to be a loud `QueryException`).
- **OR/NOT over a missing anchor field.** Brackit's detection now refuses any
  predicate without a *sound anchor* — a referenced field whose absence
  provably falsifies the predicate (`PredicateNode.findSoundAnchorField`,
  with correct three-valued Not/De-Morgan handling). `a > 1 or b > 1` runs
  on the generic pipeline; same-field ORs still vectorize. The executor
  re-checks at compile and fails loudly if an unsound tree slips through
  (e.g. an old brackit).
- **Double/decimal predicate literals.** `where $u.score > 9.99` was silently
  truncated to `> 9` (detection called `Number#longValue()` on xs:double and
  xs:decimal literals). Detection now emits exact leaves: `NumCmp` for
  long-representable literals, `FpCmp` for finite xs:double (double-space
  comparison — the interpreter's own promotion, including its precision loss
  for integers above 2^53), `DecCmp` for other xs:decimal literals carrying
  the exact `BigDecimal`. The scan path evaluates long/double/decimal
  document values per the interpreter's per-type dispatch; the projection
  path rewrites fractional thresholds over provably-integral columns into
  exact long-space predicates (`x > 9.99 ⟺ x >= 10`, verified by brute force
  against the promotion oracle in `FpCmpIntegralRewriteTest`).
- **Double projection columns (since the segment-directory redesign).** `jn:create-projection-index`
  accepts `double`/`decimal` column types; cells store exact doubles in an order-preserving
  encoding (predicate literals transform at plan time, aggregates surface `xs:double`). The
  value-exactness gate is fail-closed: a column that ever absorbed a lossy `BigDecimal`→double
  conversion declines value-exact serving and falls back to the generic pipeline. **Value
  aggregates (sum/avg/min/max) are served only under the pure-double-source provenance bit**
  (`COLUMN_FLAG_PURE_DOUBLE_SOURCE`, flags bit2): every cell of the column must have shredded
  from a `Double` source (in practice, JSON exponent-form literals like `1.25E0` that
  round-trip through `Double.toString`), under which the interpreted fallback provably
  accumulates in double space and types the result `xs:double`. Served sums/avgs use a
  seed-first document-order fold (bit-identical to the interpreter's pairwise fold,
  including lone `-0.0` and ill-conditioned association-order cases) and served min/max use
  `Double.compare` total order (`-0.0 < 0.0`, like the interpreter's comparator). Plain
  JSON decimals (`1.25`) shred as `BigDecimal`, the fallback accumulates them
  decimal-exactly (`Dec`-typed), and those columns stay count-only — as do integer-fed
  double columns (exactness is not the bar; result TYPE parity is) and `Float`-fed ones
  (the fallback types those `xs:float`). Predicates (incl. promoted decimal literals) and
  counts are served regardless. Double BODY streams **ALP-compress** when profitable (width
  escape 65: decimal scale pair + FOR-packed digits + verbatim exceptions, every cell
  verified bit-exact at encode time); non-decimal data falls back to plain FOR over the
  transformed bits byte-identically to before. Width bytes 66–255 remain reserved escapes.
- **Development-only projection prototypes are unsupported bytes.** Chunked,
  one-slot-per-row-group, and descriptor-inline proposals never define a
  compatibility format. Current readers do not sniff them and writers do not
  reset or migrate them. Any such payload fails closed. The current persisted
  layout is specified in [DISK_FORMAT.md](DISK_FORMAT.md#projection-indexes-segment--slot-layout).
- **Mixed int/double columns under predicates.** Document doubles are no
  longer truncated to longs during predicate evaluation (the `rating` 3 vs
  3.7 family), and the NumberRegion zone-map page prune now requires the tag
  to cover EVERY anchor slot before skipping a page (a long-only region says
  nothing about double-valued rows).
- **Mixed-type numeric group keys merge like the interpreter.** The typed
  key encodings canonicalize: integral doubles below 2^53 and long-representable
  integral decimals encode in the long key space; decimals equal to their
  shortest double form encode in the double image space; remaining decimals are
  scale-canonicalized (`2.5` ≡ `2.50`). So `18`, `18.0` and `18.00` are ONE
  group, matching the generic pipeline's `hash(doubleValue)` + `atomicCmp`
  equality. Mixtures whose interpreter grouping is ORDER-DEPENDENT fail
  LOUDLY instead: long keys + integral doubles at/above 2^53 (one double is
  `atomicCmp`-equal to several distinct longs — probe-verified order-dependent
  merging), long keys + non-shortest-form decimals with small integral images,
  and double keys image-colliding with non-shortest-form decimals (the
  interpreter merges them but renders the FIRST tuple's lexical). A `-0.0`
  double group key also fails loudly (interpreter merges it with `0` but
  renders first-tuple lexical) — unreachable from JSON ingestion, which loses
  the zero sign at shred time.
- **Negative-hash anchors now use the page-skip registry.** nameKeys are
  String hashes and may be negative (`active`, `amount`); the scheduler's
  publish/lookup guards exclude only the `-1` missing sentinel, so scans
  anchored on negative-hash fields populate and reuse the page-skip bitmap
  like everyone else (was: permanent full page sweeps).
- **Aggregate edge semantics.** `avg`/`min`/`max` over zero contributing rows
  return the empty sequence (was a fabricated 0); `count(... return $u.f)`
  counts non-empty derefs of ANY value type (was: numeric values only, and
  ignored `f`'s presence under predicates).
- **Decimal-valued aggregate fields.** `jn:store`/`JsonShredder` keep plain
  fractional JSON literals as BigDecimal (only round-trippable exponent-form
  literals become compact doubles), and the typed redo path folded them via
  `Double.parseDouble` while the interpreter sums xs:decimal exactly and
  divides via `Dec#div`. The `MixedAgg` accumulator now folds decimal rows
  exactly (order-free — parallel folds cannot drift) and delegates the avg
  division to brackit for digit-for-digit parity. The companion brackit fix
  (branch `feat/fpcmp-predicates`) repairs `divideBigDecimal`'s scale rule,
  which HALF_EVEN-rounded terminating quotients away (`1.0 div 2.0` = 0,
  `10.2 div 4` = 2.6).

- **Top-level multi-key grouping (fixed):** the scan prefers a provably dense
  group field as its anchor. If all keys are sparse and the top-level record total
  is known, the scan completes a pass per group field, counts each
  record under the first key it carries, and reconstructs the all-missing group
  from the total. A covering projection is no longer required for this case.
  [`TypedGroupByDifferentialTest`](../bundles/sirix-query/src/test/java/io/sirix/query/scan/TypedGroupByDifferentialTest.java)
  covers both-sparse keys, a further absent key, and reversed key order in
  `multiKeyBothSparseWithoutProjectionIsCompletedNotRefused`,
  `multiKeyBothSparsePlusAbsentKeyIsCompleted` and
  `multiKeySparseKeyOrderDoesNotChangeTheGrouping`. An entirely absent **first**
  group key still fails closed rather than reproducing the interpreter's
  order-dependent all-null grouping; see `multiKeyAbsentFirstKeyFailsLoudEvenWithDenseSecond`.
  For nested sources or unknown record totals, see the scan restriction below.

### Remaining limitations

- **Nested sources with sparse group fields (scan path).** The record total
  is only cheaply known for top-level array sources. Unpredicated single- and
  multi-key grouping now refuses the field-anchor scan when that total is
  unknown, after trying a covering projection. The retained generic evaluator
  supplies every group, including missing keys and their counts; nested scans
  no longer return partial groups. This restriction costs generic evaluation
  for nested sources without a usable projection, including dense ones.
- **Non-numeric aggregates.** `min`/`max`/`sum`/`avg` scans that encounter
  non-numeric aggregate values now refuse to the retained generic evaluator,
  including mixed numeric/string/null/boolean columns. Values and error codes
  therefore follow the generic evaluator instead of silently skipping items.
  Pure-string `min`/`max` retain their existing exact route. Predicate-excluded
  invalid values do not cause a refusal, and field counts still count present
  values of every type. Path-summary value statistics cannot establish numeric
  purity: deferred observations share a count and a later numeric value can erase
  an earlier string marker. Summary serving therefore declines `sum`/`avg`/`min`/`max`
  for all columns, including genuinely integral ones. Without a usable projection,
  value aggregates use the existing typed scan and its cached results; ambiguous
  types refuse to the generic evaluator. Structural field counts still use exact
  path-summary reference counts, independently of optional value statistics.
  A refused scan pays for the initial scan plus generic evaluation; the per-row
  kernels are unchanged.
- **Double-bearing aggregate columns and parallel summation order.** Once a
  column contains xs:double rows the interpreter's running sum becomes
  double and sequential fold order matters. Scan-backed `sum`/`avg` now refuse
  to the generic evaluator after detecting double contributors, even with one
  worker: merging separate integer/decimal/double totals also changes order.
  There is no permitted ulp discrepancy. Pure long/decimal folds remain exact;
  projection serving follows the **Double projection columns** contract above.
  The refusal changes cost (initial scan plus generic fold), not the row/page
  kernels or the ordered projection kernel.

These generic retries apply to queries compiled through `SirixCompileChain`.
Grouping retains the selected strategy's generic evaluator for sequential chains,
both `createParallel` overloads (ordered or unordered), and
`createParallelWithMorsel`. An outer `count(...)` counts the resulting groups
on both admitted and refused routes, for single and composite keys. Direct SPI calls signal
`VectorizedRouteRefusedException` instead.

`VectorizedReleaseCorrectnessTest` pins these three contracts against forced
generic evaluation before and after closing/reopening the store. Its execution
probe verifies actual SPI admission and grouping refusal/admission through the
sequential and parallel factories listed above; adversarial cases include missing
nested group keys, mixed-value type errors, excluded invalid values, cancellation
across worker partitions, mixed numeric promotion with one worker, and outer counts
over sparse and dense grouping.
`VectorizedFallbackExprTest` verifies that unrelated query/storage errors are
propagated rather than retried and that an empty sequence is a valid result.

Other restrictions:

- **`xs:float` document values in predicate fields** fail loudly: the
  interpreter compares xs:float operands in FLOAT space (`Float.compare`),
  which double-space evaluation cannot reproduce. JSON ingestion has not
  produced floats since the alpha13 narrowing removal.
- **Unsupported projection payloads are not migrated.** There is one supported
  projection format. Unknown metadata or non-canonical row-group descriptors
  make serving decline and make incremental maintenance fail closed. Replacement
  is explicit: drop the catalog definition, commit, then create it again so a
  fresh physical index id is initialized. There is no force-rebuild property.

The `TypedGroupByDifferentialTest` suite pins vectorized ≡
interpreted for the supported shapes, including typed (numeric/boolean/double)
and multi-key group keys, the negative-hash nameKey regressions, adversarial
sparse shapes (missing-on-30%, missing-on-all, present-but-null, mixed-kind
columns, sparse group keys/aggregates/predicates, OR/NOT-over-sparse), the
double/decimal predicate family across scan and projection paths, exact
decimal/genuine-double aggregate parity (jn:store vs shredder provenance), and
the multi-key dense-anchor selection (sparse anchor + dense second key in both
orders, dense anchor as the 2nd/3rd key, numeric dense anchor, mixed
provenance). See the fixed top-level grouping entry above for sparse completion
and the absent-first-key guard.

## Cleanup actions queued

1. Delete the 19 legacy XPath `@Ignore` tests (`FunctionsTest.java#testPosition` through `#testElementAttributeInReturn`)
   — they're 14+ years stale and refer to a non-canonical code path.
2. ~~Re-enable or remove `ChecksumVerificationTest.CorruptionExceptionTests`~~
   **Done this session.**
3. Tag the bench/manual tests with `@Tag("benchmark")` so they can be excluded
   via JUnit Platform configuration rather than `@Disabled`.
