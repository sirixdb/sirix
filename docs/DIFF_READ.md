# The diff tree

[REST-301 through REST-312](../spec/REST-api.md#rest-301--diff-tree-request-and-envelope)
define the wire contract, cost bounds and acceptance tests. The diff route answers with a flat
list of operations by default and with the tree on `format=tree`.

## Requests and navigation

```http
GET /database/resource/diff?format=tree&first-revision=6&second-revision=7
GET /database/resource/diff?format=tree&first-revision=6&second-revision=7&maxLevel=3&changeBudget=5000&runMin=8
GET /database/resource/diff?format=tree&first-revision=6&second-revision=7&nodeId=42&rootSide=old
GET /database/resource/diff?format=tree&first-revision=6&second-revision=7&nodeId=42&firstChildKey=44&firstChildSide=new&lastChildKey=50&lastChildSide=old
GET /database/resource/diff?format=tree&first-revision-timestamp=2026-12-01T00:00:00Z&second-revision=7
```

The answer is one object: `format` (`sirix-diff-tree`), `version`, `database`, `resource`,
`old-revision`, `new-revision`, `root` with the record of the scope root, `childRange` for a range request,
`totalChanges`, `totalChangeCounts`, `grouped` and `hashed`.

The keys in the navigation examples are illustrative; clients obtain them from
the response. The first revision must precede the second; each is given by number or by a point in
time. The default scope is the document root value. Select a collapsed node by `nodeId` and
`rootSide` to expand it, or a synthetic group or run by its inclusive first and
last child bounds. Include the side of **each** bound; a moved key can occur
both as an old ghost and as a new record. The four bounds are inclusive, unlike the exclusive
`startNodeKey` cursor of a paged resource read.

### From `diffAgainst` to `format=tree`

Until 1.0 the resource read served the tree. The records are unchanged; the request and the object around
the root record are not:

| Before | Now |
|---|---|
| `GET /{database}/{resource}` | `GET /{database}/{resource}/diff` with `format=tree` |
| `diffAgainst=6` | `first-revision=6` |
| `revision=7`, or absent for the most recent | `second-revision=7`, always given |
| `revision-timestamp=T` | `second-revision-timestamp=T` |
| `withMetaData=all` | leave it out; it is refused |
| `startNodeKey`, `startNodeSide` | `firstChildKey`, `firstChildSide` |
| the root record with a `diff` member | an object with the root record under `root` and the members of `diff` beside it |

A server that does not know `diffAgainst` answers it with the plain read. A client tells a tree by
`"format": "sirix-diff-tree"`.

For per-node history fields and their snapshot selection, see
[REST-222](../spec/REST-api.md#rest-222--node-revision-metadata).

Records retain the metadata-mode representation, with `change`, four
`changeCounts`, `changes`, `size`, `oldSize` where applicable, `mods`,
`descs`, `exact` and `collapsed`. The object around the root carries the scope's
totals. Updated records expose the original type and value (and original name
for object members); deleted records and replaced-old records retain their
old position and old value. Unchanged descendants are collapsed. Hidden
changes at the depth cap and within budget groups are counted once, not
discarded. The default change budget is 5,000 (minimum 4); the default
unchanged-run threshold is 8 (0 groups even a single unchanged child). Changes are counted exactly
even when persisted descendant counts are omitted and the size fields are
lower bounds (`exact=false` for such containers and synthetic records).
Omitting stored immediate-child counts still requires exact immediate-child
counts, recovered by direct-list work only.

## Sources and concurrency

The successful response's `Sirix-Diff-Source` header identifies the source:

- `recorded`: one validated commit-time update-operations file for a consecutive
  pair.
- `accumulated`: all validated per-commit files of a wider span, with summed
  operation count strictly below `diffAccumulationMaxOperations`.
- `computed`: comparison of the two committed revisions; also the fallback for
  missing, invalid or over-budget files.

`diffAccumulationMaxOperations` is a nonnegative integer in server
configuration beside `port`. Its unmeasured default is zero (disabling
accumulation but not consecutive recorded reads). Only a measured REST-311
crossover changes that default. The body must be identical across sources:
operation labels and intermediate values do not define endpoint entries.
The computed path uses immutable page/fragment identity or conservative slot
comparison where sufficient, not equal ROLLING hashes alone. No per-request
computation lock serializes independent diffs. Closing a connection, also
before its worker starts, cancels its own worker and releases its readers without publishing a diff cache or
rewriting a sidecar.

Computed subtree and child-range reads also use identical immutable document-index
and name-page references as order-covering evidence. If that proof is absent,
scoped reads compare their endpoints without scanning unrelated document pages.

Count availability is decided once per request by
`DiffReadSerializer.countsAvailable`, then shared by candidate sizing, both endpoint
sizes, display exactness and descendant metadata. The predicate is
`ResourceConfiguration.hasDescendantCounts()` (CONF-110): a resource that stores counts
reports exact sizes whether or not it is hashed, and only a resource created with
`descendantCounts` false reports the explicit lower bounds
([REST-304](../spec/REST-api.md#rest-304--diff-metadata-change-type-counts-and-sizes)).
Hash fields and the envelope's `hashed` flag continue to describe hashing.

## Hot-path allocation audit

The audit applies the repository's **Performance Requirements** and
**Low-latency hot paths** rules: no new per-element scratch object, boxing, or
stream in the traversal/serialization loops. This is a source audit; storage
cache misses, existing record/value materialization, request-owned primitive
capacity growth and the final response bytes are distinguished from new
per-node scratch. The specific counted-work and allocation assertions remain
authoritative; the table is not a claim that all existing engine materialization
is allocation-free.

| Changed per-node/per-page methods (including their small accessors/helpers) | Storage and allocation |
| --- | --- |
| `DiffReadChildren.collect/match/same/inherited/matchCollected/findInPlaceSet/appendGap/append/ensureMatching/ensureOutput` | Primitive key arrays, rank map and per-depth reusable scratch. Monotone order is linear; reorder uses primitive Fenwick/suffix arrays. Geometric capacity growth only, no per-child record object. |
| `DiffReadCandidates.addStep/resolveSide/affectedChildren` and membership/count lookups | Primitive key sets and parent/count maps; deduplicate endpoint paths and affected child edges without per-edge Pair. The existing sidecar parser allocates per operation, not per unrelated document node. |
| `DiffReadPageCandidates.changedLeaves/dirtyKeys/identicalSlot/leaf/changedRecords/seek/sameReference` | Primitive dirty-page/key lists, reused IndexLogKey per side and existing transaction page guards. Match physical refs and fragment chains before comparing pinned MemorySegment ranges; no array slice per slot. Unknown, overflow and unproven name-dependent slots decline. Existing page loading/guard/record decoding retained. |
| `DiffReadTree.buildNode/buildStableChildren/accumulate/position/childCount/add/get/set` and classification/sizing helpers | Packed primitive preorder rows and rollback of unused descendant rows. Reusable matcher per depth; stored parent totals and classified prefix give exact unchanged suffix weight without walking it. No per-node wrapper. Direct-list counts only when needed. |
| `DiffReadDisplay.count/selectDepth/node/emitChunks/emitChildren/synthetic/lowerBounds/wholeRootRun` and row accessors | Primitive contiguous rows and depth histograms. Group/run weights and exact counts use primitive loops; compressed suffixes are combined without reconstituting their nodes. |
| `DiffReadValues.changed/numberChanged/integral/number`, `NumberNode.readPrimitiveNumber` | Two-long request scratch. Page-bound INT/LONG tag/value reads avoid boxed Number. Existing nonintegral/overflow Number fallback and stored name/value-byte materialization remain; two integral numbers of at most 64 bits are compared without allocation, as [JAPI-307](../spec/JAPI-java-api.md#japi-307--equal-json-numbers) requires. |
| `DiffReadJsonWriter` fields, primitives, number/hash/string, `quotedEscapedUtf8/escaped`, indentation and nesting | Fixed decimal digit scratch, reusable nesting flags, direct fixed hex output. One scalar emitter for every byte value: it copies unescaped ranges and emits escape bytes without decoded/escaped String construction or a vector prescan. Its continuation-byte reads require valid UTF-8, which its three call sites supply from stored names and string values. Existing nonintegral Number lexical conversion may allocate. |
| `JsonOutputSink.Utf8OutputSink.utf8/tryEmitQuoted/ascii` and flush/grow helpers | Fixed 8 KiB diff output scratch; range copies skip array slicing. Ordinary sink's existing buffer growth policy unchanged. |
| `DiffReadSerializer.record/common/oldSide/value/childCount/position/counts` and envelope helpers | Direct writer, two pinned cursors, no Gson record tree or wrapper per emitted record. Existing raw string/name materialization and leaf hash/number materialization follow the storage API. No additional traversal for descendant sizing. |
| `DiffReadWork.position/check/comparison`, `DiffReadCursor` positioning methods | Request-owned counter and cancellation check; optional observer receives primitive key, constant purpose and pinned revision number. The revision getter is evaluated only inside the existing observer-present branch; unobserved callers pass their existing reader reference without an additional lookup, allocation or branch. No per-position event on production path. Existing positioning costs retained. |
| `AbstractDiff` movement wrappers and compare loops; `BasicJsonDiff`/ `DiffFactory` invocation | Request-local work checks (or absent check on unobserved callers), existing flat traversal and result objects unchanged; no new per-position object. |
| `JsonDiffSerializer.serializeDiffs/beginRead/addTypeAndDataProperties` and fragment serialization | Existing flat operation JSON DTOs retained; tracked reader borrowed instead of opening a second reader per fragment. Owned cursor closes in finally. |
| `DiffReadSource.select` and `DiffReadCandidates.addStep` | One validated JSON file tree per revision step; earlier trees not retained. Existing Gson parse cost proportional to recorded operations. Composition uses primitive sets and reads each usable file once. |
| `DiffHandler.computeFlatDiff`, `JsonDiffSerializer.netOperations/select` | Validated operations read once; existing Gson DTOs and one selection record per selected flat operation, not per traversed document node. One Dewey ID decoded per operation of the net effect rather than per sort comparison. |
| `DiffReadHandler.ResponseOutput.write` | Writes fixed-size UTF-8 chunks to final HTTP Buffer; no growing intermediate stream or full-body clone. |
| `JsonGet.getSerializedBody` and ordinary `JsonSerializer` | Only a registered test positive control borrows a tracked cursor. Unobserved ordinary read retains its existing serialization path; no diff check per serialized node. |

## Verification

This delivery exposes all three sources for every legal hash/count configuration
and reads sizes from the independent descendant-count option (CONF-110, persisted
since descendant-count step 2). The large-subtree HTTP allocation prototype and
measured REST-311 acceptance remain follow-up gates; do not treat the partial
evidence as a timed or full conformance verdict.

The [REST chapter's pending work](../spec/REST-api.md#deferred-endpoint-conformance-work)
records the approved staged delivery and the gates required before GUI visibility
and 1.0.

- `DiffReadFixedPositionRunWorkBudgetTest` compares 1,000 and 10,000
  heterogeneous-subtree fixtures with the same fixed-position changes.
- `DiffReadScopedWorkBudgetTest` checks zero positioning of hidden descendants
  and constant record work across 1,000/10,000-child no-op fixtures, for document
  and subtree roots on both sides and child ranges. Changed-endpoint controls
  assert independently known old/new values and range totals. All three legal
  hash/count configurations and FILE_CHANNEL/MEMORY_MAPPED are covered.
- `DiffReadTrieHeightWorkBudgetTest` holds a pair of revisions across which the page
  trie grew or shrank to the same record work as one of equal height.
- `DiffReadModelPropertyTest` checks the records and totals of all three sources
  against a plain model of the classification rules on random edits.
- `DiffReadWireTest` asserts ordinary lexical escaping and numeric wire boundaries in
  the ordinary and mutation lanes. `DiffReadWireAllocationBudgetTest` asserts
  zero warmed per-value writer scratch, using the CONV-306 instrument with its planted-allocation
  controls. The HTTP allocation test separately measures the marginal cost of
  one additional collapsed child on both storage backends.
- `DiffReadWorkObservationAllocationTest` distinguishes both revisions for the
  same key and asserts no revision lookups or tracing allocation for unobserved
  positionings.
- The [work-budget commands](VERIFICATION.md) and independent conformance
  tests cover the ordinary path, count recovery, source identity, grouping,
  range scoping, concurrency and cancellation. See each requirement's
  evidence and gap fields in the REST chapter for completion status.
- REST-311 uses the [HTTP measurement protocol](../bundles/sirix-benchmarks/src/test/python/DIFF_READ_PROTOCOL.md)
  in dedicated fresh-process rounds; timed acceptance is separate from the
  normal unit/CI suites. The unmeasured default does not establish a
  crossover or a latency/scale acceptance verdict.

The [scoped-pruning write-up](postmortems/2026-12-diff-scoped-pruning-count-source.md)
records the root cause, regression controls and focused review evidence for the
scope-identity and count-source corrections.
