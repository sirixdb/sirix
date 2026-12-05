# Diff-annotated JSON reads

[REST-301 through REST-311](../spec/REST-api.md#rest-301--diff-annotated-read-request-and-envelope)
define the wire contract, cost bounds and acceptance tests. The diff tree is an
opt-in extension to the resource read, not a replacement for the flat diff.

## Requests and navigation

```http
GET /database/resource?withMetaData=all&revision=7&diffAgainst=6
GET /database/resource?withMetaData=all&revision=7&diffAgainst=6&maxLevel=3&changeBudget=5000&runMin=8
GET /database/resource?withMetaData=all&revision=7&diffAgainst=6&nodeId=42&rootSide=old
GET /database/resource?withMetaData=all&revision=7&diffAgainst=6&nodeId=42&startNodeKey=44&startNodeSide=new&lastChildKey=50&lastChildSide=old
```

The keys in the navigation examples are illustrative; clients obtain them from
the response. The old revision must precede the selected revision. The default
scope is the document root value. Select a collapsed node by `nodeId` and
`rootSide` to expand it, or a synthetic group or run by its inclusive first and
last child bounds. Include the side of **each** bound; a moved key can occur
both as an old ghost and as a new record. Do not reuse the ordinary read's
exclusive-start paging semantics for a diff range.

Records retain the metadata-mode representation, with `change`, four
`changeCounts`, `changes`, `size`, `oldSize` where applicable, `mods`,
`descs`, `exact` and `collapsed`. The root's diff envelope carries scope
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
computation lock serializes independent diffs. Closing a connection cancels
its own worker and releases its readers without publishing a diff cache or
rewriting a sidecar. Ordinary GET without `diffAgainst` and the existing
flat `/diff` remain available.

Computed subtree and child-range reads also use identical immutable document-index
and name-page references as order-covering evidence. If that proof is absent,
scoped reads compare their endpoints without scanning unrelated document pages.

Count availability is decided once per request by
`DiffReadSerializer.countsAvailable`, then shared by candidate sizing, both endpoint
sizes, display exactness and descendant metadata. At this staged baseline counts
are available on ROLLING resources; NONE resources report explicit lower bounds.
CONF-110 step 2 must switch that one predicate to the independent persisted count
option. Hash fields and the envelope's `hashed` flag continue to describe hashing.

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
| `DiffReadPageCandidates.changedLeaves/dirtyKeys/identicalSlot/leaf/changedRecords/seek/sameReference/documentSize` | Primitive dirty-page/key lists, reused IndexLogKey per side and existing transaction page guards. Match physical refs and fragment chains before comparing pinned MemorySegment ranges; no array slice per slot. Unknown, overflow and unproven name-dependent slots decline. Existing page loading/guard/record decoding retained. |
| `DiffReadTree.buildNode/buildStableChildren/accumulate/position/childCount/add/get/set` and classification/sizing helpers | Packed primitive preorder rows and rollback of unused descendant rows. Reusable matcher per depth; stored parent totals and classified prefix give exact unchanged suffix weight without walking it. No per-node wrapper. Direct-list counts only when needed. |
| `DiffReadDisplay.count/selectDepth/node/emitChunks/emitChildren/synthetic/lowerBounds/wholeRootRun` and row accessors | Primitive contiguous rows and depth histograms. Group/run weights and exact counts use primitive loops; compressed suffixes are combined without reconstituting their nodes. |
| `DiffReadValues.changed/numberChanged/integral/number`, `NumberNode.readPrimitiveNumber` | Two-long request scratch. Page-bound INT/LONG tag/value reads avoid boxed Number. Existing nonintegral/overflow Number fallback and stored name/value-byte materialization remain; the type-sensitive equality contract is preserved. |
| `DiffReadJsonWriter` fields, primitives, number/hash/string, `quotedEscapedUtf8/escaped/wellFormedUtf8`, indentation and nesting | Fixed decimal digit scratch, reusable nesting flags, direct fixed hex output. Valid escaped UTF-8 copies ranges and emits escape bytes without decoded/escaped String construction; malformed flagged input retains ordinary decode/replacement behavior. Existing nonintegral Number lexical conversion may allocate. |
| `JsonOutputSink.Utf8OutputSink.utf8/tryEmitQuoted/ascii` and flush/grow helpers | Fixed 8 KiB diff output scratch; range copies skip array slicing. Ordinary sink's existing buffer growth policy unchanged. |
| `DiffReadSerializer.record/common/oldSide/value/childCount/position/counts` and envelope helpers | Direct writer, two pinned cursors, no Gson record tree or wrapper per emitted record. Existing raw string/name materialization and leaf hash/number materialization follow the storage API. No additional traversal for descendant sizing. |
| `DiffReadWork.position/check/comparison`, `DiffReadCursor` positioning methods | Request-owned counter and cancellation check; optional observer receives primitive key, constant purpose and pinned revision number. The revision getter is evaluated only inside the existing observer-present branch; unobserved callers pass their existing reader reference without an additional lookup, allocation or branch. No per-position event on production path. Existing positioning costs retained. |
| `AbstractDiff` movement wrappers and compare loops; `BasicJsonDiff`/ `DiffFactory` invocation | Request-local work checks (or absent check on unobserved callers), existing flat traversal and result objects unchanged; no new per-position object. |
| `JsonDiffSerializer.serializeDiffs/beginRead/addTypeAndDataProperties` and fragment serialization | Existing flat operation JSON DTOs retained; tracked reader borrowed instead of opening a second reader per fragment. Owned cursor closes in finally. |
| `DiffReadSource.select` and `DiffReadCandidates.addStep` | One validated JSON file tree per revision step; earlier trees not retained. Existing Gson parse cost proportional to recorded operations. Composition uses primitive sets and reads each usable file once. |
| `DiffHandler.computeFlatDiff/useUpdateOperations` | Validated operations read once; existing Gson DTOs and one Pair per selected flat operation, not per traversed document node. One Dewey ID decoded per selected operation rather than per sort comparison. |
| `DiffReadHandler.ResponseOutput.write` | Writes fixed-size UTF-8 chunks to final HTTP Buffer; no growing intermediate stream or full-body clone. |
| `JsonGet.getSerializedBody` and ordinary `JsonSerializer` | Only a registered test positive control borrows a tracked cursor. Unobserved ordinary read retains its existing serialization path; no diff check per serialized node. |

## Verification

This delivery exposes all three sources for the currently persisted hash/count
configurations. The independent descendant-count option (CONF-110), revised
side-qualified range/count-reuse conformance suite and measured REST-311
acceptance remain follow-up gates; do not treat the partial evidence as a
timed or full conformance verdict.

The approved staged merge does not waive REST-311 or SDV-120..123 scaling,
including the 10M-node fixture: they remain mandatory before the diff view becomes
user-visible in GUI PR C and before 1.0. No timed acceptance or measured crossover
is claimed; measurements require a dedicated timing slot and the unmeasured
accumulation default remains zero.


- `DiffReadFixedPositionRunWorkBudgetTest` compares 1,000 and 10,000
  heterogeneous-subtree fixtures with the same fixed-position changes.
- `DiffReadScopedWorkBudgetTest` checks zero positioning of hidden descendants
  and constant record work across 1,000/10,000-child no-op fixtures, for document
  and subtree roots on both sides and child ranges. Changed-endpoint controls
  assert independently known old/new values and range totals. Both hash modes
  and FILE_CHANNEL/MEMORY_MAPPED are covered.
- `DiffReadWireAllocationBudgetTest` asserts identical ordinary lexical escaping
  and zero warmed per-value writer scratch, using the CONV-306 instrument with its planted-allocation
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

### Review correction evidence for the PR

| Requirement | Executable check | Evidence boundary |
| --- | --- | --- |
| REST-304 | `DiffReadScopedWorkBudgetTest` | Fixture sizes and old/new equality independently determine counted sizes; hashless metadata stays inexact. CONF-110 remains a prerequisite for counted/hashless coverage. |
| REST-307 | `DiffReadScopedWorkBudgetTest` | Both root sides, document/subtree scopes, inclusive new-side ranges and rejected old-side bounds for retained children; outside changes are excluded. |
| REST-308/309 | `DiffReadScopedWorkBudgetTest`, `DiffReadFixedPositionRunWorkBudgetTest` | No-op scope work and nonzero changed-subtree controls; existing sparse-source/full-comparison equivalence retained. No budget widened. |

The identity check reads request-level revision-root references before allocating
the existing candidate scratch; it adds no per-node allocation or traversal.
Count availability is a request-level boolean passed into existing consumers.
Existing output/observation allocation tests are unchanged; their clean-JVM
execution, ordinary work budgets and changed-line PIT belong to the outer gates.
No mutation or allocation execution is claimed by this review correction alone.

Focused review verification passed all six cases in `DiffReadScopedWorkBudgetTest`
(four cases) and `DiffReadFixedPositionRunWorkBudgetTest` (two cases), with no
failures, errors or skips. A temporary worktree-local Gradle configuration limited
the test task to these classes and compilation dependencies, excluding unrelated
isolated startup/allocation tasks. Formatting was limited to the four edited Java
files. No full suite, lint gate, mutation run or timed campaign was performed.

Vision verdict for these corrections: immutable history and storage identity,
fail-closed equality, shared core implementation, existing format, specified
behavior and scope align. Speed evidence is deterministic counted work; the
full performance verdict remains partial until the ordinary budget, allocation
and timed gates complete. The opt-in contract and defaults remain unchanged.
The approved staging decision covers the remaining count and timing gaps above;
it is not evidence that those gates passed.
