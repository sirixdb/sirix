# Projection read performance

These read paths depend on storage metadata, column encodings, and query semantics. They do not
recognize benchmark names, query numbers, particular field names, or dataset values. Sorted views
use the [encoded chunk format](DISK_FORMAT.md#encoded-sorted-views) and local copy-on-write edits.

## Storage reads

`FileChannelReader` captures the data-file size once for a batch of durable references. It refreshes
that bound for every batch, so a later committed append is visible to the same reader. Declared
length validation, short-read detection, and configured checksum verification remain in place.

A bounded prefix read can fetch a small page's header and body together. The checksum and
deserializer receive exactly the declared body, excluding following bytes. Larger pages fetch
their remaining body through allocator scratch. With batch-input borrowing enabled,
coalesced runs decode bounded views from the exclusively owned buffer when the byte pipeline
supports memory segments. Stream-only handlers
retain their page-copy path. Checksum views have independent positions and exact per-page limits.

With an empty byte pipeline and input borrowing enabled, overflow decoding borrows its serialized
input directly: both raw and compressed overflow decoders finish with independently owned payload arrays. This removes a
temporary native-frame allocation, copy, and release. Ordinary record and HOT page decoding
uses the owned-buffer pipeline because those pages can retain that storage. Packed HOT leaves
retain their metadata and slots under the same frame's lifetime. Configured byte handlers always run.

Batches with multiple page references can submit Linux `POSIX_FADV_WILLNEED` hints for upcoming
requested offsets before reading and decoding the current run: one hint per coalesced run, covering
the run plus a bounded tail for its last page. The default window of 1,024 offsets hints an ordinary
batch whole, up front, with 32 KiB tails. The advisory `prefetch` route that HOT, directory and
column-store scans use hints sorted offsets the same way; a page followed closely by another is
hinted exactly up to it. Hints do not queue Java tasks, retain page objects, or change the normal
integrity checks. Descriptor discovery is lazy; single-page readers and unsupported platforms keep
ordinary reads. Whole-file access hints remain separate opt-in policies.

Scratch backing, reuse, reclamation and first-read population are specified in the
[scratch ownership contract](DERIVED_QUERY_CACHES.md#column-lanes). Returned pages retain
independently owned data, never a borrowed scratch view.

Frame recycling scans only the bitmap prefix that can contain previously allocated slots. Each
bounded retry refreshes the monotonically advancing allocation limit; the scan wraps with an
increment and comparison. Atomic free-bit claims, count-credit fallback, and slot versions still
control ownership.

Fresh immutable projection side pages can accumulate in a separate bounded native window before
append. Their HOT parents remain pinned, so ordinary record snapshots can flush without scattering
each column's payloads. A reusable primitive permutation groups writes by index and segment kind;
references and result offsets retain their original positions. Immediate record dependencies use
the original queue. Both queues share one append owner and validate completed writes before either
publishes offsets. Explicit final drains include both queues. The default lazy active/frozen pairs
reserve 128 MiB for immediate pages and 8 MiB for grouped pages; larger individual payloads use the
immediate path. Existing formats, logical commits, and incremental mutations are unchanged.

## Versioned HOT projection slot reads

`StorageEngineReader.readHOTProjectionEntry` and the explicit-intent `readBlob` overload can
resolve a single projection slot without reconstructing unrelated entries. Newest values and
zero-length tombstones win; absence stops at a complete dump or the end of the declared chain.
The newest image supplies the side-page reference even when an older fragment supplies the value.
Every raw image is guarded through its use, and raw images have a separate cache from complete
leaves. A requested-slot result never becomes a complete-leaf swizzle.

`FileChannelReader` decodes these images into compact-image pool blocks without allocating a
writable allocator frame or building routing metadata. The page owns its block and returns it from
its teardown, which publishes the page closed and invalidates its stamp binding first; the page sees
exactly its image, never the slack of its block. When the pool's account refuses a block, the image
is decoded into a scratch lease that the fragment cache does not retain
([MEM-301](../spec/MEM-memory-pool.md#mem-301--one-account-for-the-compact-images)). Mode-zero images have an
exact-size `char[]` directory; packed images retain the directory, metadata and slots together.
Scalar misses in one fragment-chain walk share one freshly captured committed file extent. Complete reconstruction retains coalesced batch I/O and copies older projection values
straight into its private result. Compact images are immutable; writable copies restore full
writable capacity.
A decoder-only image is never published as a canonical complete leaf: the complete-leaf cache only
ever receives a fully built leaf, with its routing index, its off-heap frame accounting and its
ordinary stamp binding. The compact reader handles the persisted
[leaf body modes](DISK_FORMAT.md#hot-leaves-kind-12-v0)
under all four versioning policies.

Cache accounting charges the entire native allocation a leaf retains and releases, including
allocator size-class rounding and a transferred decompression buffer's bytes outside its parsed
view. A compact image is charged its exact body bytes; its pool block, class slack included, is
charged to the compact-image pool's own account in the allocator budget. Per-page heap
accounting is additional. `HOTLeafPage.getActualMemorySize` implements this rule;
`HOTCompactFragmentReadTest` checks both cache copies and transferred backing buffers against the
allocator's allocation size.

Segment-backed binary searches for eight-byte keys with a nonempty suffix prepare one masked
probe word per search. When the stored suffix has the expected length and at least eight bytes
remain at its start, an unsigned word comparison reads the suffix in one load. Differently sized stored
keys and suffixes with fewer than eight segment bytes remaining use the bounded generic comparator.
Compact fragments use the same segment-backed comparator.

Materialized leaves let inline blob values and tombstones omit the side-reference map access.
Requested-slot fragment and mini-page reads retain complete provenance internally; referenced
blob results and opaque slot callers retain their durable side-page reference.

Read intent controls cache admission:

- `POINT` may cache a resolved slot, including a known absence or tombstone. Four distinct point
  demands on one leaf, or an accumulated packed-size limit, request complete reconstruction. The
  index-metadata record, which every serving decision and every commit resolves on its own, and a
  single advertised set-summary column read this way. A sorted seek's first data chunk uses `POINT`.
- `SELECTIVE` resolves sorted-directory metadata without admitting it immediately. A reader-confined
  scope remembers one bounded, detached metadata miss. A successful point seek can admit it only
  if the data read did not consume the scope's single admission. Failed seeks and scans discard it.
- `SCAN` uses complete leaves. General blob reads retain this intent because they may enumerate
  many slots. A sorted cursor consumes its owned logical chunk without native promotion. Needing
  another chunk, or skipping a prefix, promotes through the guarded loader. Writers and shared-page
  backends use the ordinary complete loader.

Mini pages hold only bounded packed results and durable side-reference provenance. They use the
normal guarded cache lifecycle and byte accounting. Invalidation fences in-flight admissions on one
of 1,024 stripes, hashed from the resource and the durable key, so promoting one leaf to its complete
image normally neither serialises nor rejects a concurrent resolution of an unrelated leaf. A hash
collision does reject one, which costs nothing but a correct answer left uncached. A bulk clear
fences every stripe.
Their budget is derived from the allocator allowance and capped by the mini-page share of the
shared heap envelope and the compact-image ceiling; see [HOT cache sizing](#hot-cache-sizing).
Complete adoption discards the corresponding mini page.

Committed sorted slots also have a byte-bounded `ProjectionBlobCache`. It retains private copies of
length/hash-verified payloads under database/resource identity, committed root offset and integrity,
revision and logical slot. Raw blob hits return private copies. Sorted data and directory hits reuse
fully validated immutable descriptors, including directory child validation. Every array-returning
API on those retained views copies; writers cannot mutate the retained bytes. Descriptor objects,
column offsets and indirect separator arrays count toward the same byte ceiling. An admitted
sorted header or directory may also own its verified physical routing image. The complete image
and its scalar identity are charged to that same entry, even when another entry shares the image;
retention introduces no additional admission or cache allowance.
Cold point misses use selective slot resolution. One successful seek may admit its data payload or,
if that opportunity remains unused, one deferred routing payload. An abandoned open admits neither.
Group-tree reads use selective slot resolution and the same bounded retention.

For self-contained HOT images, the file-channel backend can select the requested projection entry
from the verified wire bytes without constructing or adopting a native leaf or a side-reference map.
The complete frame passes its normal checksum and byte-handler checks. Selection uses
the owned wire image, its directory and its value references. The immutable envelope and ordered
side-reference trailer are validated once; each selection checks every slot header it
visits. One read scope may own one bounded image shared by related logical reads.
Retained-byte accounting uses the owned image's actual length. Database, resource, revision, durable offset/hash and
invalidation generation fence reuse, including snapshots restored from an admitted routing entry.
No transaction, mutable page reference or guard is retained with that snapshot. Scope completion
releases its ownership; cached routing remains under its entry's byte charge. Larger images are
selected without retention. Metadata scans preserve
their ordinary blob-cache admission policy while sharing this bounded physical image. Existing
materialized pages still use guards, and later scan promotion uses the ordinary complete loader.

First-use referenced payloads decode zero-run frames directly into their owned heap arrays. This
preserves the existing codec and validates the encoded slice without reading reusable scratch tails.
Fragment side trailers reserve their validated reference count once and hold their lifecycle guard
for the batch; resource-ID fixup walks the map without constructing a temporary reference list.

This cache takes at most half the mini-page allowance, subject to its own heap share (below).
Its fixed associative sets account for retained bytes and object/table allowances, reject payloads
above 32 KiB, and evict within their byte limits. Resource/database clear,
truncate and rollback invalidate entries and fence in-flight admissions by generation. Writers
bypass this committed-payload cache.

### HOT cache sizing

The raw-fragment cache is split by allocation ownership. A committed fragment decodes
into an allocator frame on every backend that does not implement the compact reads — `MEMORY_MAPPED`,
anything reached through a plain `Reader` default — and on any byte pipeline whose handler has no
memory-segment support; on `FILE_CHANNEL` with a segment-capable pipeline, it uses a block of the
compact-image pool. One budget cannot bound both honestly, so `HOTFragmentCache` holds two
separately weighted halves and consults both on lookup, routing compact images and any heap-backed
images to `compactImages()`, and allocator-frame images to `nativeImages()`. The allocator-frame half
and complete leaves share the frame budget without per-cache caps; their reclamation is owned by
[MEM-201 and MEM-202](../spec/MEM-memory-pool.md#requirements--step-2-one-frame-budget-in-the-buffer-manager).
The compact half retains pool-block native bytes plus heap metadata; the mini cache retains heap bytes.
Each is charged its packed bytes plus the page's conservative fixed per-page heap estimate.
Compact images and mini pages have disjoint shares of the shared heap envelope;
`sirix.hotHeapCache.maxBytes` bounds compact images and also caps the mini share. Overrides accept
non-negative decimal byte counts, are capped by their shares, and zero disables retention: the
compact half retains nothing, and neither its sweeper nor the pool's relief is installed. A positive
value below the pool's 256 KiB slab unit still funds every cache that owns no pool block, the compact
half included, but the pool can carve no block from it, so native compact images are read through
scratch without being retained and the configuration read warns. Malformed values fail configuration.
See [Derived query-cache memory](DERIVED_QUERY_CACHES.md) for the allocation table.

Heap-only cache sizing still uses the former HOT split: for effective allocator allowance `B`,
`q = (B / 2) / 4`, the former native fragment share is
`f = min(q/2, max(q/4, 32 × 64 KiB))`, and the former complete-leaf share is `c = q - f`.
The mini-page budget is `min(c/16, HOT_IMAGES, HOT_MINI_PAGES)`. The projection-blob budget is
`min(miniBudget/2, PROJECTION_BLOBS)`, with retention disabled below 1 KiB. These calculations
size only the heap-only caches in a database's buffer manager; they reserve no part of the frame
budget. The compact half uses `HOT_IMAGES` independently of that split. The compact-image pool
reserves its slabs from the allocator budget, in 256 KiB units and never above the smaller of the
same `HOT_IMAGES` share and an eighth of that budget, and keeps them until the allocator shuts down;
a block freed by an evicted image is reused by the next image of its size class. When a class has no
free block and the account cannot grow, the decoder evicts one unguarded compact image of that class
from the compact half and retries before it falls back to scratch; it examines at most 32 blocks of
the class for one
([MEM-304](../spec/MEM-memory-pool.md#mem-304--a-refused-compact-image-lease-costs-a-bounded-number-of-steps)).
Retaining one image pins only its own block. Neither compact fragments nor mini pages hold an
allocator frame, so these caches have their own clock sweepers, which skip guarded
images, rather than relying on allocator pressure. Allocator pressure leaves all heap-only caches
intact. Point fragment walks, including walks answered from cached raw images, contribute to
`EngineWorkCounters.HOT_LEAF_LOADS`;
older point fragments contribute to `HOT_FRAGMENTS_WALKED`, and complete-leaf or mini-page hits
contribute neither. A FULL-versioned resource still bypasses the merge and contributes nothing.
Existing work-budget bounds are unchanged.

Two budgets meet in this pool: the heap-derived `HOT_IMAGES` share, and the allocator budget that its
slabs are charged to until the allocator shuts down
([MEM-302](../spec/MEM-memory-pool.md#mem-302--pool-slabs-are-not-elastic-in-10)). The smaller of the
share and an eighth of that budget is the pool's ceiling, so a read over many distinct compact
fragments can take at most that eighth from the frame caches.
[Derived query-cache memory](DERIVED_QUERY_CACHES.md#heap-envelope) owns how to size that pair.

Regression coverage: `HOTProjectionEntryReadTest`, `HOTMiniPageCacheTest`, `HOTHeapCacheBudgetTest`,
`HOTCompactFragmentReadTest`, `HOTCompactFragmentBatchReadTest`,
`ProjectionBlobHistoryReadTest`, `HOTLongSuffixSearchTest`,
`HOTHistoricalBlobReadWorkBudgetTest`, and `HOTProjectionMergeBytesTest`. The *Work budgets* block in
`docs/VERIFICATION.md` remains the required load/query work check.

## Projection execution

- Packed scalar dictionary predicates compare encoded IDs in word-sized groups. Dense consumers
  can materialize an immutable `int[]` representation on demand. Presence masks, partial final
  words, and string comparison semantics still apply.
- Numeric grouping of `(value + offset) / divisor`, optionally followed by a modulus, can reuse
  representative values when verified metadata proves one quotient for a block. The derived
  slices are local to the query and never replace ordinary cached column values. Overflow,
  unproven blocks, and exhausted representative caches take the ordinary decode path. When extra
  representative scratch space does not fit, an ordinary column fill remains available at its
  original budget.
- Sorted grouped extrema can read summary windows through independent readers at the same
  committed revision. Windows remain bounded to 1,024 summaries, and folding preserves key order.
  Each worker reuses one trie reader across its bounded summary window; payloads still use the
  ordinary scalar read and per-blob length/hash checks. Writer transactions retain the serial path.
  Started workers finish and close their readers
  before failures propagate; existing tie and unsupported-shape fallbacks remain intact.
- Grouped span top-K scans can visit leaves by a conservative upper bound. Equal first-group keys
  in the directory identify groups crossing leaves; combined revisioned leaf extrema bound their
  complete spans. A crossing group needs only its edge summaries and single-group interior bounds.
  The cutoff comes from completed groups, retains K+1 entries, and uses a strict comparison so ties
  still reach the existing fallback. Endpoint division remains separate and exact-score overflow
  still fails. A packed key arena, primitive candidate arrays, and 128 cached summaries bound memory
  below 48 MiB. Views above 262,144 leaves or 16 MiB of first-group keys keep the existing scan.
  Larger views also fall back after a bounded number of summary-cache misses when pruning is poor;
  missing acceleration metadata falls back, while malformed metadata is rejected. Writer-local
  queries retain their existing serial route.
- Bloom pruning stays serial when physical chunks can write different bits in the same logical
  output word. Parallel execution requires disjoint bitmap-word ownership and a fetcher that permits
  concurrent ranged reads. From 32 chunks, the walk uses one range per 16 chunks, bounded by CPUs.
  Range partitioning compares an even split with isolating the indivisible open chunk, charging one
  page per referenced tail; inline tails need no payload fetch. It chooses isolation only when that
  lowers the peak estimated work. Single- and many-literal probes use the same partitioning.
  Referenced sealed blocks use the configured fetch window; referenced open tails use one separate
  ranged fetch for the entire open chunk, independent of that window. An all-inline open chunk needs
  no ranged fetch. `BloomOpenChunkFetchWorkBudgetTest` guards the referenced-tail fetch bound.
- Narrow packed integers decode eight IDs from each loaded word. General widths and partial tails
  preserve the existing encoding and bounds.
- Composite dictionary grouping reuses one bounded string-identity proof cache per worker and
  pass across sequential subchunks. Canonical byte comparison and the registry's terminal collision
  check remain active. Rebinding to another registry invalidates cached proofs; there is no
  thread-local retention, and fully pre-proven components need no cache.
- Dictionary counting has a small, separately compilable row loop. It preserves counts, missing
  groups, and first-row ordinals. Cold JVM compilation and fully warmed execution must be measured
  separately when changing these method boundaries.
- Composite COUNT over numeric, temporal and global dictionary ID keys has a smaller primitive
  loop. It loads presence words once per 64-row block and compares complete identity tuples after
  hashing. Conditional global keys use the executor-resolved literal ID; missing fields and absent
  conditional alternatives keep their distinct identity markers. Local dictionaries, segment IDs,
  arithmetic/string transforms, aggregates and DISTINCT retain the general kernel.

Cached BODY bytes pass the store's checksum and descriptor gate before a verified-body capability
is created. Temporary masked buffers go directly to checked decoders. These paths remove repeated
verification of the same immutable bytes without admitting unchecked data into shared caches.

## Controls

Set system properties before opening resources. Defaults apply to both JVM execution and native
executables; the bounded overrides also support controlled comparisons on other workloads.

| Property | Default | Effect |
| --- | --- | --- |
| `sirix.filechannel.pagePrefixBytes` | `1024` | Prefix bytes, clamped to 4–65,536; 4 restores a separate header read. |
| `sirix.filechannel.coalesceGapBytes` | `65536` | Maximum gap between adjacent references in a coalesced run. |
| `sirix.filechannel.batchReadAhead` | `1024` | Requested-offset hint window, clamped to 0–4,096; 0 disables advice. |
| `sirix.filechannel.batchReadAheadBytes` | `32768` | Tail hinted past a page whose length is unknown, clamped to 4 KiB–1 MiB. |
| `sirix.filechannel.prefetchBatch` | `32` | References per advisory `prefetch` batch, clamped to 0–1,024; 0 disables the advisory route. |
| `sirix.projection.reuseWorkerProofCache` | `true` | Retain worker proof caches across subchunks; false restores invocation-local caches. |
| `sirix.filechannel.batchFileSize` | `true` | Reuse one allocation bound within each batch. |
| `sirix.filechannel.bufferBytes` | `131072` | Floor of every read's scratch-buffer request, clamped to 64 KiB–16 MiB, so ordinary page reads share one allocator capacity. |
| `sirix.io.borrowOverflowInput` | `true` | Borrow overflow input only for an empty byte pipeline; false restores the owned temporary frame and, unless the batch switch is set, owned batch input. |
| `sirix.filechannel.borrowBatchInput` | value of `sirix.io.borrowOverflowInput` | Decode coalesced page views while the read buffer remains exclusively owned; an explicit value overrides the overflow switch. |
| `sirix.projection.batchPhysicalOrder` | `true` | Batch fence reads for bounded, dense committed physical orders. |
| `sirix.projection.overlapDirectoryLoad` | `true` | Overlap dense committed document-order and column-descriptor reads using independent revision-bound readers. |
| `sirix.projection.columnDirectoryWorkers` | `32` | Column-major descriptor-walk worker ceiling, clamped to 1–64 and further limited by CPUs and one worker per 1,024 leaves. |
| `sirix.projection.parallelWalk` | `false` | Opt in to the parallel row-group-major directory walk; the serial cursor is the default. |
| `sirix.projection.prefetchAll` | `false` | Opt in to the background read-ahead sweep of every sliceable column on the first projection lookup. |
| `sirix.projection.bloomFetchWindowChunks` | `16` | Referenced sealed Bloom blocks per ranged read, clamped to 1–64; open-tail batching is described above. |
| `sirix.projection.coalesceBlobBatches` | `true` | Coalesce bare durable blob offsets after capturing verified leaf state. |
| `sirix.projection.packedStringSlices` | `true` | Keep eligible scalar dictionary IDs packed until needed densely. |
| `sirix.projection.constantBucketSlices` | `true` | Enable query-local numeric grouping representatives. |
| `sirix.projection.numericProofs` | `true` | Read optional revisioned full-presence numeric bucket proofs. |
| `sirix.projection.packedDictionaryCounts` | `true` | Count eligible packed dictionary IDs without a dense ID array. |
| `sirix.projection.longLaneCompositeCounts` | `true` | Count composite keys with exact long identities in a separate primitive loop. |
| `sirix.projection.dictionaryCountBatches` | `true` | Enable local-dictionary COUNT batching in `ProjectionColumnGroupScan`; literal `false` selects its general row kernel. Whole-leaf `ProjectionIndexByteScan` batching is unconditional. |
| `sirix.projection.sortedSummaryMaxWorkers` | `4` | Worker ceiling, clamped to 1–8 and further limited by CPUs and one worker per 1,024 leaves of the queried key range. |
| `sirix.projection.sortedLookahead` | `8` | Candidate leaves the sorted bound walk and span scan fetch as one batch, clamped to 1–64; 1 restores one read per step. |

The retained-buffer population and summary windows are bounded; decoded column fills also obey the
existing projection memory budget. Input properties do not weaken revision or integrity checks.

Build and write controls apply while a projection is built or a load flushes pages:

| Property | Default | Effect |
| --- | --- | --- |
| `sirix.projection.sortedRun.budgetBytes` | `min(heap/16, 512 MiB)` | Heap ceiling for resident sort keys while a sorted view is built; larger builds spill sorted runs. |
| `sirix.projection.sortedRun.spillDirectory` | `projection-sort-spill` in the resource's directory | Root for the spilled runs of a sorted-view build; each resource spills into its own subdirectory, named after the resource and a digest of its path. |
| `sirix.asyncFlush.groupSidePages` | `true` | Group fresh immutable side pages whose parents remain independently pinned. |
| `sirix.asyncFlush.sideGroupTargetBytes` | `4194304` | Positive grouped-window byte limit, capped by the ordinary side-page limit. |
| `sirix.asyncFlush.sideGroupTargetCount` | `1024` | Positive grouped-window page limit, capped by the ordinary side-page count limit. |

## Validation entry points

`FileChannelReaderBatchBoundsTest` checks body boundaries, checksum rejection, buffer reuse,
append/truncation visibility, and stream-handler compatibility. The reader keeps no buffers of its
own: every read borrows allocator scratch through a `ScratchLease`. `ScratchLeaseTest` checks the
capacities, the budget and its scratch reserve, bounded resident reuse, exact-once return and
concurrent ownership; `FileChannelReadScratchTest` checks that page, region and coalesced reads
reuse resident buffers, return them on every failure path, and fall back to page reads when a span
is refused.
`FileChannelReadAheadTest` exercises real files, caller order across advisory windows, appends,
corruption and truncation, plus unsupported-channel and invalid-hint handling.
`ProjectionStringIdentityRegistryTest` forces fingerprint collisions, including after cache reuse
and registry changes. `FrameSlotAllocatorTest` checks concurrent ownership, recycled-bitmap wrap,
and stale versions.
`BorrowedOverflowDecodeTest` checks raw and compressed input lifetime on heap/native storage,
configured handlers, malformed payloads, and the diagnostic off switch. Mixed HOT/overflow batch
tests also overwrite both span and final-body buffers before reading previously returned pages.
`ConstantBucketGroupCountTest`, `PackedDictionaryPredicateTest`, and `PackedIntegerWordDecodeTest`
use independent result or encoding oracles. `ProjectionSortedGroupSummaryTest` exercises revision
history, edits, asynchronous flushes, and worker cleanup. `ProjectionSortedMissingAggregateTest`
checks the four range shapes over an optional aggregate field — a range fully containing a leaf
without a summary declines without the second walk, the two meeting such a leaf at an end still
walk, one of them still serving, and a range whose leaves all have summaries is served from them
alone — against independent answers, plus rejection of obsolete headers across all four versioning
types, per-commit insert/update/delete maintenance of the count, a spilled build, summary rebuilding,
and the leaf recount staying a build-time cost no maintenance write pays. `ProjectionBlobBatchReadTest` checks ordered sparse and duplicate requests,
inline/overflow transitions, writer-local state, historical revisions, and per-payload integrity
while reusing traversal workspace.
`LongLaneCompositeCountTest` checks 1–64 numeric/temporal keys, conditional global IDs, missing
values, partial bitmap words, predicate trees, forced hash collisions, partition merges, first-seen
ordinals, discard handles, metadata errors and checked-transform fallbacks against row oracles.
`DictionaryCountBatchTest` checks dictionary cardinalities, dense/packed ID paths, missing values,
predicates and trees, discarded partitions, reused scratch, and earliest source ordinals against a
row oracle. Merged representatives must decode to the exact group key; the first-seen ordinal is
checked independently because an existing table merge may retain any valid key representative.
`ProjectionSortedSpanScanTest` compares an independent grouped oracle across split/deleted leaves
and historical revisions, and checks ties, signed division, overflow, pruning, missing metadata,
corruption and unselective fallback. `ProjectionSidePageLocalityTest` checks physical grouping
across mixed record snapshots and reopened edits for both slot layouts and all versioning types;
`AsyncFlushFailurePathTest` covers both native queues, their bounds, rollback and append failures.

Measure cold data-cache reads, fresh processes with warm data caches, and repeated executions within
one process separately. Run profilers separately from ranked timing. Retain exact-result and query
serving-route comparisons alongside elapsed time, allocations, GC, and filesystem input.

## Dense physical-order reads

Fence chunks still contain 32 physical leaves, keeping a fine-grained write local to a small stored
unit. A committed order with equal live and physical counts must visit every chunk in any valid
permutation. For 1,024 through 1,048,576 leaves, the reader fetches windows of 64 chunks and retains
only packed predecessor/successor links. Additional scratch is bounded by 8 MiB of links plus one
488 KiB window of decoded chunks; the output permutation is also required by the scalar reader.
Owner ranges, lengths, links, slot bounds, tail and total live count remain checked. Sparse orders,
smaller/larger orders and writer readers keep the existing demand-driven traversal.

Opaque blob batches capture marker bytes after validating each HOT leaf's stamp. Bare durable
offsets can then use the backend's coalesced reads; references carrying a checksum or an in-memory
page retain scalar reads. Every payload still requires its own marker length and content hash.
Writer-local blob reads retain their previous lifecycle. Coalescing can read gaps between requested
pages within the existing bounded span/gap policy, trading some bandwidth for fewer serial reads.

`ProjectionPhysicalOrderBatchTest` checks bounded batches, reordered document links and historical
revisions under every versioning strategy, semantic corruption, and a sparse order whose unused
physical chunk is missing. `ProjectionIndexFencesTest` retains the unchanged-chunk sharing checks
for local updates. `ProjectionBlobBatchReadTest` exercises scalar/coalesced integrity checks, mixed
inline/overflow windows, duplicate and missing slots, writer state, and reopened history.

## Sorted views

A projection may declare a sorted view: every projected record, ordered by a list of key columns
and then by record key, like a table's `ORDER BY` key. The declaration names columns only
(`ProjectionSortedSpec`, the load-time `ProjectionSpec`, or the optional fifth argument of
`jn:create-projection-index`); it carries no filter literal. A grouped extremum whose string equality
filter names exactly a leading run of the key columns, grouping by the next key column and
aggregating the last one, is served from the one contiguous key range those literals encode. Every
route — per-leaf group summaries, leaf bounds, the span scan and the full-key scan — is restricted
to the leaves that can hold that range; boundary leaves contribute only their in-range groups, and
their wider bounds only weaken pruning. Equality columns must be string columns, so a literal
compares as the interpreter compares it; any other shape falls back to the generic route.

A row whose key cannot be represented exactly (an unrepresentable or non-integral cell, or a whole
encoded key longer than 4 KiB, record key included) is still stored, under a reserved key that
sorts after every ordinary key. The directory header counts such rows, and the sorted route
declines — the generic route then answers — while the count is nonzero. The key bound limits individual tuple storage; an oversized tuple can use the generic blob side
page, and oversized directory fences use separate separator records. The header also records the
view's key layout. If the configured column kinds no longer produce that layout (for example after a
`sirix.projection.temporalKinds` change for a timestamp key column), maintenance writes every row
it touches under the reserved key rather than mixing two encodings, so the view declines until
those rows are rewritten under matching kinds. This has a write cost: in that state, every commit
that touches records still stored under their old key scans the view in key order until it has
found them, which on a large view can mean reading most of it. Results stay exact. An index
declaration never rejects a valid document; a full or unwritable disk fails the load as any write
does.

A row whose aggregated last key field has no value can be ordered, but no route can prove its
group's extrema: its leaf gets no group summary, and the full-key scan declines the group it falls
in. Such a query used to walk the queried range up to twice before falling back to the generic
route — once through the leaf summaries, to the first leaf whose summary is missing, and once key
by key, to the first row without a value — which could make the view slower than no view at all.

The second walk is now skipped whenever the first one has already proved it futile. The summaries
route still runs for every range. When it stops at a leaf that lies entirely inside the queried
range, that leaf holds a row of the range with no value, so the full-key walk would seek the
prefix only to reach the same row and decline: the route declines there and then, without reading
a single data leaf. When the leaf without a summary instead meets the range at one of its two
ends, the offending row may be one of that leaf's rows outside the range, and the full-key walk
runs exactly as it did before — it may well serve the range, and nothing that used to be served
stops being served. A leaf's position is read from the fence keys the directory already holds, so
the test costs no read of its own.

One case therefore still pays both walks: a range whose only row without a value sits in a leaf
straddling one of its two ends, so the summaries walk covers the whole range without proving
anything and the full-key walk then reaches that row and declines. It is left alone on purpose.
Removing it would mean declining on the view-wide count up front, which would also decline every
range whose own rows all carry a value — including the ranges that leaf serves from its other end
— and that loses more than the walk it saves. As it stands the case costs exactly what it cost
before the count existed, never more, and the full-key walk can still serve such a range outright.

The directory header counts rows without an aggregate value, beside the reserved
unencodable rows. Only a positive count turns a missing summary wholly inside the range into a
proof that the key walk must also decline. A zero count leaves the ordinary fallback in place.
Reserved unencodable keys are not well-formed row keys, so the two counts never overlap.
The [header contract](DISK_FORMAT.md#encoded-sorted-views) specifies count applicability and format rejection.

Each inserted or removed key is classified from its own bytes, so the count follows edits without
extra reads. Initial builds and explicit summary rebuilding count a leaf's missing values only
when it has no summary: a summarized leaf provably holds none. Non-aggregate layouts need no count.

Chunk encodings, packing limits, blob residence and persisted proof flags are specified in
[On-disk format: encoded sorted views](DISK_FORMAT.md#encoded-sorted-views).
A proven single-group chunk supplies its group key from the directory fence and its extrema from
bounds, avoiding a summary read. Chunks without that proof use ordinary summaries.

An eligible `ProjectionSortedGroupSma` adds one exact min/max entry per logical group above the
chunk summaries. It is maintained only while groups do not outnumber chunks; missing aggregate
values and group keys wider than 128 encoded bytes decline this acceleration. A private edit-path
node cache bounds repeated metadata decoding. Interior changes retain their proven extrema;
insert-only changes combine existing and inserted extrema exactly; removed endpoints use an exact
post-edit group scan. Invalidated or retired trees leave the bounds/summary/key routes available.

Memory and maintenance cost:

- The initial build keeps at most `sirix.projection.sortedRun.budgetBytes` of keys and references
  on the heap. Beyond that it sorts the resident run, writes it to a run file in its own build
  directory under the resource's spill directory and reuses the blocks. That directory is
  `projection-sort-spill` inside the resource's directory, never `java.io.tmpdir`;
  `sirix.projection.sortedRun.spillDirectory` replaces its root and keeps one subdirectory per
  resource. Runs pass through the resource's byte handlers exactly as its pages do, so a resource
  configured with the `Encryptor` never writes a plaintext sort key to a run. Publishing merges the
  runs with one 128 KiB buffer per run (plus a 64 KiB stream buffer for stream handlers) and encodes
  leaves as keys stream past. Run files are deleted after the merge or when the build is released or
  aborted. A run file that cannot be deleted is logged and never fails the build or masks another
  failure; like the runs left by a process that died, it is deleted the next time the resource is
  opened, while live builds in this or another running process are kept. An I/O error while
  spilling or merging fails the load with an error naming the spill directory and its cause.
- Per commit, maintenance takes each touched record's old key from the key it last wrote for the
  record in the open transaction. That memory survives queries served inside the transaction,
  failed commits and the drop of another index. Otherwise it derives the key from the revision the
  writer represents (after `revertTo`, the reverted-to revision). It uses that key directly, with
  no read, when the view already existed at that revision with the current layout and no reserved
  rows. Otherwise the derived keys are checked against the view in one key-ordered pass that reads
  each leaf once. Any record the view does not hold under its derived key, such as one whose row was
  built inside the open transaction, is found with one ordered scan. The commit's removals and
  insertions are applied as one sorted batch: each touched leaf is rewritten, and its group summary
  re-encoded, once; each touched bounds chunk is copied and published once. A leaf that overflows
  is repacked into bounded local chunks; small chunks may merge with their right neighbor. Only
  directory nodes whose entries change are rewritten, with an edit-local node cache avoiding
  repeated decoding. Unaffected chunk IDs and bytes remain stable.

## Sorted span candidate priority

For span views with at least 1,024 leaves, `ProjectionSortedSpanScan` builds a primitive max-heap
inside the existing candidate permutation. It removes only the highest remaining upper bound until
the unchanged strict K+1 cutoff proves the remaining leaves cannot win. Smaller views keep indirect
sorting. Heap ordering can change the visit order of equal-bound leaves; the exact tie fallback and
summary-read budget still apply. Fewer comparisons do not guarantee fewer reads, so both elapsed
time and filesystem input belong in the comparison.

After `readUnordered` validates sorted, unique positive physical IDs, endpoints 1 and N prove the
N-entry bounds array covers the complete dense range. Such views can use `leafId - 1`; all other
views keep binary search, and missing IDs still raise. Neither change allocates another candidate
array or changes stored formats, revision visibility, write granularity or memory ceilings.

`ProjectionSortedSpanScanTest` exercises the adaptive heap and dense-bound routes against independent
row folds, including large cross-leaf groups, deletions, inserted splits, reordered histories, signed
division and different K values under every versioning strategy. An unselective tied view checks
that candidate priority retains the existing bounded fallback.

## Overlapping committed directory loading

`ProjectionDirectoryLoad` can overlap descriptor discovery with document-order loading for committed
column-major views whose validated order header declares equal physical and live leaf counts. It
uses the same 1,024–1,048,576-leaf bound as dense physical-order reads. Descriptors can be discovered
in physical-ID order before the complete document permutation is available; they are reordered only
after the full chain and every descriptor have been validated. The additional identity and reference
arrays are bounded by 12 MiB, with no persisted representation change.

Every worker leases an independent reader at the caller's exact revision. All started work is joined
before returning or propagating failure, and worker readers close within their lease. Small, sparse,
oversized and writer-local views retain existing loading behavior. Cached handles bypass this work
on repeated in-process queries. The property can disable overlap for controlled latency and CPU
comparisons; a lower elapsed load time need not imply less total CPU work.

`ProjectionDirectoryLoadTest` compares descriptor bytes, physical order and independent encoded
oracles across every versioning strategy, cold historical reopen, reordered and sparse leaves. It
also checks actual input overlap, reader independence, corrupt links/descriptors, orphan and missing
leaves, parameter bounds and cleanup before failures return. Existing directory and fence tests
continue to cover the underlying formats and local-update sharing.

## Optional numeric bucket proofs

`ProjectionNumericProofs` stores a 64-row-group chunk of canonical numeric bounds, full-presence evidence, row count, BODY length, and BODY content hash. The initial builders derive this evidence from verified integral BODY segments. Chunks occupy a separate opaque slot region beyond sorted-leaf metadata; existing descriptors, per-column segment ids, and old-reader formats are unchanged.

`ProjectionColumnStore.numericBucketKeyColumn` may use these chunks only for its query-local grouping view. Signed offset arithmetic must not overflow, and the endpoint quotients must agree before applying a modulus. Missing, sparse, unsupported, or changed entries read their ordinary BODYs. A changed hash or row count invalidates an old entry without adding work to fine-grained column writes. Proof views never populate the ordinary column cache. The caller's revision-bound fetcher reads proofs, preserving historical isolation even when an unchanged build shares a cached column-store handle.

The read path caps proof scratch at 20 MiB and requests proof chunks only when candidate BODY bytes exceed their encoded proof bytes by a factor of four. Full-size presence masks and representative numeric arrays are reused per worker. `-Dsirix.projection.numericProofs=false` disables this optional read path; it does not change the stored format or disable ordinary column reads.

`ProjectionNumericProofsTest` verifies residual BODY fetch counts, reordered physical groups, missing/sparse/stale evidence, ordinary-read cache isolation, signed arithmetic, representative-capacity fallback, corruption, async storage epochs, rollback, and reopened history under both slot layouts and all versioning strategies. The v74/v75 campaigns retain source/class/native snapshots, historical-revision checks, and isolated before/after measurements. The final v75 JVM and native ClickBench aggregates improved slightly; earlier slower JVM runs and compilation diagnostics remain part of the evidence, so runtime variability must still be monitored.

The composite COUNT kernel also defers dense dictionary-ID materialization when all other key components are constant for a selected block. `PackedDictionaryIds.countSelected` streams verified 0/1/2/4-bit IDs into worker-local counters, preserves missing values and first selected row ordinals, and checks dictionary bounds. Each packed word is loaded once; full selections shift through consecutive IDs, while partial selections visit surviving bits. A block that needs the general grouping loop materializes its dense lane as before. `-Dsirix.projection.packedDictionaryCounts=false` selects the previous dense histogram path for controlled comparisons.

`PackedDictionaryCountTest` compares all supported widths, partial words, dense/sparse masks, missing cells, invalid IDs, and repeated accumulation against an independent row oracle. The broader composite-group tests retain conditional keys, transformations, exact identity/collision proofs, and winner ordering. The first alphabet-scan counter was rejected after a same-binary warm-time regression; the tested v75 checkpoint uses the measured streaming algorithm. An additional oracle case covers fully present, fully selected blocks through the full 1,024-row boundary.

## Runtime defaults for input borrowing

Borrowed overflow input and coalesced-buffer views default on for every runtime, including
ahead-of-time native-image executables and JVMs using the native LZ77 codec. Both modes are
supported and preserve the same ownership and checksum contracts. Two switches control them; only
the literal value `false` disables a path, and both are resolved once per reader:

- `sirix.io.borrowOverflowInput` (default `true`) decodes overflow pages straight from the read
  buffer when the byte pipeline is empty. `false` restores the owned temporary frame. It is also
  the default for the batch switch below, so one `false` restores owned input on both paths.
- `sirix.filechannel.borrowBatchInput` (default: the value of `sirix.io.borrowOverflowInput`)
  decodes coalesced batch members from views of the batch read buffer. When set, it wins:
  `-Dsirix.io.borrowOverflowInput=false -Dsirix.filechannel.borrowBatchInput=true` keeps batch
  borrowing with owned overflow input, and `-Dsirix.filechannel.borrowBatchInput=false` alone
  disables only batch borrowing.

The selection is independent of schema, query text, row count, and persisted format. Controlled
measurements found lower JVM allocation and better JVM aggregate query time with borrowing. An
earlier native hot-query suite over a small database slightly favored owned input; on a 100M-row
column scan the owned path's per-page frame-slot allocation, copy and release were the largest
single cost of the column fills, so native images now borrow by default as well.


## Local dictionary COUNT batches

Plain, untransformed local-dictionary COUNT grouping accumulates selected rows into reusable
primitive counters indexed by the leaf-local dictionary ID. A separate missing-value bucket keeps
its existing identity. The fold hashes each used dictionary entry once and adds its whole count to
the group table, preserving the earliest source ordinal, zero-hash side entry and partition discard
contract. Packed IDs can feed the counters without materializing a dense ID array.

This read-only specialization applies by key and aggregate semantics, independently of field names,
query text, or dataset. Regex keys, global keys and queries with other aggregates retain their
existing kernels. Counter scratch is bounded by the persisted leaf dictionary; no revisioned format,
fine-grained update unit, or transaction ownership changes. The comparison switch and its kernel
scope are listed in [Controls](#controls).

The v89 campaign preserves same-binary off/on trials and full-suite before/after trials separately.
Its aggregate gains are small, with individual query regressions still being investigated; this
specialization is not evidence that every workload improves. CPU, wall-time, allocation and JIT
profiles are separate from the ranked measurements.
