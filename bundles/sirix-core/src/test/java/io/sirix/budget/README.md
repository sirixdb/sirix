# Work-budget tests

A work-budget test runs one load or query and fails when the engine does materially **more work**
for it than it should: more leaves read, a slower route taken, more pages left pinned. It measures
work in the units the engine already counts, never in time.

They exist because a change in the amount of work is invisible to a suite that checks results. The
answer stays exact; it just comes from a slower route. Three such changes reached a 100M benchmark
before any test noticed: a projection load whose pre-commit spill was gated on the wrong writer
capability pinned every page until the off-heap arena was exhausted; a sorted view over an optional
aggregate field walked its key range twice before declining; and a native-image build setting cost
two queries about 150 ms each.

## Two layers: these tests are half the story

Performance regressions are guarded in two layers, and this is only the first.

1. **Work budgets (this package).** They run in the ordinary suites on every CI machine, are exact
   on any hardware, and say which path grew. They can only see a regression that changes the
   *amount of counted work*. A fixture kept here purely as a recorded measurement may carry
   `@Tag("heavy")`, which drops it from the cross-platform lanes only; the bound it guards must
   also be guarded by a lane-scale fixture that runs everywhere.
2. **A timed baseline harness** (working name `sirix-perf-baseline-harness`), run on one known
   machine under the benchmark campaign's measurement protocol, against recorded baselines:
   ClickBench's 43 queries, the 100M JSONBench numbers, and later the bitemporal benchmark. It is
   deliberately **not** part of these suites or of this repository's CI.

The second layer exists because a budget is blind to anything that makes the same work slower: a
slower call path, worse generated code, a native-image build setting, cache or allocator behaviour,
I/O latency. Do not read a green budget suite as "performance did not regress". It means the engine
did not start doing more work on the guarded paths, which is a narrower claim.

## Last week's regressions, and which budget catches each

| Regression | Would a budget have caught it? |
|---|---|
| The 100M projection load **died on `MEMORY_MAPPED`**: the pre-commit spill was gated on the writer's ability to *reclaim* an aborted tail instead of its ability to write ahead of the commit, so nothing spilled and every pinned page held its frame until the arena ran out (fixed in PR 1214) | **Yes.** `ProjectionLoadPinnedPageBudgetTest[MEMORY_MAPPED]`: with the old gate it spills 0 pages and peaks at 557 pinned pages, against 537 spilled and a peak of 62. |
| A **sorted view over an optional aggregate field walked its key range twice** before declining; a reviewer caught it by reading (fixed in PR 1216) | **Yes.** `ProjectionQueryWorkBudgetTest`, "a range holding a row without the aggregate declines the sorted view after one walk": with the double walk back it reads 3 data leaves, against 0. The same test fails on the tempting wrong fix, declining the whole view, because a clean range of that view must still be served. |
| **Q2 and Q3 lost about 150 ms each** on the 100M JSONBench after a CI repair moved two FFM downcall adapters from build-time to run-time initialization in native images | **No, and no work budget can.** The engine did exactly the same work; each native call went through a slower path. Only the timed layer, on a real native image, measures that. `NativeImageDowncallConfigTest` keeps the *remedy* (the opt-in build argument) from silently rotting, which is a different and smaller thing; see below. |

The remaining budgets guard paths those measurements rely on rather than a regression of that week:
the count-only group-by answered from the value-count summary (JSONBench Q1's route), the filtered
group-by on column slices (Q2 and Q3's), and the coalesced batch read, whose source records an
earlier regression of exactly this kind (an unsorted batch turned 9 MB of segments into 355 MB of
reads).

## Why there are no wall-clock assertions

Deliberately none, and please do not add one. A time threshold on a shared CI runner is flaky, so
it gets widened until it means nothing; and when it does fail it cannot say what changed. A work
counter reads the same on a laptop and on a loaded three-core runner, and a broken budget names the
path that grew. Timing belongs to the second layer above, on one known machine under a protocol.

For the same reason a budget test must not depend on anything a CI machine varies:

- **no timeouts as assertions**, and no sleeps;
- **no core-count dependence**: check how a path picks its parallelism before bounding it (the
  sorted-view summary lanes open one worker per 1 024 leaves of the range, so a ten-leaf fixture is
  serial everywhere);
- **no platform defaults**: name the storage backend (`BasicJsonDBStore` defaults to
  `MEMORY_MAPPED` on 64-bit Linux and macOS, `FILE_CHANNEL` on Windows);
- **no cache luck**: go cold first (`Databases.clearGlobalCaches()`, `ProjectionIndexCatalog.clearCache()`,
  `ProjectionIndexRegistry.clear()`). A warm buffer cache reads zero leaves whatever the route does.

If a figure is only stable on one platform, do not assert it. Capture it anyway: it shows up in the
failure table and tells the reader where the work went.

The declared CI selection inventory is
[`work_budget_inventory.json`](../../../../../../../../.github/scripts/work_budget_inventory.json).
The JVM query lane runs the documented commands with Gradle test dry-run enabled and compares
fresh, isolated JUnit reports with that inventory; Python tooling checks agreement with this table.

## What is here

| Test | Path | Fails when |
|---|---|---|
| `ShapeTableUnusedWorkBudgetTest` | commits of a resource without the row form ([FMT-271](../../../../../../../../spec/FMT-disk-format.md#fmt-271--cost-of-the-row-form-where-it-is-not-used)), each versioning type | a commit that adds no shape writes a shape-table page or names one in its revision root; a commit with a shape is the positive control |
| `RowFormWriterWorkBudgetTest` | loads, and transactions that change one record on each page, each versioning type ([FMT-265](../../../../../../../../spec/FMT-disk-format.md#fmt-265--choice-of-the-form-and-limits)) | a page is encoded in both forms to know which one it takes, beyond the one per size of page from which the writer learns; or the first change of a row page makes the slotted form of the page it read beside that of the page it writes |
| `RowUpdateWorkBudgetTest` | changes of 1, 40 and all of 600 stored records, 40 commits to one page, and random histories, each versioning type ([FMT-280](../../../../../../../../spec/FMT-disk-format.md#fmt-280--what-a-change-costs)) | a commit writes more bytes or more pages than with the slotted form, or a later reader lays more fragments together |
| `ResourceReplacementRetirementWorkBudgetTest` | JSON/XML publication and abandonment on file-channel and mapped storage | retired content retains cached roots, unique staging paths retain revision-index metadata, a failed-commit recovery owner survives retirement, or unrelated warm roots are evicted; positive controls warm actual pages and register recovery ownership |
| `sirix-mcp` `BoundedQueryResultWorkBudgetTest` | oversized stored arrays, singly and within sequences | output bounding materializes all array members or reads beyond a bounded prefix; item offsets must skip arrays without traversing them |
| `sirix-mcp` `BoundedDiffWorkBudgetTest` | initial and continuation diff pages over array updates | revision readers or path summaries are reopened per operation, readers leak, or array positions repeatedly walk the same prefix |
| `sirix-mcp` `BoundedSerializationAllocationBudgetTest` | bounded query pages | per-item serialization scratch is reallocated; the allocation allowance includes returned strings and has a per-row scratch positive control |
| `sirix-rest-api` `QueryRightsAllocationBudgetTest`, `QueryRightsZeroAllocationBudgetTest` | the right checks of one query: a read, a write through an open session, the first write of a session, and the objects made for a query ([REST-226](../../../../../../../../spec/REST-api.md#rest-226--a-querys-rights-are-decided-where-the-engine-writes)) | a query that only reads allocates for its rights, or a write asks the user again instead of the decision its session holds |
| `sirix-query` `ColumnarSerializationWorkBudgetTest` | columnar, computed primitive and mixed record output | execution-scoped rows or grouped records stop batching writer calls, or an unsupported suffix allocates and flushes per item; output parity and unbatched/per-item positive controls prevent vacuous bounds |
| `sirix-query` `ProjectionQueryWorkBudgetTest` | count-only group-by | it is no longer answered from the value-count summary the build maintained (three build paths), or the summary answers wrongly |
| | filtered group-by | it leaves the sliced route: whole-projection materialization (`eagerFallbacks`) or the generic pipeline |
| | grouped top-K, clean range | the sorted view stops serving it, or reads data leaves, or reads more summaries than the range has leaves |
| | grouped top-K, range holding a row without the aggregate | the view walks the range twice before declining, **or** declines ranges of the same view whose rows all carry a value |
| `sirix-query` `EmptyAttributeAxisWorkBudgetTest` | cold named-attribute queries | an empty attribute axis loads descendant name records, or a local-name miss loads namespace name/count records; matching queries verify that the counters observe dictionary reads |
| `sirix-query` `LetMaterializationWorkBudgetTest` | admitted let-bound FLWOR results, including SH1 Q3, and unadmitted prefix consumers | an admitted source scans more than once per binding evaluation; repeated compiled-query evaluations or outer tuples incorrectly reuse a prior result; unadmitted prefix consumers do more source work than the disabled-stage baseline |
| `sirix-query` `ProviderPurityWorkBudgetTest` | shared provider admission in guarded row predicates | each row reclassifies unrelated registered collections; registry classification work must remain zero during query evaluation, with 0 or 1,000 unrelated collections |
| `sirix-query` `CASLookupWorkBudgetTest` | runtime-revision CAS point lookups, standalone and inside an unindexed outer loop | the FLWOR source scans instead of taking 50 bounded point lookups, or repeats revision-by-instant resolution for identical publication timestamps (two resolutions become 50); the nested case fails in the same counters when an unresolved explicit instant loses its index route because the outer rewrite declines; every mutation retains the same numeric answer |
| `sirix-query` `CASMultiMatchWorkBudgetTest` | CAS row-source fallback in FLWOR and array filters | candidate navigation exceeds its bound before declining an unordered result or postings from an unrelated duplicate array, including with Dewey IDs enabled |
| `sirix-core` `MemberInsertWorkBudgetTest` | inserts into objects of 200 and 10,000 members | an insert reads the other members to find a repeated name where the answer is known, or reads the members of one object again for each insert |
| `sirix-query` `MemberInsertByQueryWorkBudgetTest` | `insert json` into an object of 200 members | a query that has looked a name up makes the store read the members again; the cursor insert is the control |
| `sirix-query` `IndexRouteWorkBudgetTest` | paths and filters answered from a CAS, PATH or NAME index, 1,000 records | a lookup moves the cursor more than once for each step it has to check, opens a second cursor, or opens a path summary per evaluation |
| `sirix-query` `MaskedColumnsOfArraysWorkBudgetTest` | columns of selected records of an index whose field holds an array in one record, cold ([QRY-208](../../../../../../../../spec/QRY-query-execution.md#qry-208--the-vectorized-route-decides-where-as-the-interpreter-does)) | a selection in which each record has a value reads the path summary, or one with an array is answered from the index |
| `sirix-query` `WhereConditionWorkBudgetTest` | conditions over texts, nulls and one value of another type, 8,000 records, cold ([QRY-208](../../../../../../../../spec/QRY-query-execution.md#qry-208--the-vectorized-route-decides-where-as-the-interpreter-does)) | a null keeps a page from being left out by its text summary, a value of another type costs more than its own page, or a condition is proven more than once for a revision |
| `sirix-query` `IndexedArrayPositionTest` | negative positions over interleaved PATH, CAS and NAME postings, and consecutive terminal accesses | an omitted containing-array length is resolved more than once per evaluation, stored counts invoke `ChildCounts`, or consecutive terminal `[-1]` accesses resolve counts |
| `sirix-query` `ValidTimeSliceWorkBudgetTest` | direct, folded bitemporal and plain-FLWOR valid-time slices | exact counts construct objects or read timestamp fields; first-item demand materializes more than one object; an empty stab enumerates interval/posting references or reads objects from unrelated inexact intervals; selective first/last matches expand unrelated postings; warmed exact half-open primitive-key requests read end-equal chunks or verification masks (fixture-scale CI, opt-in 100,000-row evidence fixtures) |
| `sirix-query` `XmlValidTimeScanAllocationBudgetTest` | `xn:valid-at` without an index, bounds in attributes and in child elements | looking at a record that does not match allocates more than the JSON scan does for the same record; both without DeweyIDs, whose copy on every cursor move is a cost of the cursor |
| `sirix-query` `XmlAbsentValidTimeBoundAllocationBudgetTest` | `xn:valid-at` and the two bound readers over records whose bound is absent, whose bound is empty and whose bound is read, as an attribute and as a child element | an open-ended record costs more per row than one whose bound is read, parsed and answered (the empty text is parsed, raises, or is built to find out that it is empty) |
| `sirix-query` `XmlValidTimeBoundReaderAllocationBudgetTest` | `sdb:valid-from` and `sdb:valid-to` per row, on a path of an earlier version and on a long configured path | a path that names no bound of an XML record costs more per row than no valid-time configuration at all (it is parsed, or raises, per row); a long configured path costs more per row than a short one over the same records |
| `sirix-query` `ValidTimeRunWorkBudgetTest` | half-open valid-time slices over multiple posting chunks | an exact slice stabs its intervals twice, emits unsorted/duplicate keys, or a repeated stab in a fresh read transaction reloads an index root page or decodes companion postings instead of reusing immutable masks; one match in each of 1,000 chunks retains dense candidate bitmaps or scans unoccupied words |
| `sirix-query` `IndexRoutedGroupWorkBudgetTest` | grouped aggregate over `jn:open-bitemporal`, and over an explicit timestamp `jn:open` feeding the public valid-time scan, served from the projection under the valid-time index's row mask | the routed grouping materialises an object (a cursor move or child-pointer read on the opener's document), stops being served, asks the store's implicit-revision resolver ([QRY-801](../../../../../../../../spec/QRY-query-execution.md#qry-801--one-resolver-answers-every-implicit-revision)) for either explicit source's bootstrap hint, reads a leaf that holds no admitted key (the row source stops pruning), maps the outer source twice for membership, refetches/decodes an all-kept membership column during grouping or repeated execution, loses bounded snapshot reuse for a dense selective membership-only column, or reloads sparse membership after an admission/fill refusal; empty-inner anti joins read no membership column even after a decline. Cold/repeated semi/anti checks also change inner values to guard cached source-mask ownership. The generic reference and sparse selective membership reads are positive controls (mechanism: `docs/INDEX_ROUTED_ROW_SOURCE.md`) |
| `sirix-query` `TemporalAggregateDictionaryWorkBudgetTest` | ordinary and correlated grouped points after deleting 255/4095 groups, repeated group churn and complete deletion; ordered integral count/min/max after one group-key change, with and without stored child counts, across all versioning types | dictionary admission visits more than current rows plus one, retries a declined primitive dictionary through object output, decodes declined heads, reads declined aggregate nodes, or walks history-sized pages; populated historical revisions remain exact and served |
| `sirix-query` `TemporalAggregateCatchUpWorkBudgetTest` | paused derived frontier with 20 changed rows beside 256/4096 source rows, at lag 0/1/8/16/17; folded lag 8/16/64 and a 64-publication history | complete tails stop serving, base reads exceed three chunks, raw summaries are reread across increasing historical points, folded fixture reads exceed seven chunks, repeated points reread tails, or source columns are loaded |
| `sirix-query` `TemporalAggregateSourceWorkBudgetTest` | ordinary and correlated indexed scans with absent, uncovered, covering and oversized aggregate dictionaries | admission and masked fallback evaluate or open a document reader twice per binding, node work grows with source population, or any empty-array comparison mode evaluates an invalid point; covering aggregates remain served |
| `sirix-core` `NameIndexRecheckWorkBudgetTest` | reader/writer exact NAME lookups and include/exclude scans at and past the stored-key bound | complete names read records for a re-check, or marked buckets exceed one read per candidate; shared long-name buckets provide the nonzero control required by FMT-305 |
| `sirix-core` `NameIndexRecheckAllocationBudgetTest` | exact, include and exclude re-checks over 4096 rejected candidates | matching allocates a name object per candidate instead of fixed read workspace; the 1024-byte bound per read excludes record/dictionary materialization through a non-allocating boundary fixture, with an escaping name-object control; expanded-name equality and missing-record behavior are checked separately in the same clean allocation fork |
| `sirix-core` `TextEncodingAllocationBudgetTest` | encoding ASCII, Latin, CJK and emoji texts of 2 to 1,000 chars, with and without `?` | the refusal of half a surrogate pair allocates anything on top of the encoded bytes (TXN-921) |
| `sirix-core` `ValidTimeTimestampAllocationBudgetTest` | canonical UTC strings with no fraction or 1–9 fractional digits | warmed production parsing allocates any byte in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets), or primitive writer mapping allocates more than its retained interval; JDK parsing and the escaping interval are the relative witnesses |
| `sirix-core` `ParentPageBytesBudgetTest` | every stored indirect and HOT indirect page of twelve commit series: small and wide trees, two versioning types, restore windows 3, 8 and 32 | the reference block of a parent is not the block of its children, exceeds the bound of [FMT-230](../../../../../../../../spec/FMT-disk-format.md#fmt-230--size-of-a-stored-reference-block), or exceeds the fixed-width form |
| `sirix-core` `ReferenceBlockWriteAllocationBudgetTest` | writing the reference block of a full and a bitmap body | the writer allocates any byte in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets) |
| `sirix-core` `ValidTimeSplitAllocationBudgetTest` | records with canonical, offset and open bounds against one portion ([VTP-502](../../../../../../../../spec/VTP-valid-time-split.md#vtp-502--bounded-work)) | reading a record's bounds or planning its split allocates any byte in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets) |
| `sirix-query` `RegionPredicatedAggregateWorkBudgetTest` (planned, QRY step 3) | admin-sum query and nested membership count over 20,000 Lemire-shaped records, cold, 1 and 4 threads ([QRY-501](../../../../../../../../spec/QRY-query-execution.md#qry-501--work-budget)) | a page is declined or the query refused, full record-page reads exceed the seam records handed to the record path or seam handovers exceed two per served page, or pages without the anchor field read columns beyond the name key; the route-off positive control and the one-decimal-page negative control keep the bounds from being vacuous |
| `sirix-query` `RegionPredicatedAggregateAllocationBudgetTest` (planned, QRY step 3) | the same queries warm over P and 4P pages, in a clean JVM with escape analysis and the Graal JIT off ([QRY-502](../../../../../../../../spec/QRY-query-execution.md#qry-502--allocation-budget)) | a warm query's allocation grows with pages or records: `A(4P) - A(P)` above 4 KiB |
| `sirix-query` `GroupTableAllocationBudgetTest` | the group table of a grouping by text, 3,000 to 200,000 groups ([QRY-206](../../../../../../../../spec/QRY-query-execution.md#qry-206--a-grouping-answers-for-any-number-of-groups)) | counting a text that has a group allocates in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets), or a grouping allocates more than its texts and its tables of twelve bytes per slot |
| `sirix-query` `StoredDateTimeAllocationBudgetTest` | SH1 fixed UTC bytes and repeated stored field casts | the fixed parser or the field memo allocates in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets); the executable general-parser allocation witness remains positive |
| `sirix-query` `RootArrayGateAllocationBudgetTest` | repeated admission checks of [TXN-914](../../../../../../../../spec/TXN-transactions-durability.md#txn-914--json-array-projection-membership-and-maintenance), on a committed revision and on a live writer | any byte in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets) for a refused array-valued comparison or a repeated writer-root check; a scalar comparison allocates more than a predicate without a field |
| `sirix-query` `RootArrayGateWorkBudgetTest` | first and repeated source/field shape questions, including committed array and non-array roots, writer mutation states, distinct named sources and absent fields | a repeated root or field-scope question opens a transaction or moves a cursor; a writer change does not cause a fresh root check; the first compared-field batch opens more than one transaction or looks up an absent field name; a valid compound predicate creates an index failure (JVM exception events, with an intentionally invalid access as the positive control) |
| `sirix-query` `ProjectionLoadPinnedPageBudgetTest` | projection bulk load, `FILE_CHANNEL` and `MEMORY_MAPPED` | the pre-commit spill drains nothing, or the intent log's pinned region grows with the load |
| `sirix-query` `BitemporalLoaderBudgetTest` | SH1 benchmark-harness loader: the streaming one-record input window and the load-owned native interval slabs (harness state, not engine work; the [kit README](../../../../../../../../bundles/sirix-query/bench/bitemporal/README.md) owns the loader contract) | parser or interval-cycle allocation violates [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets), native state stops being proportional to live intervals, slab-backed intervals diverge from an independent per-day model across a slab boundary, or missing/duplicate/out-of-order/truncated input is accepted; a closed or budget-exhausted store must refuse its relations |
| `sirix-core` `TemporalAggregateCatalogueWorkBudgetTest` | load, copy and publish an unused aggregate catalogue | aggregate lane decoding happens before a consumer requests it, or concurrent first use decodes more than once; snapshot isolation and semantic validation are checked separately |
| `sirix-core` `SparseRevisionIndexWorkBudgetTest` | cold and warm dense revision-index loading with 16/4096 mostly pruned slots | the production FILE_CHANNEL decoder issues more than one metadata read or reads more than one history pass; warm index loading rereads any records |
| `sirix-core` `FormatDiscoveryWorkBudgetTest` | format discovery during cold normal opens on FILE_CHANNEL and MEMORY_MAPPED | discovery exceeds the byte, record or envelope bounds owned by the [CONV-301 inventory](../../../../../../../../spec/CONV-conventions.md#official-budget-inventory-conv-301); repeated real discovery is the excess-work positive control; direct complete-window validation also permits one directory read, with two validations as its positive control |
| `sirix-core` `ChangeLogWorkBudgetTest` | 20 projected row changes beside 256/4096 rows, all versioning types | slab bytes or slots grow with untouched rows; first old cells or represented base revisions disappear across page flushes, explicit barriers, cold reopening or revert; unchanged writer reads rebuild, encode or replay an already-applied batch |
| `sirix-core` `RefusedOverflowLeafTableTest` | eight unused writer tables, then an actual overflow refusal | unused tables allocate 8 KiB or more; the positive witness fails to allocate the real 1 MiB backing array; concurrent first refusals lose an identity |
| `sirix-core` `HotWriterLeafRetentionAllocationBudgetTest` | HOT puts that extend a leaf beside a committed neighbour and beside a logged one; puts of a posting and of an opaque value a stored leaf already holds | reading the committed neighbour allocates, or an ordinary put takes a guard on a leaf of the page cache instead of validating the unheld read; a put that changes nothing costs more on a stored leaf than on a logged one, or more than one smallest object (TXN-313) |
| `sirix-core` `XmlLoadAllocationBudgetTest` | XML loads of 2,000 and 8,000 elements with a six-character text each: without white space, with it at both ends, of nothing else, and none; with and without the option that leaves out text of white space only; measured without a top-tier compiler | a text is copied between the parser and its record, white space makes a load dearer, the option copies a text it keeps or leaves something behind for one it drops, or an element without a text costs more than 672 bytes (JAPI-318) |
| `sirix-core` `XmlReaderAllocationBudgetTest` | reads documents without a document type definition of 0, 1,000 and 3,000 elements, as characters and as bytes, through `XmlShredder` and through the parser of the JDK that ignores definitions; counts the bytes taken from the source for a document with and without a definition | one more element allocates other than with the plain parser, an empty document allocates more, a document without a definition is read ahead or twice, or the second reading goes past the definition (JAPI-320) |
| `sirix-query` `XmlDocumentParserAllocationBudgetTest` | reports documents without a document type definition of 0, 1,000 and 3,000 elements with two attributes and a text through the parser of the store functions | an element allocates more than 288 bytes for its events or a document more than 20,000 (JAPI-320) |
| `sirix-core` `HOTSubInsertAllocationTest` | 16 puts of keys whose place in a node is taken, so that they go into a leaf below it; measured without a top-tier compiler | the writer makes a leaf page, a route with its path arrays, an exception or copies of the children's keys to find that out: more than 1 KiB for a put |
| `sirix-core` `LongPostingListAllocationBudgetTest` | the test for one key, the read of all keys and the fold of changes of a long posting list, as gaps and as a bitmap | one of them allocates any byte in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets) |
| `sirix-core` `HOTStoredRouteWorkTest` | the first put of a transaction into a stored PATH trie with two levels of nodes, at a present and at an absent key; a new posting for a present key under every versioning type; puts of present and absent keys into a stored and into an owned PATH, NAME and aggregate leaf | copying a node of the route asks its other children for their page, a put searches its leaf a second time to change it, or the merged posting list is written on the stored leaf as well as on the copy (TXN-313) |
| `sirix-core` `HOTFragmentMergeWorkTest` | a 400-entry PATH, NAME, CAS and projection leaf rebuilt from a full fragment and a 40-entry newer one | an entry of the older fragment is searched for a second time to insert it: more suffixes are read than one binary search per entry takes |
| `sirix-core` `CommitTimestampProbeAllocationBudgetTest` | instant to epoch-microsecond conversion, the per-commit and per-open-by-time probe | the conversion allocates in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets); the reverse conversion is the domain control that keeps the zero bound from being vacuous |
| `sirix-core` `WriterStateAllocationBudgetTest` | the transaction log and the hash maintenance that every commit makes anew | a new one brings a buffer that only a subtree or a parked index leaf needs, or any other state beyond 7,120 and 1,904 bytes |
| `sirix-core` `XmlHashFoldAllocationBudgetTest` | ROLLING import and removal over writable records, including the surviving neighbour's left link, one element close, one text and both ancestor walks | any measured byte after warmup in the no-top-tier fork, or any failure to restore the parent hash. Parsing, node creation and initial stack growth are outside the measured region |
| `sirix-core` `OwnHashAllocationBudgetTest` | the own hash of an XML element, text, comment and processing instruction bound to its page, bound again before every computation as the engine's reusable record is | computing an own hash allocates in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets): the hash buffer asks its segment for the backing array, which allocates an `Optional` per hash, or a leaf copies its stored value to the heap before hashing it (24 bytes and more per leaf hash); a text stored compressed, which must be decompressed, is the domain control that keeps the zero bound from being vacuous |
| `sirix-core` `ImportAllocationBudgetTest` | a list of 800 and 1,600 entries imported over an equal one, XML and JSON, in a clean JVM without a top-tier compiler ([JAPI-309](../../../../../../../../spec/JAPI-java-api.md#japi-309--an-import-keeps-the-identity-of-what-did-not-change) clause 5) | the matching or the script makes an object for each node or pair: more than 1,024 bytes for a node, the read values included (about 600 measured, about 6,800 before the matching was replaced) |
| `sirix-core` `ImportWorkBudgetTest` | equal lists, one entry inserted, changed, moved or removed, shuffled lists of 10 and 200 entries, and lists in which every text changed, XML and JSON ([JAPI-309](../../../../../../../../spec/JAPI-java-api.md#japi-309--an-import-keeps-the-identity-of-what-did-not-change) clauses 4 and 5) | the script holds more than one operation for one change or moves an entry that could stay, or the number of values read grows faster than the document |
| `sirix-core` `RuntimeRequirementsAllocationBudgetTest` | the JVM option check that creating and opening a database make, after the first call of the process | the check allocates in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets): it looks the module up again or builds its message although nothing is missing |
| `sirix-core` `ValueKindsAllocationBudgetTest` | the kinds of all values of a full page, read from its encoded body and asked for one name ([QRY-208](../../../../../../../../spec/QRY-query-execution.md#qry-208--the-vectorized-route-decides-where-as-the-interpreter-does)) | reading or asking allocates in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets) |
| `sirix-core` `InlineSlotCopyAllocationBudgetTest` | inline slot reconstruction and empty overflow-reference lookups | empty-map operations allocate boxed keys in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets), or copying an inline slot fails to retire its stale overflow reference while preserving unrelated references |
| `sirix-core` `ReadableRecordAllocationBudgetTest` | a move to each of 1,500 stored records, and the value of 60,000 characters on an overflow page ([FMT-248](../../../../../../../../spec/FMT-disk-format.md#fmt-248--a-page-that-cannot-be-read)) | a read that succeeds pays for the name of a page that cannot be read: more than one byte per move, so any object, or 120,296 per value, without a top compilation tier |
| `sirix-core` `HeldRecordPagesAllocationBudgetTest` | the choice of the record pages a flush holds back, over 48 pages of which 16 may be held ([TXN-314](../../../../../../../../spec/TXN-transactions-durability.md#txn-314--what-a-flush-writes-before-the-commit)) | the choice, the note that a page changed or was written before, or the visit of the pages to write allocates in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets), or a choice holds more or fewer than 16 of the 48 |
| `sirix-core` `NameReleaseAllocationBudgetTest` | a rename, and an insertion with its removal, in a JSON and in an XML resource with a path summary ([TXN-911](../../../../../../../../spec/TXN-transactions-durability.md)) | giving a name up after the path summary allocates more than giving it up before did: 588 and 1,776 bytes per operation for JSON, 612 and 2,176 for XML, without a top compilation tier |
| `sirix-core` `DerivedMaintainerWorkBudgetTest` | 20-row publication beside 256/4096 rows with the daemon deterministically paused | source writes any aggregate slots; derived replay rereads slab chunks or untouched groups, opens projection row groups, folds old parts during catch-up, or writes document pages/catalogue files |
| `sirix-core` `TemporalAggregateRootResolutionWorkBudgetTest` | 12 lookups and one listing of three group heads in a committed revision on `FILE_CHANNEL`; three reads through a reader over a write transaction | a reader of a committed revision walks from the revision root to the root of its aggregate tree again for every lookup and listing (13 resolutions against 1), which a point read pays twice or more; a reader over a write transaction remembers the root (1 resolution against 3), although the transaction replaces the pages on that way |
| `sirix-core` `TemporalAggregatePublicationWorkBudgetTest` | a store of 1,500 records with two aggregates on `FILE_CHANNEL`, the daemon paused; one record replaced and published 2,020 times, each publication with a writer of its own; pages read from the store by 20 publications after 200, 800 and 2,000 others | a publication reads more than 10 pages above what one after 200 others reads (43, 47 and 50 against 43, 62 and 58; with leaves of two chunks, which the trees had before FMT-604 gave them five, 51, 51 and 65 against 58, 94 and 166): the checks of an insert which makes a node read every child of every node of the route again, or the heights of the nodes it makes are taken from the pages of all their siblings ([FMT-311](../../../../../../../../spec/FMT-disk-format.md#fmt-311--what-a-hot-insert-checks-before-its-pages-enter-the-transaction-log)) |
| `sirix-core` `HOTInsertComparisonAllocationBudgetTest` | an insert which splits a leaf below a node of twelve stored leaves; the comparison of what it made with the part it replaces ([FMT-311](../../../../../../../../spec/FMT-disk-format.md#fmt-311--what-a-hot-insert-checks-before-its-pages-enter-the-transaction-log) clause 6), run 500 and 1,000 times at the seam before the pages enter the log | the comparison allocates any byte in any window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets) |
| `sirix-core` `TemporalAggregateMaintenanceWorkBudgetTest` | explicit internal aggregate-kernel mode: 20-row publication, 528 one-row publications/barriers beside 256/4096 rows, and 4096 publications through the large fixture's checkpoint cascade | first-delta chunk/page work exceeds changed-record bounds or opens a reader; cumulative tier-fold chunk/endpoint/node work exceeds changed-record bounds; tiers carry or checkpoints cascade more than once per boundary; historical summaries change; the leaf cache is walked for leaves that the publications made themselves (MEM-205) |
| `sirix-core` `OverflowPayloadDecodeWorkBudgetTest` | reads of compressed overflow payloads (projection segments, long records) on the ordinary and projection routes: a zero run, a repeated-byte run, an LZ77 match and the page writer's own output | a payload within the reader's 65,472-byte decode landing has its stored tokens scanned before the bounded decode that already verifies them (16 scans over 16 reads against 0, the double walk that cost the short cold reads 2 to 11 % in the 2026-12-02 native gate); a payload one byte beyond the landing is the positive control and must be scanned once per read ([FMT-216](../../../../../../../../spec/FMT-disk-format.md#fmt-216--projection-overflow-envelope-and-codecs)) |
| `sirix-core` `BatchedSegmentReadWorkBudgetTest` | batched page read (column fill) | the batch stops coalescing, is not sorted by file offset, or covers a region more than once |
| `sirix-core` `BloomOpenChunkFetchWorkBudgetTest` | Bloom prune, open chunk of referenced tails | the open chunk's tails are paginated by the sealed-block fetch window again, costing one read transaction per window instead of one for the whole chunk |
| `sirix-core` `JsonDiffArrayPositionWorkBudgetTest` | update-diff sidecar, array positions (on the default commit path) | an element's index is resolved by its own walk over the array prefix, a head insert touches an untouched suffix, **or** streaming append commits rewalk previously committed prefixes instead of consuming transient ingest positions (measurement: `docs/UPDATE_DIFF_INGEST_POSITIONS.md`) |
| `sirix-core` `JsonHashingWorkBudgetTest` | ROLLING hash/count maintenance after a skipped-root append, and a move of a scalar in all eight array-element and object-member shapes | hash repair walks the unchanged array prefix or omits an inserted root's contribution; 16/4096-element prefixes measured 12 record reads (bound 40), no pre-existing child and zero inserted-leaf writes, and a moved scalar requires no leaf preparation, with every stored hash checked against the canonical recomputation |
| `sirix-core` `JsonStructuralHashingWorkBudgetTest` | cold boundary moves in both directions and exclusive array/object renames, 16/4096 unchanged descendants, all versioning types | hashing captures or prepares unchanged descendants, writes their document pages or grows scratch state; untouched records and canonical hashes must survive the mutation and cold reopening |
| `sirix-core` `XmlHashRefreshWorkBudgetTest` | ROLLING subtree and leaf moves to first child and either sibling position, moves whose two parents lie at different depths below their common ancestor in both directions, moves in which one parent is that common ancestor itself in both directions, the rename of an element below four ancestors, short and overflow value updates/removals, insert, remove and a multi-root import at depth 32, moves, inserts and imports below a parent in its page or outside it, the rename of a record outside its page | the hash carry for an insert, removal or import prepares the parent, root element or document other than once each (TXN-909 clause 6), or a move reads other than its 3 document records through the hashing's writer and the transaction's own (one read of the moved record at the entry and one parent lookup per index notification of the value in the moved subtree), because its hash maintenance reads a record instead of preparing it: every record it needs is rewritten by the move, and a read creates a record view where the write path binds the engine's reusable record (the count is the same for every position, for a moved element and a moved comment, and with 6 containers above the common ancestor of the old and the new parent; [TXN-910](../../../../../../../../spec/TXN-transactions-durability.md#txn-910--hash-maintenance-of-moves-and-renames) clauses 5 and 6); the source parent is prepared other than twice, once to capture its own hash and once to replace it; unequal path lengths make the common ancestor take other than its 2 preparations (the capture's path walk and the finish), the three records above it other than one carry walk each plus the capture's overshoot of 1 and 2 records (4 and 5, with 2 the most any single one takes), or the four path records other than 8, or make the hash maintenance read a record above the ancestor, or make the move compute other than its 14 own hashes: one before and one after for the moved record, the two parents and the two records that get a new left sibling, and two for each record between a parent and the ancestor, none for the ancestor, the overshoot or any record above; a move whose new or former parent is that common ancestor prepares it a third time, or a record above it a third time; a rename prepares an ancestor of the renamed element a second time, reads one, or computes more than the one own hash of the renamed element (clause 7); a leaf is prepared more than once or persisted for hash maintenance; the hash maintenance stores a parent again that no change moved out of its page, or a rename stores a record outside its page other than once ([TXN-912](../../../../../../../../spec/TXN-transactions-durability.md#txn-912--a-write-takes-effect-or-is-refused)); exact positions, counts and restored ancestor hashes remain correct |
| `sirix-core` `DescendantCountWorkBudgetTest` | counted-leaf insert/remove at depths 2, 4 and 8 below 50 siblings per level, subtree removal of 10 and 1,000 records, moves, an XML text merge after a move, and count-neutral operations, counts on with `hashKind` NONE, cold ([TXN-907](../../../../../../../../spec/TXN-transactions-durability.md#txn-907--count-maintenance-work-and-allocation-budgets) clauses 1 to 3) | a leaf at depth *d* makes other than *d* count modifications or reads more than *d* + *c* records (*c* recorded by the first measurement), a removal's count work grows with the subtree, a move modifies a common ancestor without a net change, a count-neutral operation modifies a count, or a resource without counts modifies one; the depth-*d* insert's *d* modifications are the positive control |
| `sirix-core` `AsyncFlushImportCountWorkBudgetTest` | JSON and XML imports of 5,000 and 20,000 objects in the stores' default import mode (a storage epoch every 512 records, written out in the background), counts on with `hashKind` NONE, cold ([TXN-907](../../../../../../../../spec/TXN-transactions-durability.md#txn-907--count-maintenance-work-and-allocation-budgets)) | count maintenance reads an imported record back from a page the writer has already written out (zero is the bound: an epoch's counts are stored while its records are in the intent log; left to the end of the import, 8,704 and 38,912 records were read back); 512 records read back from an early page by the same writer are the positive control |
| `sirix-core` `NodeHistoryReadWorkBudgetTest` | cold and warm node-history reads of 64 members, and cold future, past and all-time axes, in a resource without a revert; the same reads after one revert as control ([VER-207](../../../../../../../../spec/VER-versioning-bitemporal.md#ver-207--node-history-across-reverts), [VER-208](../../../../../../../../spec/VER-versioning-bitemporal.md#ver-208--temporal-axes-across-reverts)) | the handling of reverts leaks onto a history without one: a history read loads a page beyond the stored lookup, or an axis reads pages beyond the revisions up to the first without the node |
| `sirix-core` `ShapeTableUnusedWorkBudgetTest` | commits of a resource whose pages name no shape, under each versioning type; one commit that adds a shape as control | such a resource stores a page of the shape table or a slot for it in a revision root, or a commit without a new shape writes a page of the table |
| `sirix-core` `ShapeTableAllocationBudgetTest` (package `page.row`) | 20,000 reads of a loaded shape table through a storage-engine reader, and 20,000 lookups of the five shapes of a page, without a top compilation tier | either allocates a byte |
| `sirix-core` `TimestampTextAllocationTest` (package `page.row`) | 40,000 times as text read and written back, in the five forms and one that is no time | either direction allocates a byte |
| `sirix-core` `NodeHistoryReadAllocationBudgetTest` | 12,800 warm node-history reads in a resource without a revert against as many reads of the stored record, without a top compilation tier; the same reads after one revert as control | a history read without a revert copies the stored array or creates an object per lookup; the bound is a difference of less than one minimal object per lookup, not a total |
| `sirix-core` `NodeHistoryFirstPageWorkBudgetTest` | lookups in the first page of the node-history index in each of twelve revisions, under every versioning strategy ([FMT-241](../../../../../../../../spec/FMT-disk-format.md#fmt-241--node-history-page), [FMT-243](../../../../../../../../spec/FMT-disk-format.md#fmt-243--node-history-is-read-in-place)) | a lookup reads more pages than it read when the index had slotted pages, for example because the first page says nothing of the document root and so never counts as complete |
| `sirix-core` `NodeHistoryJoinWorkBudgetTest` | the lists that the writer of a node-history page decodes to find those that it can join ([FMT-244](../../../../../../../../spec/FMT-disk-format.md#fmt-244--joined-lists-of-a-node-history-page)) | a page without alike lists has more than five of them decoded, a commit decodes lists that did not change, or a changed list is compared with more than two common lists |
| `sirix-core` `ValuePageWorkBudgetTest` | the pages of names and of values that commits with new names, new values, both and neither write and read, and those that the first and the next read of a text, a name and a value read, in JSON resources without either dictionary, with symbol tables and with a projection ([FMT-277](../../../../../../../../spec/FMT-disk-format.md#fmt-277--cost-of-the-value-page)) | a commit writes a page of names or of values that it did not change, a resource without such a dictionary has a value page, the page is read twice or its reference takes more than 18 bytes |
| `sirix-core` `RootPagesReadTogetherWorkBudgetTest` | cold reads of the path summary page, the name page, the value page and the first pages of the path summary and its names, where one commit wrote them next to each other, where they lie apart and where one is damaged ([FMT-277](../../../../../../../../spec/FMT-disk-format.md#fmt-277--cost-of-the-value-page)) | pages that lie together take a read each, a page that lies elsewhere or belongs to the other group is read with them, or a damaged page is reported by a read that does not need it |
| `sirix-core` `TemporalAggregateGroupScanWorkBudgetTest` | cold and warm scans of all groups with their parts over about 300 leaves, under each versioning type ([FMT-605](../../../../../../../../spec/FMT-disk-format.md#fmt-605--answers-and-read-work-of-the-aggregate-structure)); the same scan with refused common reads as control | a scan reads leaf by leaf, more than an eighth of the reads of the control, or a scan with everything in memory asks for pages |
| `sirix-core` `TemporalAggregateGroupWindowWorkBudgetTest` | the common reads of a cold scan of all groups, by the pages they name and the groups given out before them ([FMT-605](../../../../../../../../spec/FMT-disk-format.md#fmt-605--answers-and-read-work-of-the-aggregate-structure)) | a request holds more than 1,024 groups or a group behind 4,096 parts, a second page is read alone, the tree is gone down ahead while no page is missing, or the leaves of the heads do not come as 2, 4, 8, 16 |
| `sirix-core` `TemporalAggregatePointWorkBudgetTest` | point reads over fixed aggregate parts, many small groups over whole days and few large ones over times of day ([FMT-605](../../../../../../../../spec/FMT-disk-format.md#fmt-605--answers-and-read-work-of-the-aggregate-structure)) | the reads take more chunks, allocate more bytes or the parts store more bytes than in the replaced eight-byte form, or an answer differs |
| `sirix-core` `ValidTimeScanWorkTest` | a scan over 300 stored valid-time slots, in key words that are compared ([FMT-236](../../../../../../../../spec/FMT-disk-format.md#fmt-236--hot-leaves-are-read-as-stored)) | a slot is compared more than once, or the first slot of a group is compared with the key that was copied from it |
| `sirix-core` `ImportPageRewriteWorkBudgetTest` | JSON and XML imports of 10,000 and 40,000 objects in storage epochs, with the automatic commit of the stores, against the same import without an epoch ([TXN-701](../../../../../../../../spec/TXN-transactions-durability.md#txn-701--async-flush-semantics)) | the epochs write more than 8 record pages beyond those the content makes, because an epoch wrote a page that the import changed again ([TXN-314](../../../../../../../../spec/TXN-transactions-durability.md#txn-314--what-a-flush-writes-before-the-commit); without that rule 130 were written for 82 pages of JSON and 73 for 45 pages of XML); the undivided import is the positive control of the counter |
| `sirix-core` `StreamingImportReReadBudgetTest` (planned, descendant-count step 3) | imports of N and 4N objects (and skipped-root forests) writing at least eight small storage-epoch bounds at a depth-3 anchor, JSON and XML, NONE and ROLLING, cold ([TXN-907](../../../../../../../../spec/TXN-transactions-durability.md#txn-907--count-maintenance-work-and-allocation-budgets) clause 4) | the import loads pages beyond the affected chain and its two boundary records, page loads grow with the import, a fitting import re-reads a written page or warns; reading the content back is the positive control, and a tiny pin reservation must count every re-read in one WARN summary while staying exact |
| `sirix-core` `DescendantCountAllocationBudgetTest` (its import case planned, descendant-count step 3) | warmed insert/remove pairs at depth 8 with counts on and off, and imports of N and 4N records under each setting, in the clean JVM of `:sirix-core:descendantCountAllocationTest` with escape analysis and the Graal JIT off ([TXN-907](../../../../../../../../spec/TXN-transactions-durability.md#txn-907--count-maintenance-work-and-allocation-budgets) clause 5) | count maintenance allocates per operation, an import's count or hash bookkeeping grows with its record count beyond the tolerance recorded by the first measurement, or its pinned-region slots and forwarding entries grow with it |
| `sirix-core` `HOTHistoricalBlobReadWorkBudgetTest` | warm first/last blob lookups at revision 65 of 130, all four versioning types (also revisions 1 and 130) | native eight-byte key probes read suffixes a byte at a time, or inline blobs probe the overflow-reference map; a referenced blob also proves that provenance still resolves |
| `sirix-core` `HOTBoundSeekReadAheadWorkBudgetTest` | warm `lowerBound` seeks and the first real advance from the same position, on a committed 1,500-key trie with 2,040-byte values, reopened cold on `FILE_CHANNEL`; and both bounds of every probe of six hand-built tries whose last two children are durable and unresident, plus a family of 64 more — one right spine per six-bit mask, probed over every key byte up to the successor's at three logical lengths | a bound placed over the subtree before the routed leaf schedules the range cursor's sibling read-ahead window on its way back to the routed child: one advisory batch per seek for pages the seek never reads, against none for the repaired seek. Counted where the engine hands the batch over (`prefetchPageSpans`), through a recording reader that also advertises the span capability, so the bound is exact on every machine and backend. Positive controls on the other side of the same rule: the scan's own advance must hand over exactly one batch, and that batch must not name the leaf the step itself delivers; and a seek that continues the walk its probe was already on must still hand over that walk's window — out of a spent subtree the probe belongs to, at the bit where that turns over, with no level popped at all (a probe equal to the routed minimum under zero padding, read with and without a stale serialization tail), and over two popped levels of which only the upper one discriminates at or above the differing bit, reached both straight up and across the spent sibling subtree beside the routed leaf, which the same walk steps through on its way to the successor. A probe the ancestors' bits alone routed there, one differing inside the minimum's own length, one whose logical length makes the tail significant, and one that crosses a spent sibling with only a more significant level popped must each hand over nothing (the pre-repair trie's hints, restored exactly where it had them). The 64-shape family then holds every geometry between those named cases: each of its 26,496 probes is answered by a `TreeSet`, and each of the 14,016 answered by the successor is held to the window a model of §4.4.2 — the route from the mask's own bits, the probe against the routed minimum under zero padding, and the rule applied to the popped spine levels — derives inside the test, never a table of recorded windows, together with the advance that follows it, so exactly one of the two hands over a batch. Measured on 2026-12-25 against the reader before the resumed ascent carried the walk's differing bit: 2,100 of those windows dropped across 42 of the 64 shapes, with no bound answer affected |
| `sirix-core` `HOTBoundSeekAllocationBudgetTest` | the same warm `lowerBound` gap probes, each against a control absent strictly inside the gap's own routed leaf, measured in thread-allocated bytes in the clean `dictionaryReadViewAllocationTest` fork | a gap probe allocates more than a bound the same routed leaf decides alone: 24 bytes per call in both arms of both pairs, against 136 more with the sibling window scheduled. The control must route to that very leaf (reference identity asserted), or the pair compares two routes rather than two end positions — see the vector-state note below. A batch counter cannot see an object allocated with no hint at all, so this runs as the byte half of the pair above. It needs the fork: an inline Mockito mock of `PageReference` in a sibling suite adds two lookup keys per `getPage` in the shared core JVM (96 bytes on the gap arm, 48 on the control), and the control's own positive figure keeps the equality from being vacuous |
| `sirix-core` `HOTLookupShapeWorkBudgetTest` | point lookups after cold reopen of ascending/descending 4,096-key CAS indexes, FULL and DIFFERENTIAL | a lost outer spine or skipped commit normalization adds indirect routing steps; a stored leaf that lost the bound of its memory reads every word with a check of each byte; a walk that compares the entry its seek found with the sought key again reads two words outside the search instead of one; see the test's mutation evidence |
| `sirix-core` `PostingDeltaWorkBudgetTest` | hot VALIDTIME posting updates | delta writes and folds depart from one bounded sequence, or duplicate operations write slots; exact counters and postings are checked across all four versioning types |
| `sirix-core` `HOTPostingFragmentMergeWorkBudgetTest` | CAS/VALIDTIME reconstruction with 500 older delta slots, all four versioning types | filling absent physical keys repeats their search; stored bytes and newer tombstones must survive unchanged |
| `sirix-core` `JsonIdentityReplayWorkBudgetTest` | identity import: append/no-op/deep/sparse epochs, all four versioning types | replay walks unchanged prefixes or numeric key gaps, restages unchanged identities, repeats shared ancestor proofs, reads presentation sidecars, or stops pruning identical durable regions; capture includes cursor/storage calls and commit-time path-cache initialization |
| `sirix-core` `HistoryTransferWorkBudgetTest` | export and import of a history (FMT-701 to FMT-703): a load, then one changed number per revision, all four versioning types | a later revision reads the document again instead of the record pages it changed, an export grows by copies instead of changes, an import stages records a revision did not change, or a load keeps its pages until commit instead of writing them out; the first revision's reads are the positive control |
| `sirix-core` `JsonValidTimeIdentityWorkBudgetTest` | valid-time identity import beside 16/4096 unrelated direct fields, all four versioning types | nested/scalar edits, non-bound insertion/removal or existing non-bound field moves in either direction rescan unchanged bounds; cold interval hits, exactness and membership remain correct, with a real bound update proving the scan counter is live |
| `sirix-core` `ProjectionIdentityImportWorkBudgetTest` | indexed identity import: append/prepend, removal and both directions of same-parent empty-neighbor moves beside 16/4096 retained rows, all four versioning types; moves also cover both Dewey modes and mixed insert/delete/move epochs | boundary changes queue retained row edits, allocate row labels or walk the unchanged row subtree; cold payloads, sorted memberships, labels and key/numeric segment offsets must stay stable; later population of the moved neighbor, indexed reorder and reparenting provide positive controls |
| | independently varied 16/4096 unlabelled siblings and 16/4096 indexed rows, both directions and Dewey modes | classification walks an unchanged sibling run or probes its order slots; changed boundaries must bound record and slot work without retained-row edits |
| `sirix-core` `ProjectionIndexChangeListenerWorkBudgetTest` | insert an empty named array at the declared record-set path beneath three object members, with an existing empty projection | the array notification reads any ancestor records after confirming its own stored path, or skips the one record read required for confirmation; exactly one projection record read is allowed and the resulting projection is empty |
| `sirix-core` `JsonDiffBookkeepingWorkBudgetTest` | R8 pending inserts reordered by subtree moves | keyed updates become scans of the growing pending map; diagnostics count entry visits through map views as well as keyed operations |
| `sirix-core` `BasicJsonDiffWorkBudgetTest` | the public JSON diff of two adjacent revisions with rolling hashes | an unchanged diff descends into an equal subtree or opens more than two revision readers, a compact diff visits the descendants of an inserted fragment, or a small edit walks an unchanged sibling |
| `sirix-core` `CommitHashWorkBudgetTest` | one appended leaf in a 4,096-element array, committed with and without node hashes | a commit of a resource without hashes reads or rewrites a record for hash maintenance, or its files are larger; the hashed commit is the positive control |
| `sirix-core` `JsonBulkInsertCollectionWorkBudgetTest` | bulk insertion at each position with stored diffs on and off | an insertion without stored diffs reads sibling boundaries or Dewey identifiers, or sweeps the inserted siblings |
| `sirix-core` `JsonFMSEInsertionWorkBudgetTest` | primitive object fields inserted by the FMSE edit script | a read transaction is opened per inserted field; a copied subtree is the positive control |
| `sirix-core` `LifecycleWorkBudgetTest` | clean commit and close of JSON and XML resources of different sizes | retirement of ownership visits a stored document record, or its page work grows with the document; see below |
| `sirix-query` `IntervalRangeJoinWorkBudgetTest` | selective and repeated dense range joins over a projection | a selective join reads columns its candidates do not need, or a repeated join loads its immutable numeric columns again; see below |
| `sirix-core` `WriterCatalogueHandoffTest` | the index catalogue a committed writer hands to its successor | the successor lists the catalogue directory, writes a catalogue although no membership changed, or forces the data file on a clean close |
| `sirix-core` `ProjectionOpenRowGroupTailTest` | repeated and cold reads of an open projection row group | a memo hit reads base payloads or tail bodies again, or an ordinary body chain stops arriving as one batch |
| `sirix-core` `RecordKeySetPredicateTest` | a dense key set mapped onto 1,000 leaves with 1,000,000 rows | the mapping walks the key set more than once |
| `sirix-query` `TemporalAggregateBoundPresenceTest` | grouped points with bounds present and absent | a binding reads more than its one live group head, or falls back to projection bodies or valid-time intervals |
| `sirix-query` `BitemporalTemporalAggregateTimestampTest` | benchmark queries Q6, Q7, Q8 and Q11 over stored timestamps | a binding decodes more than two declared group heads, or reads projection bodies or valid-time intervals |
| `sirix-query` `ValidTimeContainerMoveQueryTest` | valid-time membership after a move of the containing array | membership enumerates postings instead of one or two lookups |
| `sirix-query` `ValidTimeAdmissionTest` | repeated valid-time proofs over one immutable cohort | a warmed proof reads posting chunks again, or a changed cohort reuses a stale one |
| `sirix-query` `BucketedSideReuseInterleavingTest` | a grouped side published between the two lookups of a second reader | the second reader packs the side again |
| `sirix-core` `JsonDiffSidecarIdentityWorkBudgetTest` | one revision's diff served before truncate, from retained history after truncate, after a truncate that dropped the sidecar, and with a stale sidecar restored into the crash window | a diff read probes the sidecar cache more than once, unchanged or retained history leaves the cached route, or a foreign sidecar is served instead of refused; the answers are checked for the destroyed and the reissued timeline, so a fix that refuses every sidecar shows up as a refusal on the proven path |
| `sirix-core` `DiffReadFixedPositionRunWorkBudgetTest` | same ten updates or nested deletions at fixed positions in 1,000 and 10,000 heterogeneous object subtrees | computed/recorded responses diverge from a full endpoint comparison, exact unchanged-run length/weight is wrong, or cursor work grows with the unchanged suffix (REST-306/308, SDV-123); no wall-clock assertion |
| `sirix-core` `DiffReadScopedWorkBudgetTest` | no-op revisions over 1,000/10,000 hidden children; document/subtree roots on both sides and child ranges, each of CONF-110's three legal hash/count pairs (ROLLING with counts, NONE with counts, NONE without counts), FILE_CHANNEL/MEMORY_MAPPED | hidden descendants are positioned or work grows despite immutable equality; changed endpoints disappear, ranges include outside changes, invalid old bounds are accepted, or the count/exact/hash metadata disagrees with the count setting or with independently known sizes (REST-304/307/308/309) |
| `sirix-core` `DiffReadTrieHeightWorkBudgetTest` | 40 records appended so that the document outgrows its page trie, and the revert that makes it fit again, beside 100 and 900 unchanged records and as many removed ones, with a control that does not grow; each of CONF-110's three legal hash/count pairs, FILE_CHANNEL/MEMORY_MAPPED | a pair of revisions of different trie height is compared in full, or records a commit removed are positioned, so reads grow with the unchanged or the removed records (REST-309) |
| `sirix-core` `JsonNetOperationsWorkBudgetTest` | the recorded operations of 20 neighbouring array elements at the end of 100 and 10,000: updated, removed, moved, moved and put back, replaced and moved on | the net effect of a commit walks unnamed siblings or the document, or a commit that only updates nodes walks ancestors instead of just comparing the two values (JAPI-306 clause 6); only an operation written anew may walk to its array position |
| `sirix-core` `DiffReadSharedLeafWorkBudgetTest` | an updated or renamed member beside 100 and 900 unchanged array elements or object members on the same leaf, NONE/ROLLING each with the default descendant counts, FILE_CHANNEL/MEMORY_MAPPED, also with chunk-framed record pages | the computed source descends into unchanged records its slot images prove equal, so reads or returned records grow with the unchanged member, or its body differs from the full comparison (REST-308/309 clause 1); no wall-clock assertion |
| `sirix-core` `DiffReadWireAllocationBudgetTest` | repeated plain and escaped UTF-8 values, mixed ASCII controls, Unicode and supplementary characters | nonzero per-value writer scratch after warm-up, output the writer never produced, or a planted allocation the instrument misses (REST-309); `DiffReadWireTest` owns the wire-spelling oracle |
| `sirix-core` `DiffReadMatchingWorkBudgetTest` | three inserts and one delete in one array of 1,000 and 10,000 numbers, then a moved child | matching two child lists in unchanged order takes more than two steps per old and new child, or runs the subsequence pass (REST-309 clause 8); the moved child proves the counter sees that pass |
| `sirix-core` `DiffReadIntegralNumberAllocationBudgetTest` | changed int and long values, as array elements and as a member | comparing or writing an integral number allocates (REST-309) |
| `sirix-core` `JsonContainerAllocationBudgetTest` | an empty object, an empty array and an object as members, opened and closed in a whole read; a read with a limit over 512 and 1,024 such members; compact and pretty-printed | opening or closing the container of a member allocates in a whole read, or a limited read allocates more than 72 bytes for each member (REST-224) |
| `sirix-core` `DiffReadWorkObservationAllocationTest` | same key at distinct revisions, followed by repeated unobserved positions | endpoint attribution is ambiguous, or an unobserved position reads revision metadata or allocates tracing scratch (REST-309) |
| `sirix-core` `CommitReinstantiationWorkBudgetTest` | durable commit and close of the committed writer | a commit forces the data file more than its write-ahead barrier and beacon flush, or closing the committed writer forces it again |
| `sirix-core` `ReaderOpenWorkBudgetTest` | a storage reader, a node reader, a path summary and the history of four revisions, each opened with cold and with cached pages; the path summary of an old revision also on a reopened resource | opening a reader reads any page, record or metadata beyond those of its revision, reads storage when the pages are cached, or opens a second reader (TXN-404); a revision that does not exist touches storage; a failed open leaves its storage reader open; a history entry is stored only after its reader closed |
| `sirix-core` `ReaderAdmissionAllocationBudgetTest` | 16,384 and 32,768 reader admissions, without a truncation and below the target of a running one | the coordination of readers with truncation allocates per opened reader (TXN-404) |
| `sirix-core` `ReaderStateAllocationBudgetTest` | a JSON and an XML reader of the newest revision, opened and closed | a reader takes more than its 2,728 bytes, such as a field that no longer fits into the space of the object |
| `sirix-core` `SuccessorPathSummaryWorkBudgetTest` | unindexed commit, first successor summary access and close, all four versioning types | commit or close traverses an unused successor path summary; first access proves the counter is live, repeated access does no traversal, and rename/revert/rollback plus cold historical reads preserve names and statistics. Restoring eager construction fails all four modes with 15 path steps instead of zero |
| `sirix-rest-api` `RestPathSummaryWorkBudgetTest` | the path-summary route at a fixed shape with rising multiplicity and history, cold and warm, and on chains of rising depth; the rows of a loaded summary for 1,000 and 9,000 occurrences and depths 8, 32 and 128 | a request reads document records or path records per occurrence, an ancestor is read again for a deep row, or the rows allocate per occurrence or beyond the emitted text (REST-504); no wall-clock assertion |
| `sirix-core` `ProjectionBuildWalkWorkBudgetTest` | build of a JSON projection whose record arrays lie in an object, beside 1 or 2,000 other subtrees; and over 1,000 rows of a root array | the walk leaves the way to the record arrays; before, one object without a name on that way made the build read every node of the document. Numbering the rows of a root array reads a node of the document again; the same rows below a name are the positive control |
| `sirix-core` `ProjectionTailAppendWorkBudgetTest` | appending rows to a projection's open row group (600 persisted rows, 4 appended) | the tail append re-extracts the persisted rows of the leaf from the document (11,848 record visits with the prefix proof, 204 without); the row group is read back with every row |
| `sirix-core` `ProjectionIntegerFormsWorkBudgetTest` | the integer forms of a projection column ([FMT-240](../../../../../../../../spec/FMT-disk-format.md#fmt-240--integer-lane-of-a-projection-column-body)): sums over plain and divisor lanes of every code width, dictionaries written from six kinds of cells, cells with one distinct value too many for a dictionary, and filters over 256 entries | a sum takes its codes through the loop that executes more instructions for their width, a writer looks at more than two places per cell for its dictionary entry (128 with 256 entries when the hash spreads nothing) or searches for a cell twice, a range filter reads the entries of a dictionary once per bound, or it goes on searching behind the entry that is one too many |
| `sirix-core` `ProjectionUnchangedRowWorkBudgetTest` | a commit that changes one row of a 900-row projection row group: a long cell, a double cell, one record inserted and one deleted | maintenance reads the unchanged rows of the row group from the document again instead of carrying them over (record visits 21,176 against 577, 21,177 against 596, 20,932 against 1,075); each test runs the read-every-row reference as a positive control and reads the row group back |
| `sirix-core` `IndexCatalogueResolutionWorkBudgetTest` | index-catalogue lookup and serialization of a writer (every commit re-instantiates one) | a commit lists the `indexes/` directory to find its writer's definitions, or an ordinary commit with net-unchanged definitions and numeric CAS coverage writes a catalogue file (a file creation, an XML materialization and a metadata fsync); the fixtures also read every revision's definitions back, because a session that answers from memory can answer wrongly where the listing cannot; persistence and cache rules are owned by [Index Catalogues](../../../../../../../../docs/ARCHITECTURE.md#index-catalogues) |
| `sirix-core` `ScratchBufferWorkBudgetTest` | the transient buffers of commits, storage epochs, cold reads and parallel imports, all borrowed from the allocator's scratch | a transaction leaves a buffer lent (17 with the writer's close no longer returning its flush buffer, 1 with the append buffer kept at close), a writer borrows an append buffer per storage epoch instead of one for all (8 flush-buffer borrows against 3 over six epochs), a writer exchanges its flush buffer when asked for a new one instead of clearing it, warm commits or a cold read make the allocator back fresh buffers, a read of cached pages borrows a read buffer, a commit's writer borrows more than three buffers for its own file I/O (frontier validation window, revision record, the revision-record ring for both beacon slots: 64 against 48 over sixteen commits with a buffer per slot), the page codec's workspace keeps its staging on the thread after a page (the cold read then borrows 0 codec stagings instead of one per page decoded), a parallel import hands its chunks over in more slabs than their bytes need (37 slabs of 256 KiB for 5.6 MiB in 19 chunks), or an import leaves a chunk's slabs lent: after a completed load, after a load whose builder refused a member (chunks queued, chunks waiting for a builder, the scanner inside the next one) and after a load whose input ended inside the array |
| `sirix-core` `CompactImageReliefWorkBudgetTest` | a compact HOT-leaf decode the compact-image account refuses (MEM-301) | a decode of a block class the pool has carved no block for still asks the HOT fragment cache's compact half for relief, whose scan takes the cache-wide eviction lock and issues one `map.compute` per cached page, twice (0 relief calls and 0 entries visited with a zero share, against 1 relief call and 32 entries — both passes over the whole half — per refused decode for a 16-page warm half); the control is the same decode with the class carved and full: one relief call, five entries visited over four cached images, and the freed block serves the decode |
| `sirix-core` `GlobalValueDictionaryWriteWorkBudgetTest` | the records and bytes a load, and a transaction on an existing projection, leave in the store for a string column's global value dictionary, whether a reader can still reach them or not (FMT-308) | the lookup index is copied at each flush instead of being written once: 59,404 radix nodes for 40,000 values over 80 flushes, where the bound allows 40,267 lookup nodes beside the 40,000 buckets; 8,443 against 6,370 radix nodes for 3,000 values added over 17 flushes; each test asserts how often its loads flushed |
| `sirix-core` `WriterListenerRetentionBudgetTest` | writer retirement across commits | revision-cached index listeners retain superseded writers: 130 listeners at 64 commits on the baseline versus two at 64 and 256 commits, then zero after close (measurement: `docs/WRITER_HEAP_RETENTION.md`) |
| `sirix-core` `ConditionalWritePreconditionBudgetTest` | the TXN-311 conditional-write check on a scalar target, each insertion point, the resource target and a 300-record subtree in a 1,000-sibling, 32-revision resource | the check stops being bounded by its target: a record-sized target, an insertion point or the resource target costs more than a constant number of record visits, or a subtree target costs more than its head-revision size; the stale deep subtree is the positive control that the walk is real |
| `sirix-core` `RowAxisWorkBudgetTest` | each axis over a complete store of row pages, read-only and in a write transaction that has changed nothing (FMT-272) | a step looks for a row that the cursor is on or comes to next, reads links that nobody asked for, or loads from the page where the shape in memory has the answer; it asks for other pages than the same axis over slotted pages |
| `sirix-core` `RowReadWorkBudgetTest` | page reads of a cold store of row pages (FMT-272) | a row page needs more reads than the slotted form of the same page, or the shape table is read more than once for an opened resource |
| `sirix-core` `RowRecordWorkBudgetTest` | one record of a row page (FMT-272) | a move inside a row or to the next one like it loads from the page; a short text takes more than one load for eight bytes; the revisions of a page or row are read again; a far link beside the last one read, or the first of the page, needs a search |
| `sirix-core` `RowLaneWorkBudgetTest` | the choice of the form of a link lane (FMT-262) | the writer compares widths whose codes alone take as many bytes as the best form so far; the bytes of the page stay the same, so no other test sees it |
| `sirix-core` `VectorIndexWorkBudgetTest` | search, insertion and deletion in a vector index with 2,000 deleted vectors (VER-504) | a search follows deleted vectors or reads more than the lists of those left allow, a deletion reads or changes more than its surroundings, a copy of a vector displaces links to others, or the stores fetch one vector several times in a row |
| `sirix-query` `NativeImageDowncallConfigTest` | native-image configuration | see below |

The original budgets were checked **by mutation**: the defect it guards was put back, the test was seen
to fail with the expected counter, and the source was restored. The measured healthy and broken
figures are in each test's comments.

Sparse revision-index mutation evidence (2026-10-21): the production loader and decoder read
16/4096 mostly tombstoned slots with one metadata channel read (512/131072 bytes), followed by zero
metadata reads on a warm load. Replacing the bulk load with scalar per-revision reads failed both
cases on the expected counter: 16/4096 reads against one. The fixture controls channel completion
and measures metadata read calls; it does not count the separate beacon reads or cache preload of
a complete storage open. No existing budget bound changed.

Projection identity boundary mutation evidence (2026-10-06): restoring the raw left/right-link
comparison failed all 16 versioning/size/direction cases on queued row edits: 32 for 16 retained
rows and 8192 for 4096 rows. Emitted label buffers were 160 and 44536 bytes respectively; record
visits ranged from 922–1115 and 605518–622379. The fixed append/prepend and removal captures used
zero row edits, zero label bytes and 190–268 record visits across both sizes. The positive indexed
insertion control queued one row and allocated a 10-byte label. Historical mutation evidence is recorded in
[the replay implementation PR](https://github.com/sirixdb/sirix/pull/1273).

Projection same-parent move mutation evidence (2026-10-06): restoring retained-sibling identity
comparison failed all 32 move configurations, queuing 32 edits for 16 retained rows and 8192
for 4096 rows. The fixed move/mixed-boundary and existing insertion/removal captures used zero
row edits, zero emitted label bytes and 190–302 record visits across both widths and Dewey modes,
with cold payloads and persisted segment offsets unchanged. Later population queued one row
and a 10-byte label; actual indexed reorders and reparenting produced nonzero row edits and labels.
Historical mutation evidence is recorded in
[the replay implementation PR](https://github.com/sirixdb/sirix/pull/1273).
Existing bounds are unchanged; this is work evidence, not a new latency or memory guarantee.

Batch scheduling evidence (2026-10-06): the old code failed all 48 populated/previously-emptied
rotation histories, all eight wide valid-time move cases and 32 large sibling-run cases.
With independently varied 16/4096 rows and 16/4096 unlabelled siblings, the fixed listener used
27 document lookups and four order-slot probes in every one of 64 captures, with zero retained
row edits or emitted label bytes. The old listener grew from 37 to 4117 document lookups and
19 to 4099 slot probes. These are listener bounds: whole-epoch transition validation still walks
the sibling chain. Fixed-seed exhaustive four-container permutations also mix membership,
rename, empty/repopulated containers and retry, checking cold source and target indexes.
The focused final run passed 590 core and 106 query cases (five query skips); the subsequent
source-projection check passed all 48 histories. Historical verification evidence is recorded in
[the replay implementation PR](https://github.com/sirixdb/sirix/pull/1273).
Prior memory and paired-latency limitations remain; no new timing claim is made.

Valid-time identity mutation evidence (2026-10-06): restoring broad object/parent scheduling
failed all eight versioning/width cases on the first nested append, inspecting 38 fields at
width 16 and 8198 at width 4096. The fixed nested/scalar and non-bound insertion/removal edits
inspected zero fields in all 32 captures. Direct bound updates inspected 38 and 8198 fields,
proving the counter is connected. This guards listener scans, not total replay work: distinct
field-path width still affects other epoch record/path-state work. Historical mutation evidence is recorded in
[the replay implementation PR](https://github.com/sirixdb/sirix/pull/1273); no new timing evidence is claimed.

### The native-image guard, and what it cannot catch

`NativeImageDowncallConfigTest` keeps the configuration behind the 150 ms from drifting. It asks the
build rather than reading it: `bundles/sirix-query/build.gradle` defines the argument once, adds it
to the main image, and hands the test what Gradle itself evaluated. So it checks that the opt-in
produces exactly one argument naming the holders and the default produces none; that the main
image really initializes every holder early when, and only when, the build asked for it (run the
suite with `-Pnative.preinitializeDowncalls=true` to check the other state); that the smoke-test
image, which keeps the portable run-time configuration on every toolchain, never does; that the
documented `-P` switch is the property the build really consults, so a rename cannot leave it silently
doing nothing; that the argument names classes that exist and still hold nothing but their call
signature, so initializing them at build time is legal; and that no shared `native-image.properties`
initializes a holder early, by name, outer class or package. It asserts on nothing a document says: prose is
reworded without changing a build, and a test that breaks on that points at the wrong file.

What it **cannot** catch, stated plainly because it is the larger part:

- **whether a native image is fast.** It builds no image and times nothing. It would not have
  measured the 150 ms, and it will not measure the next loss of that kind;
- **whether an image builds at all** on a given GraalVM: the option is toolchain-dependent, and only
  building with that toolchain tells;
- **whether the binary someone measured was built with the option.** A benchmark binary built
  without `-Pnative.preinitializeDowncalls=true` is slower by that margin and nothing here notices;
- **any other build setting** with a performance effect (optimization level, PGO profile, GC,
  `-march`). It guards these holders because downcall adapters already cost something.

All four belong to the timed layer.

## The counters

Almost nothing in this package counts anything. Each `WorkCounter` reads a figure the engine already
maintains, so a budget quotes the same numbers an investigation would:

- `EngineWorkCounters`: HOT leaf loads, fragments walked and indirect routing steps, coalesced read runs / span bytes /
  fallbacks / singletons, projection payload materialization (`lazyLoads`,
  `chunkMaterializations`, `eagerFallbacks`), intent-log promotions, index-catalogue directory
  listings and files written, data-file forces, native HOT suffix lanes, overflow-reference map probes,
  and valid-time interval and posting references emitted by ordered-store scans, posting lookups
  and compressed posting chunks read. `VALID_TIME_MASK_HITS` counts immutable companion masks served
  from the session cache; `VALID_TIME_EVIDENCE_VISITS` sums those hits and decoded posting chunks so
  warm evidence remains counted. `INDEX_ROOT_LOADS` counts index metadata cache-miss loads. These
  counters are gated by `sirix.validTime.scanDiag`.
  The valid-time figures guard empty and selective positive stabs that used to expand whole-array
  membership and verification postings. Only what a budget captures is
  listed: a catalog entry nothing reads is one more thing
  to keep true, and a *gated* one nothing asserts is worse than dead, because capturing it aborts
  the test wherever its gate is off.
- `EngineWorkCounters.SCRATCH`: the allocator's scratch-buffer figures (`ScratchStats`, always on):
  borrows per use (`scratch.borrows.read`, `.serialization`, `.commit_flush`, `.codec`, `.page`,
  `.write_io`, `.import`, `.projection`), buffers given fresh backing instead of a resident one
  (`scratch.created`), refusals and stale returns. `scratch.lent` is a gauge, so over a capture it
  reads the buffers the captured work left lent; zero is the leak check every scratch budget
  carries. The counters are process-wide and other threads borrow too, so a scratch budget runs
  `@Isolated` and asserts creation only on a path whose concurrency the fixture fixes.
- `EngineWorkCounters.PROJECTION_LEAVES_PRUNED`: projection leaves a scan dropped from its keep mask
  before any column segment was fetched — descriptor zones, string fingerprints and the index-routed
  row source's exact leaf membership (`ProjectionColumnScan.leavesPrunedCount`, always on). A route may
  price its mask more than once; the budget states the passes it counts.
- `EngineWorkCounters.REPLAY`: cursor/storage record visits (nested delegations count), path-summary cursor
  steps including writer reinitialization, created document identities, detached staged document records,
  memoized ancestry hops, attempted presentation sidecar reads, authoritative indirect/leaf resolutions,
  and pending-diff keyed operations/entry visits. `sirix.replay.workDiag` is static-final and off in
  production; the core test fork enables it, and captures require that gate to be live. The sidecar
  zero budget has a positive read control, and refused sidecar identities (FMT-218) are counted
  separately from attempted reads, so the three routes a diff read can take are distinguishable. These totals include lifecycle work during the capture;
  they do not represent unique records, allocated bytes, or physical disk reads.
- `EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS` (`lifecycle.documentVisits`): the document-only
  refinement of `replay.recordVisits`, counting cursor moves, storage lookups and preparations,
  including nested delegations. It excludes name-dictionary and other index records, preserves the
  all-index total, and uses the same `sirix.replay.workDiag` gate. The normative lifecycle fixture,
  exclusions and bounds are in [CONV-301](../../../../../../../../spec/CONV-conventions.md#conv-301--official-work-budgets).
- `EngineWorkCounters.REPLAY_PROJECTION_ROWS` and `REPLAY_PROJECTION_LABEL_BYTES`: old row removals
  and final row insertions queued by an identity epoch, and bytes allocated for its final row labels.
  The zero budgets for empty boundary changes have a positive indexed insertion control. These use
  the same `sirix.replay.workDiag` gate; label bytes count only the emitted label buffers, not total
  JVM allocations.
- `EngineWorkCounters.REPLAY_PROJECTION_ORDER_SLOTS`: structural-order slot requests, including
  absent unlabelled slots, under `sirix.replay.workDiag`. The independent sibling-run fixture
  bounds these requests and record visits; a changed labelled prefix makes the counter nonzero.
- `EngineWorkCounters.REPLAY_PROJECTION_RECORD_READS`: document lookups made by the projection
  maintenance listener, under the same gate. The sibling-run budget captures listener work directly;
  whole-epoch record diagnostics also include the pre-existing transition validator's sibling-chain
  traversal, which this scheduling fix does not bound. Existing whole-epoch budgets are unchanged.
- `EngineWorkCounters.REPLAY_VALID_TIME_BOUND_FIELDS`: direct children inspected by the valid-time
  listener while reconstructing bounds. It shares the `sirix.replay.workDiag` gate and counts scans
  of old and final objects. Unrelated identity edits require zero; a direct bound update must scan
  both versions as a positive control. Full replay record/path counters remain separate diagnostics.
- `EngineWorkCounters.ROW_READS` and `ROW_LANE_WIDTHS` (`rowform.*`): document pages asked for by a cursor or for a
  record, in either form; searches for the row of a slot; longs read from shapes in memory; loads of up to eight bytes
  from an opened row page, but for texts; and widths of a link lane that the writer compares. `sirix.rowform.workDiag`
  is static-final and off in production; the core test fork enables it.
- `QueryWorkCounters` (`sirix-query`): the served-route counters, named as the benchmark runners
  print them on `# served:` (`groupAggregates`, `groupSummary`, `groupSliced`, `sortedGroupBys`,
  `predicateScans`, ...). What each route reads is section 7.3 of
  `docs/SEGMENT_PROJECTION_INDEXES.md`.
- `QueryWorkCounters.VALID_TIME_CANDIDATE_WORDS`: occupied-word visits per input run during membership
  filtering, plus occupied words in run unions, strict-start removal and unverified-key checks, gated
  by `sirix.validTime.scanDiag`. Membership filtering counts each occupied word once per run rather
  than each per-key mask access; verification-only chunks additionally count each key's verification check.
  Sparse run fixtures require one occupied word per matching chunk; a full chunk requires 1,024.
  Chunks stay as sorted runs below 1,024 unique matches (8 KiB / eight-byte keys), and use a bitmap at or above
  that threshold. `VALID_TIME_CANDIDATE_BITMAPS` counts these allocations; sparse slices require zero.
  The allocation budget measures the same collector with prepared immutable masks at 16 and 1,000
  matches, allowing 32 KiB fixed scratch/overhead plus 512 bytes per match. It excludes mask-cache
  construction and runs where thread allocation accounting is supported, without timing assertions.
- `BasicJsonDBStore.getCollectionClassificationCount()` (`sirix-query`): provider type checks,
  gated by `sirix.json.registryDiag`. Registration establishes a nonzero floor; guarded query
  evaluation must add none, independent of registry size.
- Probes, for work the engine exposes through a test seam instead of a counter. They live in the
  package that owns the seam and restore whatever they displace: `SortedViewReadProbe` (summary
  reads against data-leaf reads, the only way to tell a sorted view's two walks apart) and
  `IntentLogEpochProbe` (async-flush rotations, spill batches, spilled pages, peak pinned pages of a
  load; a rotation is not always a spilling epoch, so non-vacuity floors go on the spill batches).
  `ArrayPositionCacheProbe` observes the ordinal maps and walk stacks after serialization: their
  actual primitive backing-array capacities catch eager preallocation even when sibling moves
  and entry counts stay small. Payload bytes exclude JVM-dependent headers; the arrays only grow
  during a serialization, so the retained payload also bounds its peak. A cache-observation floor
  makes a disconnected probe fail rather than report a vacuous zero allocation.
  `IngestArrayPositionProbe` reads the writer's transient ingest-ordinal map the same way, but it
  must be read **live**, inside the capture: commit releases that map, so a bound taken afterwards
  reads zero whatever the load allocated. Pair it with a second capture that must read non-zero.
  `CompactImageReliefProbe` counts calls into the engine's compact-image relief and the compact-half
  entries its eviction scan visits, through decorators of the real relief and the pool's own lease
  entry; it builds its own allocator, pool and compact half, so it displaces no process state, and
  its refused-class zero needs the carved-class capture beside it to be worth anything.
- A counting decorator, where the path under budget already takes the thing it walks as a
  constructor argument, and adding an engine counter would put one on a cursor move. It counts only
  what the test itself hands in, so there is no global state and nothing to restore - but a decorator
  reads zero when the route stops going through it, so give its bound a floor, or a second capture
  on the same seam that must read non-zero. Today these include
  `JsonDiffArrayPositionWorkBudgetTest`'s `JsonResourceSession` wrapper,
  `BloomOpenChunkFetchWorkBudgetTest`'s `CountingFetcher`,
  `ColumnarSerializationWorkBudgetTest`'s output writer, and
  `ValidTimeSliceWorkBudgetTest`'s decorated real JSON cursor. The counting fetcher decorates the
  segment fetcher the prune already takes as an argument and carries its floor on the referenced
  payloads it requested. The valid-time cursor intercepts both transaction-time and revision-based
  document opening and requires observed reads on item demand.

**Gated counters.** Counters on a hot path are compiled away behind a `static final` flag, so a test
cannot switch one on for itself. The module's `test` block provides the property and the capture
asserts it (`WorkCounter.requireLive()`), because a switched-off counter reads zero and zero
satisfies every upper bound. For HOT work that is `sirix.hot.mergeDiag`, provided in both
`bundles/sirix-core/build.gradle` and `bundles/sirix-query/build.gradle`. Those test blocks also provide
`sirix.validTime.scanDiag`; `ValidTimeSliceWorkBudgetTest` requires zero interval/posting references
for empty answers and counts both kinds on nonempty answers through the same gated seam.
`EngineWorkCounters.TEMPORAL_READS` shares `sirix.hot.mergeDiag`: dictionary heads visited in the
bounded cardinality pass, heads decoded after admission, and aggregate part chunks requested.
The historical populated dictionary supplies the nonzero control for every counter; oversized
current dictionaries must decode no heads and request no parts.
Identity replay additionally
uses `sirix.replay.workDiag`, enabled by the core test fork. Row pages use
`sirix.rowform.workDiag` in the same way.
The query test block also provides `sirix.json.registryDiag`; its classification getter fails
if the gate is off, so a zero-work assertion cannot pass on a disabled counter.

**Adding a counter to the engine.** Only when a path a test must guard has none. Keep it off the hot
path: gate it as `VersioningType` gates its merge counters if it sits on a per-record or per-page
path, and leave it unconditional, as `AbstractReader.regionChunkHits()` argues, only where each
event already costs a system call. Then list it in the catalog and in the diagnostics appendix of
`docs/SEGMENT_PROJECTION_INDEXES.md`.

`InlineSlotCopyAllocationBudgetTest` measures inline slot copies and empty overflow-reference
lookups with key 1,031, beyond the `Long` cache, at 16,384 and 32,768 copies through
`ZeroAllocationBudget` ([CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets)). Page
recycling and page growth stay outside the windows: the target page is reset before each one. An
actual overflow carrier is replaced by inline bytes in the correctness control, while an unrelated
reference survives.
It runs in the `zeroAllocationBudgetTest` fork, invoked by the standard core test
task and included in coverage, so sibling Mockito mocks cannot contaminate the measured classes.
Mutation evidence (2026-11-02): restoring either unconditional empty-map lookup or removal in an
interpreted JVM failed at 393,216 bytes (24 bytes per copy), against zero with the guards. The source
was restored afterwards.

`XmlLoadAllocationBudgetTest` reads the bytes of one more element from two loads of different size, in
the `zeroAllocationBudgetTest` fork. It is no exact-zero budget. Before the repair of 2026-12-30 the
same test failed in the same lane: a text added 257 bytes to its element, against 210 after it, and
the element itself costs 665.6 bytes on both sides.

`XmlReaderAllocationBudgetTest` and `XmlDocumentParserAllocationBudgetTest` run in the forks of the same
name. The first is relative: its measure is the parser of the JDK as every library load configured it
until 2026-12-31, read in the same run. The second bounds bytes; the parser before that day fails it with
336 per element and 31,392 per document.

`HotWriterLeafRetentionAllocationBudgetTest` compares two kinds of put in one loop: one that reads a
committed neighbour, which the page cache owns, and one that reads a neighbour the transaction log
owns. Their allocation must be equal, and neither may take a guard on a leaf of the page cache. It
runs in the `zeroAllocationBudgetTest` fork without a top-tier compiler: blocking compilation alone
does not exclude one-off compile-request allocations from either arm. Its runtime lane assertion
rejects the former configuration. In the shared core JVM the first kind read
24 bytes per put higher (2026-11-18), because it asks the transaction log two more questions and a
sibling suite's inline mock of `TransactionIntentLog` had instrumented that class.
Its third case (2026-12-25) bounds a put of the opaque value a stored leaf already holds at one
smallest object, 16 bytes per put, rather than comparing two arms: the logged arm rewrites the slot
whatever it held and is no zero baseline, so it is printed and not asserted. The bound is not an
exact zero, which would belong in a lane of
[CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets),
and it holds in a tree whose writer copies the leaf before it decides, because this fork runs before
every filtered run of `:sirix-core:test` and a red one leaves a fail-before proof (CONV-308) without
a base arm. Over 257 puts: 0 bytes with the decision before the copy, 888 and in another run 1,464
without it, and 10,280 when every put copies the value. The positive control is the first put, of a
key its leaf does not hold, which has to copy that leaf on either tree.

`HOTBoundSeekAllocationBudgetTest` shares that fork for the same reason, measured on 2026-12-24: in
the shared core JVM a sibling suite's inline mock of `PageReference` makes every real `getPage`
build two Mockito lookup keys, which lifted the gap arm 96 bytes and the control 48 above the 24
both read in a JVM without one. The bound is an equality between two code paths, so it holds only
where nothing else is counted into either; the fork is what makes it exact, not a wider bound.

The same rule applies to the route the two arms take, and cost a round: each gap probe is paired with
a control routed to **the very same leaf** (reference identity asserted), because a node whose
`SparsePartialKeys` search falls back to C2's software 256-bit vectors allocates that vector state
once per visit — 304 bytes, measured on 2026-12-25 under `-XX:MaxVectorSize=16`, which forces the
fallback on every machine. A control reaching a different leaf therefore compares a route over one
such node with a route over two: 328 against 632 bytes per call, which is how the earlier
cross-route control failed on the macOS runners while passing wherever escape analysis removed the
vector state altogether. Matched, the equality is exact at every vector width: 24/24 on a JVM that
scalar-replaces the route, 328/328 and 632/632 narrow, and 464/328 against the reader that scheduled
the window.

FMT-271 has three allocation tests in the `zeroAllocationBudgetTest` fork. Each holds an operation to 0
bytes after the first use of a thread:

- `TimestampTextAllocationTest`: a time read from its text and written back, in each of the five forms.
- `ShapeTableAllocationBudgetTest`: a read of a loaded shape table, and the lookup of the known shapes of a page.
- `RowPageAllocationBudgetTest`: writing a full page of 1,024 records in the row form, and giving back all of them.

They do not bound the first use of a thread, which takes its working memory (0.9 MB to encode, 0.4 MB to
decode), nor the reading of a shape table from storage.

## Adding a budget test

`LifecycleWorkBudgetTest` implements the campaign round 097 refinement of CONV-301 for JSON/XML
commit and writer/session/database close with a peer retaining the storage pool, using a
document-only refinement of the existing record-visit diagnostic and data-file-force counter.
The refinement excludes XML name-dictionary reads without changing the original total. Its
document traversal supplies the nonzero control; cold reopen checks every value
and revision publication. `LifecycleLockAllocationBudgetTest` bounds the uncontended execution
lock and close-admission primitive to zero allocated bytes in every window of [CONV-306](../../../../../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets),
in the `zeroAllocationBudgetTest` fork. It does not bound total commit allocations, contention or callback delivery.
The normative fixture and bounds are in `spec/CONV-conventions.md`; no elapsed-time assertions
or changes to existing bounds are involved.

`CursorMoveAllocationBudgetTest` bounds the moves of a read cursor to zero allocated bytes for JSON
and XML and all four versioning types: to random records, to records of one page, and to siblings,
first child and parent ([JAPI-121](../../../../../../../../spec/JAPI-java-api.md#japi-121--a-cursor-holds-the-page-of-its-record)).
It runs in the `zeroAllocationBudgetTest` fork. Every page is in memory before a window starts; it
does not bound a move that loads a page, nor the copies listed in `docs/CURSOR_PAGE_LOOKUP.md`.

1. **Name the regression** in a sentence. If you cannot, there is nothing to budget.
2. **Build a fixture at fixture scale** (seconds, not minutes) on a schema of your own; nothing here
   may special-case a benchmark. Scale the engine's threshold down rather than the data up when a
   path only engages at scale.
3. **Make the result checkable.** Compare with the interpreter
   (`SirixCompileChain.createWithJsonStoreWithoutAutoWiring`) and shape the data so it is an oracle:
   no tied counts or tied minima, or the order of the answer is not defined. A budget may bound
   work; it may never buy it with a wrong answer.
4. **Go cold, capture, assert:**

   ```java
   final WorkCapture.Captured<String> query = WorkCapture.of(QueryWorkCounters.ROUTES)
                                                         .and(EngineWorkCounters.HOT_LEAVES)
                                                         .call(() -> evaluate(chain, context, QUERY));
   assertEquals(expected, query.result());
   query.work().assertExactly(QueryWorkCounters.GROUP_SUMMARY, 1, "what regression this guards")
               .assertBetween(EngineWorkCounters.HOT_LEAF_LOADS, 1, 8, "and this one");
   ```

   Use `assertExactly` only where the path is deterministic (a route is taken or it is not). Bound
   everything else, and give a ceiling a **floor** wherever the operation must do some of that work:
   a counter nobody increments any more reads zero, which every ceiling allows.
5. **Prove it by mutation.** Put the defect back, watch the test fail on the counter you expected,
   restore the source. Make sure the module really recompiled: a stale class file makes a restored
   source look broken. A budget test that was never seen to fail is decoration.
6. Mark the class `@Isolated`. The counters are process-wide.

To see the figures while choosing a bound, print every capture:

```bash
./gradlew :sirix-query:test --tests 'io.sirix.query.budget.*' -Dsirix.workBudget.print=true -i
```

Structural boundary hashing mutation evidence (2026-10-06): restoring unconditional subtree
capture failed all 32 versioning/size/mutation cases. At 16/4096 descendants, the old code
captured and prepared 19–20/4099–4100 records, read 76–82/16396–16402 records, and grew
primitive scratch arrays by 576–640/469512 bytes. The large cases wrote five document pages.
The fixed moves used 16 reads/four preparations and the fixed renames used 12 reads/three
preparations at both sizes, with one/two written pages, zero scratch growth and no retained
descendant preparations. All 32 budgets and 48 cold source/copy PATH histories passed;
the focused final run passed 804 core and 44 query cases (five query skips).
The budget covers both same-parent move directions and exclusive array/object renames with
ROLLING hashing, Dewey IDs off and path summaries off. It also compares untouched descendant
records and validates canonical hashes after cold reopening. Existing bounds are unchanged.

`JsonHashingWorkProbe` decorates the real hash-maintenance storage writer. Its preparations
and persists are actual document-record operations; written pages count distinct document
pages receiving those persists, not disk syscalls or bytes. Captured keys and primitive
backing-array payloads measure live scratch state, excluding JVM object headers. The fresh
cold writer fixture makes scratch growth observable; boundary work has nonzero floors,
and unchanged descendant preparations must be zero. These are work bounds, not latency or
whole-transaction memory guarantees. Historical mutation and focused verification evidence is recorded in
[the replay implementation PR](https://github.com/sirixdb/sirix/pull/1273).

## Changing a budget

A budget changes only **deliberately**. When one breaks, the default assumption is that the engine
regressed, not that the bound is wrong.

- Never widen a bound to make a red build green.
- The commit that changes a bound must say **why the work legitimately changed**, and justify the
  new bound with **evidence**: the printed capture before and after, and the figure the guarded
  defect produces, so the new bound still sits between the two. Update the measured figures in the
  test's comments in the same commit.
- A change that makes a path cheaper should **tighten** its bound. A bound left loose after an
  improvement stops guarding it.
- Deleting a budget needs the same justification as widening it.
- Measuring a budget that compares one arm with another: the rule lives in the warm-up and
  one-time-allocation entry of [Lessons](../../../../../../../../docs/LESSONS.md) ("Warm-up moved
  a top-tier compile request outside checked windows"); its evidence is the
  [one-time costs write-up](../../../../../../../../docs/postmortems/2026-12-diff-read-allocation-one-time-costs.md).

`IntervalRangeJoinWorkBudgetTest` guards selective range masks, paired timestamp overlap residuals
and distinct joined grouping after cold reopen on all four versioning types. It compares with the
interpreter, requires one joined column serve, bounds interval references and column BODY reads,
and requires unrelated leaves to be pruned. Every versioning type captured two interval references,
ten operand BODY reads and four pruned leaves. Its fixture declares typed UTC timestamps; dictionary
kernel fixtures explicitly declare string bounds through `StringBoundProjection`, independently
of the SH1 kit's column types. Mutation evidence: disabling joined serving preserved every answer
but failed all four cases on `served.joinGroup = 0` (required 1). Existing budget bounds are unchanged.

`RecordKeySetPredicateTest.denseSourceMapsOnceAcrossAThousandLeaves` bounds sorted-key advances
for a million-row source. `IndexRoutedGroupWorkBudgetTest` counts actual BODY segment requests
as well as pruning, with zero column fills for an empty source.
Its sparse cold/warm cases select one row from at least 32 leaves on all four versioning types,
bound persisted lookup descriptors and KEYS segments to one, and require zero dense row visits.
Four repeated requests also exclude whole-projection promotion. Cold-reopened open-tail cases
cover row-group-major tails on all versioning types across grouping, correlation, both join sides,
and both membership sides. Tail resolution follows the
[maintenance contract](../../../../../../../../docs/PROJECTION_INDEX_INCREMENTAL_MAINTENANCE.md#9-tail-insert).
`PROJECTION_MASKED_TAIL_DEFERRALS` counts
source-level deferrals, while `PROJECTION_TAIL_BODY_READS` observes direct base BODY reads
that bypass column-chain fills, with an authorized whole-tail read as the positive control.
`ProjectionOpenRowGroupTailTest.coldAllRowsMaskKeepsOrdinaryBodyReadsBatchedWithAnOpenTail`
compares cold historical revisions before and after a partial-tail append on all four versioning
types. It executes an all-row masked grouping and requires one batch containing every ordinary
numeric BODY, with zero individual reads of those BODY pages; fixture-derived group counts are
the independent oracle.
Both use the `sirix.projection.segmentDiag` gate. Correlated dense global-string
grouping reads only the selected leaf's key and operand bodies; over-budget dictionary-distinct
and windowed retries decline before whole-leaf fallback. Computed-lane cases prefill cost and
group columns and require a single residency decision before fetching qty when either qty or
the derived buffers exceed the remaining budget, with a fitting request as the positive control.
`PROJECTION_LOOKUP_DESCRIPTORS`, `PROJECTION_LOOKUP_KEYS`, `PROJECTION_KEY_SEGMENTS` and
`PROJECTION_DENSE_ROWS` use the test fork's `sirix.projection.segmentDiag` gate. The first two
count the persisted lookup's existing locality figures; the third counts kept-leaf KEYS requests;
the fourth counts actual rows visited by the dense mapper. Dense and persisted mappings are
compared after a reordered insertion, including physical-slot membership and every row bit.
Mutation evidence: forcing the full-chain mapper failed all four sparse cases with 33 KEYS
requests and 32,001 dense row visits, against one request and zero visits on the locator route.

The dense repetition case in `IntervalRangeJoinWorkBudgetTest` uses 5,000 rows per side. It requires
zero BODY requests, dense rows visited and sorted-key advances on a fresh compiled repetition.
Disabling numeric-mask reuse preserved the exact answer and the BODY bound (the column store also
caches decoded slices), but revisited 10,000 dense rows and killed all four versioning cases. This
mask-work mutation is recorded separately from the selective joined-route mutation above.

The derived-maintenance diagnostics register `temporal.headsRead` (one group-head lookup),
`temporal.slotsWritten` (one header/head/part/mapping write), `changeLog.chunksRead` (one slab data
chunk lookup), and `aggregate.projectionRowGroupsRead` (one projection row group requested by the
aggregate kernel) in `EngineWorkCounters`. The first two use `sirix.hot.mergeDiag`; the latter two
use `sirix.changelog.workDiag`. Source work is captured with the maintainer paused so background
maintenance cannot contaminate the process-global counts.

`TemporalAggregateCatchUpWorkBudgetTest` checks lag 0, 1, 8, 16 and 17 against an exact arithmetic
oracle, requires the aggregate route with zero fallback and zero source-column reads, and bounds
the fixture to two summary chunks per revision; repeated points read no tail chunks.
Standalone queries over a 64-publication ascending history share one context and read at most two
chunks per distinct revision; reverse queries reuse immutable answers with zero tail reads.
Scalar revision loops are outside the route's admission.
The raw history is a positive control (at least 64 chunks); after independently folding summaries,
lag 8/16/64 queries need at most seven chunks while the aggregate base remains at revision 1. This
fixture runs for all four versioning types and clears caches before each folded lag.
Automatic batch maintenance also starts from a caught-up revision 65 with no prior summary folds
and a 64-publication backlog. Eight publications precede every subsequent call; each call must
advance the base. The fold frontier catches the continuing source in seven calls, then cold queries
retain the same seven-chunk bound and exact arithmetic results as both frontiers advance in all four
versioning types, without explicit folding.
Mutation evidence (2026-10-15): disabling catch-up preserved both fixture answers but failed the
served-route requirement at lag 1 for 256 and 4,096 source rows. The fallback read two/eight
projection BODY segments instead of zero. The source was restored before full validation.
