# SirixDB Documentation

Start here. This index groups every document in `docs/` by the question it answers, and says in
the Status column how far the document can be trusted, so a reader does not have to guess whether
a page is current guidance or the record of a decision that was made years ago.

> Start with the [project README](../README.md) for installation and common usage,
> or the [REST quickstart](QUICKSTART.md) for a server walkthrough.
> The hosted docs site is at <https://sirix.io/docs/index.html>.

Status of a document:

| Status | Meaning |
|--------|---------|
| Guide | Current, written for someone who wants to use or operate SirixDB. |
| Reference | Current contract that the code is held to. Quote it rather than paraphrase it. |
| Spec | Normative for the functions or format it names, and the source of their tests. |
| Design | Design of one subsystem, including proposals whose status is stated in the description. |
| Report | A measurement, audit or campaign record. Evidence, not a promise about the code. |
| Archive | Historical. Kept to explain how a decision was reached. Not current documentation. |

Every markdown file under `docs/` is either listed below or sits under a directory that is listed
here, so the index stays a complete map of the directory. A new document needs a row, and
`python3 .github/scripts/docs_index.py check` (also `just docs-index`) fails until it has one.

## For users and operators

| Doc | Status | What it covers |
|-----|--------|----------------|
| [FIRST_PROGRAM.md](FIRST_PROGRAM.md) | Guide | Your first Java program: store a document, change it, see what changed, ask with both dates; JSON and XML, Maven and Gradle. |
| [examples/first-program](examples/first-program/README.md) | Guide | The project of that page, ready to copy: commands and what each program shows. |
| [QUICKSTART.md](QUICKSTART.md) | Guide | Start the REST server, query versioned data, diff and revert an edit. |
| [AGENT_QUICKSTART.md](AGENT_QUICKSTART.md) | Guide | Reversible JVM, REST and JSONiq workflows, timestamp selection and retention. |
| [FIRST_HOUR.md](FIRST_HOUR.md) | Report | How far a stranger gets in one hour, which start options are needed, and open decisions. |
| [DIFF_READ.md](DIFF_READ.md) | Guide | The diff-annotated JSON resource read: requesting two revisions at once, navigating collapsed subtrees and grouped changes, the three change sources and what this staged delivery does and does not verify. |
| [WHY-SIRIX.md](WHY-SIRIX.md) | Guide | Why a versioned document store: history as the data model, what it buys a caller, and where the trade-offs sit. |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Guide | How SirixDB works: the node-tree encoding, copy-on-write page layout, sliding-snapshot versioning, indexes, and the bitemporal model. The best single doc for understanding the system. |
| [operations.md](operations.md) | Guide | Running SirixDB in production: configuration, memory/JVM tuning, supported environments, and deployment guidance. |
| [API_COMPATIBILITY.md](API_COMPATIBILITY.md) | Reference | The current REST surface and the caveats it carries, next to the 1.0 baseline that the REST specification owns. |
| [BACKUP.md](BACKUP.md) | Guide | Backing up and restoring resources: which files to copy, what a copy taken while no writer runs preserves, and what it cannot. |
| [EXPORT_IMPORT.md](EXPORT_IMPORT.md) | Guide | Moving a JSON history between installations as text: the `export` and `import` commands and their Java API, damage, reading the file without SirixDB, and what is not covered. |
| [BULK_IMPORT.md](BULK_IMPORT.md) | Guide | The sequential and parallel bulk JSON loaders: API, the configurations they refuse, which index families they maintain in the load's single pass, verification guarantees, tuning knobs, and measured numbers. |
| [ERASURE_PREPARATION.md](ERASURE_PREPARATION.md) | Guide | How to create a resource that a later erasure feature can work on, why node hashes are off by default, what a resource that keeps them remembers about deleted values, and what erasure still needs. |
| [NATIVE_IMAGE.md](NATIVE_IMAGE.md) | Guide | The GraalVM toolchain, native benchmark executable and libsirix shared library, with build modes and native-versus-JVM measurements. |
| [shell-presentation.md](shell-presentation.md) | Reference | The shell's presentation contract: what its terminal adapter may change without touching queries, updates, transaction lifetimes or result values. |
| [hooks.md](hooks.md) | Reference | The database hook and notification contract: when pre- and post-commit hooks run, what they may do inside a transaction, and how a failure surfaces. |
| [MCP_SERVER_DESIGN.md](MCP_SERVER_DESIGN.md) | Guide | Build and configure the embedded stdio Model Context Protocol server, its tools, revision labels, opt-in writes and security model. |
| [KNOWN_LIMITATIONS.md](KNOWN_LIMITATIONS.md) | Reference | Every disabled test in `sirix-core`, why it is off, and the tracking artifact, so a real correctness gap is never mistaken for a benchmark that is simply not run in CI. |

## Query, store and index contracts

The Spec and Reference documents here define contracts. The guides, design explanations and
reports help readers understand and use those contracts.

| Doc | Status | What it covers |
|-----|--------|----------------|
| [XML_FIDELITY.md](XML_FIDELITY.md) | Reference | What a load keeps of an XML document and what comes back when it is written out, item by item, for every way in and out. |
| [EXPORT_IMPORT_XML.md](EXPORT_IMPORT_XML.md) | Proposal | XML databases in the history export and import: the lines, the round trip rules, and what building them takes. Not built, for after 1.0. |
| [STORE_LOAD_FUNCTIONS_SPEC.md](STORE_LOAD_FUNCTIONS_SPEC.md) | Spec | The store, load, replace and drop functions for JSON and XML: behaviour, refusals and the tests that hold them. |
| [TEMPORAL_FUNCTIONS_SPEC.md](TEMPORAL_FUNCTIONS_SPEC.md) | Spec | The temporal navigation functions (`jn:first`, `jn:last`, `jn:previous`, `jn:next`, `jn:past`, `jn:future`, `jn:all-times`). |
| [DISK_FORMAT.md](DISK_FORMAT.md) | Reference | The V0 on-disk format: pages, superblock, binary encoding, and the byte-level contract a format version has to keep. |
| [FRAGMENT_CHECKSUMS.md](FRAGMENT_CHECKSUMS.md) | Reference | Where the checksum of an older page fragment stands and why no damage is missed: the source of each checksum for every page kind, versioning type and event, tamper evidence, counts, and the open choices. |
| [PARENT_DELTAS.md](PARENT_DELTAS.md) | Design | Counts for the reserved flag of an indirect page: what a parent page that stores only its changed references would save and cost, the best form, and what the flag must be able to say. |
| [PACKED_GAPS.md](PACKED_GAPS.md) | Reference | The stored form of long posting lists and the keys of live names: the forms compared, their bytes, counted reads and writes against today, how it is checked, and the choices with their price. |
| [COMPACT_REFERENCE_BLOCK.md](COMPACT_REFERENCE_BLOCK.md) | Reference | A candidate layout for parent pages (issue 1395), not decided: what changes, the requirements and invariants, counted bytes against `main`, the timing plan that decides, and the open choices. |
| [NODE_HISTORY_LAYOUT_STUDY.md](NODE_HISTORY_LAYOUT_STUDY.md) | Report | The counts behind the node-history page: sizes and work before and after, what costs more than before and why, and the accepted choices. |
| [VALUE_PAGE.md](VALUE_PAGE.md) | Design | The page of the symbol tables and the whole values of projections: design in short, counts against the name page, and the choices with the price of the other one. |
| [HOT_INDEX_SPECIFICATION.md](HOT_INDEX_SPECIFICATION.md) | Spec | The HOT index as the code stands, and which of the older HOT documents are stale. |
| [FORMAT_INTEGRATION.md](FORMAT_INTEGRATION.md) | Report | The seven parts of the 1.0 format joined: merges, decisions where parts met, how to take one out, counted bytes and work against `main`, and what costs more. |
| [ROW_FORM_BUILD.md](ROW_FORM_BUILD.md) | Report | The row form of document pages (FMT-260 to FMT-273, FMT-278, FMT-279): what is built and not yet used, the interfaces for its reader and writer, sizes, allocation, choices with the price of the other one. |
| [ROW_FORM_COUNTS.md](ROW_FORM_COUNTS.md) | Report | The row form against main and the joined format in counts: reads, axes, opening a page, commits, loads and sizes of whole stores. |
| [ROW_FORM_PULL_REQUEST.md](ROW_FORM_PULL_REQUEST.md) | Report | The text of the pull request for the row form, to be copied when it is opened. |
| [ROW_FORM_RUN_SHEET.md](ROW_FORM_RUN_SHEET.md) | Guide | How to time the row form on the laptop: commits, commands, data, what each stage is expected to say. |
| [ROW_FORM_EXPLAINED.md](ROW_FORM_EXPLAINED.md) | Guide | The row form of document pages in plain words, for a reader who knows no database: rows and shapes, a worked example byte by byte, reading, writing, old versions, safety. FMT-260 to FMT-273 are the rules. |
| [STORAGE_BASE.md](STORAGE_BASE.md) | Report | The second landing of the 1.0 format: value page, data integrity, path summary and fragment checksums joined with the format; decisions, counts against `main`, what costs more, proof that nothing is lost, and what is open. |
| [JOINED_REPAIRS.md](JOINED_REPAIRS.md) | Report | The five repair branches for 1.0 as one line of commits: what stayed where two met, what was found, the order of the locks, counts against the base, commits per older pull request, choices open to the maintainer. |
| [RELEASE_FEATURES.md](RELEASE_FEATURES.md) | Report | Backup, export and import, API manifest and path summary on the storage base: parts, counts against the base, mutants, the proof of the backup, choices open to the maintainer, where other branches change the same place. |
| [FORMAT_PULL_REQUEST.md](FORMAT_PULL_REQUEST.md) | Report | The text for the pull request of the joined 1.0 format: a section per part, contract class, vision check, and what needs the maintainer's decision. |
| [HOT_LEAF_SECTIONS.md](HOT_LEAF_SECTIONS.md) | Design | The layout of a HOT leaf by example, its limits, and the choices still open. |
| [PROJECTION_INDEXES.md](PROJECTION_INDEXES.md) | Guide | The user-facing feature: what a columnar projection index is, how to create one in JSONiq, and which analytical queries it accelerates. Start here. |
| [TEMPORAL_AGGREGATE_INDEX.md](TEMPORAL_AGGREGATE_INDEX.md) | Guide | Declaring and maintaining versioned grouped point aggregates over a covering projection, with admission and fallback rules. |
| [TEMPORAL_AGGREGATE_BYTES.md](TEMPORAL_AGGREGATE_BYTES.md) | Report | Stored bytes, chunk reads and allocations of the temporal aggregate structure, counted lane by lane. |
| [PROJECTION_INDEX_INCREMENTAL_MAINTENANCE.md](PROJECTION_INDEX_INCREMENTAL_MAINTENANCE.md) | Reference | Normative contract for the V0 storage format: exact record lookup, document-order routing, and local update/delete/insert/move maintenance. |
| [SEGMENT_PROJECTION_INDEXES.md](SEGMENT_PROJECTION_INDEXES.md) | Reference | Specification of the projection storage format, dictionaries, sorted views, read structures, query routes and I/O layer, with the 2026 ClickBench/JSONBench campaign record, its measured results and open questions. |
| [INDEX_ROUTED_ROW_SOURCE.md](INDEX_ROUTED_ROW_SOURCE.md) | Reference | Admission and fallback contract for index-selected projection rows, grouped computed lets and column-side joins. |
| [REPEATED_NAMES.md](REPEATED_NAMES.md) | Design | Objects that have a name twice: the flag in the path summary that leaves their queries to the scan, what it costs an insert, and the ways that were not taken. |
| [PROJECTION_INDEX_DEEP_DIVE.md](PROJECTION_INDEX_DEEP_DIVE.md) | Design | One dataset walked through every layer: JSON rows to columnar leaves to semantic segments to the bytes on disk to the SIMD kernels, and back up through maintenance and time travel. |
| [PROJECTION_INDEX_HYBRID_INLINE_SEGMENTS.md](PROJECTION_INDEX_HYBRID_INLINE_SEGMENTS.md) | Reference | The current segment-slot layout: where a persisted segment and an open row-group tail are written. |
| [PROJECTION_INDEX_HYBRID_EXPLAINED.md](PROJECTION_INDEX_HYBRID_EXPLAINED.md) | Design | That layout in plain English, for a reader who wants the idea before the byte map. |
| [PROJECTION_INDEX_WHY_NOT_SUBSLOT_SEGMENTS.md](PROJECTION_INDEX_WHY_NOT_SUBSLOT_SEGMENTS.md) | Design | Why a segment is not split across many HOT slots, and the measurements that settled it. |
| [PROJECTION_READ_PERFORMANCE.md](PROJECTION_READ_PERFORMANCE.md) | Design | The projection read routes, the stored metadata and column encodings each of them depends on, and what they are not allowed to special-case. |
| [PROJECTION_INDEX_XML.md](PROJECTION_INDEX_XML.md) | Reference | Projection indexes on XML resources: what the format fixes for them before 1.0, which rows and cells there are, and what main got wrong. |
| [PROJECTION_INTEGER_FORMS.md](PROJECTION_INTEGER_FORMS.md) | Report | Counted bytes and executed instructions of the integer forms of projection columns, and the open choices behind them. |
| [PROJECTION_OPEN_ROW_GROUP_TAIL_VERIFICATION.md](PROJECTION_OPEN_ROW_GROUP_TAIL_VERIFICATION.md) | Report | The verification record for open row-group tails: the JSONBench replay and the earlier campaign evidence. |

## Storage engine internals

Design notes for the parts of the engine that a user never sees directly, with reports and
proposals alongside the descriptions of implemented designs.

| Doc | Status | What it covers |
|-----|--------|----------------|
| [TRUNCATION_CACHES.md](TRUNCATION_CACHES.md) | Reference | Everything a process remembers of a resource, and why none of it answers for a revision that took the number of a removed one. |
| [COLUMNAR_RECORD_SERIALIZATION.md](COLUMNAR_RECORD_SERIALIZATION.md) | Design | Column-backed record answers: the joined row route, its sort, and what the returned columns retain. |
| [DERIVED_QUERY_CACHES.md](DERIVED_QUERY_CACHES.md) | Design | Where decoded lanes, masked selections and packed join sides live, and the allocator slab each query image owns. |
| [DEPENDENT_NUMERIC_GROUP_KEYS.md](DEPENDENT_NUMERIC_GROUP_KEYS.md) | Design | Count-ordered group keys whose expressions all depend on one numeric column, and how the executor reduces them. |
| [SEGMENT_DICTIONARY_DESIGN.md](SEGMENT_DICTIONARY_DESIGN.md) | Design | The approved design for dictionary scoping: one lane for document pages and projection leaves, superseding the two-lane and pre-pass routes. |
| [SEGMENT_TRANSFORM_GROUPS.md](SEGMENT_TRANSFORM_GROUPS.md) | Design | Grouping by a deterministic transform of segment values, such as regex-replacement keys, over the existing dictionaries. |
| [SEGMENT_LIKE_GROUPS.md](SEGMENT_LIKE_GROUPS.md) | Report | The remaining work for segment LIKE groups and the 100M CPU and allocation comparison behind it. |
| [VALID_TIME_KEY_SLICES.md](VALID_TIME_KEY_SLICES.md) | Design | How the valid-time index answers point and range predicates from its key sequence without reading candidate objects. |
| [RUNTIME_REVISION_CAS.md](RUNTIME_REVISION_CAS.md) | Design | Revision routing for `jn:open` timestamps and `jn:doc` revisions, evaluated per input tuple inside a query. |
| [JSON_UPDATE_DIFFS.md](JSON_UPDATE_DIFFS.md) | Design | Resolving array positions in JSON update diffs by memoizing the left-sibling walk. |
| [JSON_MOVE_LAST_CHILD_FOLLOWUP.md](JSON_MOVE_LAST_CHILD_FOLLOWUP.md) | Design | The child-chain invariant for moving a node in `JsonNodeTrxImpl`, and the regression test that holds it. |
| [LET_MATERIALIZATION_VERIFICATION.md](LET_MATERIALIZATION_VERIFICATION.md) | Report | Evidence that a repeatedly referenced, pure let-bound FLWOR result is materialised once. |
| [UPDATE_DIFF_INGEST_POSITIONS.md](UPDATE_DIFF_INGEST_POSITIONS.md) | Report | The measurement, and then the design, of transient ingest positions for update diffs. |
| [CURSOR_PAGE_LOOKUP.md](CURSOR_PAGE_LOOKUP.md) | Design | How a node cursor finds and holds the page of its record, what the lookup no longer does, and the counts before and after. |
| [RECORD_PATH_DEPINNING.md](RECORD_PATH_DEPINNING.md) | Design | Replacing page pinning on the record path with the stamp-validated optimistic reads the HOT readers already use. |
| [WRITER_HEAP_RETENTION.md](WRITER_HEAP_RETENTION.md) | Design | How a closed storage engine stays reachable through a revision's cached index controller, and the bound that prevents it. |
| [ASYNC_COMMIT_DESIGN.md](ASYNC_COMMIT_DESIGN.md) | Design | Asynchronous durable commits: the phase 1 pipeline, ownership of buffers and teardown, and what phase 2 would background. |
| [NAME_DICTIONARY_RECONSTRUCTION_PLAN.md](NAME_DICTIONARY_RECONSTRUCTION_PLAN.md) | Design | Draft plan to remove the residual name-dictionary reconstruction scan, after the sizing issue was fixed. |
| [TAMPER_EVIDENCE_PLAN.md](TAMPER_EVIDENCE_PLAN.md) | Design | A proposal for a tamper-evident ledger mode, with the two reviews it went through and what is still unimplemented. |
| [ZERO_COPY_PLAN.md](ZERO_COPY_PLAN.md) | Design | Plan for zero-copy page deserialization based on the profiling evidence. |
| [ROWSTORE_RANGED_DECODE_PLAN.md](ROWSTORE_RANGED_DECODE_PLAN.md) | Design | Pre-implementation design for a chunked body format that decodes one record without decoding the whole page. |
| [BINARY_ENCODING_FUTURE_PROOFING_AUDIT.md](BINARY_ENCODING_FUTURE_PROOFING_AUDIT.md) | Report | The audit of the binary encoding's forward compatibility: what was found, what was fixed, and what stays open. |
| [CHANGE_LOG_ENCODING.md](CHANGE_LOG_ENCODING.md) | Report | Stored bytes of the projection change log, lane by lane, before and after its column form, and the layouts that were counted. |
| [FORMAT_FREEZE_AUDIT.md](FORMAT_FREEZE_AUDIT.md) | Report | The audit of the 1.0 on-disk format before its freeze: what has to change first, what should, what may stay, and what each region of a store does when it is damaged. |
| [FORMAT_LAST_LOOK.md](FORMAT_LAST_LOOK.md) | Report | A second reader of the 1.0 format, written from the specification: what the documents leave open, what the frozen corpus lacked, the layout of a record page, and the limits a user can reach. |
| [STORAGE_COST.md](STORAGE_COST.md) | Report | The 2026-06 baseline decomposition of per-revision storage cost, and the reductions measured against it. |
| [HOT_HISTORY_READ_VERIFICATION.md](HOT_HISTORY_READ_VERIFICATION.md) | Report | The verification of historical HOT last-key reads, including the accepted parent p99 straddle. |

## Benchmarks and comparisons

| Doc | Status | What it covers |
|-----|--------|----------------|
| [BENCHMARKS.md](BENCHMARKS.md) | Report | REST-API behavior under concurrency and a 10,000-commit large-history run, with the environment and raw-log provenance for every number. |
| [CLICKBENCH.md](CLICKBENCH.md) | Report | The ClickBench port: the 43 queries translated SQL to JSONiq, the JSON encoding, how to run the load/query/differential gates, and the engine defects the port uncovered. |
| [BENCHMARK_CAMPAIGNS.md](BENCHMARK_CAMPAIGNS.md) | Report | Every change made in the ClickBench and JSONBench performance campaigns, written to be readable without prior knowledge of SirixDB internals. |
| [BENCHMARK_DESIGN.md](BENCHMARK_DESIGN.md) | Report | What a database comparison has to get right, written from the four defects found in the first PostgreSQL comparison. |
| [COMPARISON_POSTGRES.md](COMPARISON_POSTGRES.md) | Report | The same-machine versioned-document comparison with PostgreSQL, including the corrected interpretation of the results. |
| [COMPARISON_POSTGRES_BULK.md](COMPARISON_POSTGRES_BULK.md) | Report | The 2 GB bulk JSON comparison, run because the smaller corpus could not support any storage claim. |
| [COMPARISON_DUCKDB.md](COMPARISON_DUCKDB.md) | Report | The head-to-head with DuckDB on the analytical fast paths at 100M records. |
| [bench/CONDITIONS.md](bench/CONDITIONS.md) | Reference | The dated record of every measurement condition a timed result depends on. |
| [performance/cheap-first/README.md](performance/cheap-first/README.md) | Design | The cheap-first conjunction ordering pass: what it reorders, its switch, and the evidence kept with it. |
| [performance/fast-timestamp/README.md](performance/fast-timestamp/README.md) | Design | The stored timestamp fast path: which spellings it accepts, what it memoizes, and what falls back. |
| [performance/routed-membership-codefactor.md](performance/routed-membership-codefactor.md) | Report | The CodeFactor repair evidence for the routed-membership change, with the method-level CSV beside it. |
| [NUMERIC_COMPOSITE_GROUP_MEASUREMENTS.md](NUMERIC_COMPOSITE_GROUP_MEASUREMENTS.md) | Report | Measured costs and discarded folds for numeric composite grouping, kept as single-query diagnostics rather than a scored suite. |
| [CLICKBENCH_GROUP_AGGREGATION_2026-09-08.md](CLICKBENCH_GROUP_AGGREGATION_2026-09-08.md) | Report | Shared aggregation: the correctness validation, with the performance effect explicitly left unverified. |
| [CLICKBENCH_STRING_DECODE_2026-09-08.md](CLICKBENCH_STRING_DECODE_2026-09-08.md) | Report | Moving dictionary decoding and canonical row mapping onto segment workers, delivered on correctness evidence alone. |
| [CLICKBENCH_RIG_VARIANCE_2026-09-08.md](CLICKBENCH_RIG_VARIANCE_2026-09-08.md) | Report | The fixed-50-W variance study: twenty unchanged legs, the spread they span, and the detectable effect they imply. |
| [CLICKBENCH_RIG_VARIANCE_ATTRIBUTION_2026-09-08.md](CLICKBENCH_RIG_VARIANCE_ATTRIBUTION_2026-09-08.md) | Report | Where the full-suite measurement variance sits, query by query, and how much of it is shared run state. |
| [CLICKBENCH_RIG_THERMAL_FINDINGS_2026-09-08.md](CLICKBENCH_RIG_THERMAL_FINDINGS_2026-09-08.md) | Report | What the rig's throttling did to the campaign, recorded when work was paused. |
| [CLICKBENCH_RIG_FAST_TRIES_2026-09-08.md](CLICKBENCH_RIG_FAST_TRIES_2026-09-08.md) | Report | The additional-try study for the fast queries, and the queries it could not stabilise. |
| [CLICKBENCH_RIG_SPLIT_2026-09-08.md](CLICKBENCH_RIG_SPLIT_2026-09-08.md) | Report | The split cooldown protocol study: whether splitting a composite improved measurement resolution. |
| [CLICKBENCH_RIG_JIT_GC_2026-09-08.md](CLICKBENCH_RIG_JIT_GC_2026-09-08.md) | Report | GC and compilation during the timed tries, read as measurement mechanisms rather than as a case for a new JVM policy. |
| [CLICKBENCH_RIG_JVM_DIAGNOSTIC_2026-09-08.md](CLICKBENCH_RIG_JVM_DIAGNOSTIC_2026-09-08.md) | Report | The JFR and compilation-log diagnostic of one unchanged-runtime full-suite process. |

## Correctness and development

| Doc | Status | What it covers |
|-----|--------|----------------|
| [DEVELOPMENT.md](DEVELOPMENT.md) | Reference | How SirixDB is developed and why: the specification as the source of truth, tests derived from requirements, behaviour-only tests, mutation testing, coverage as a diagnostic, work budgets and the benchmark protocol, review against the written intent, and one on-disk format. |
| [VERIFICATION.md](VERIFICATION.md) | Reference | Every verification layer, the bug class it catches and how to run it: property tests, model-based oracles, invariant harnesses, crash injection, work budgets, mutation testing and static analysis, plus the PR mutation lane. |
| [formal-verification.md](formal-verification.md) | Reference | The invariant catalog: load-bearing invariants of the engine stated as pre/post-conditions, each with a proof sketch and a pointer to the CI test that discharges it. |
| [model-checking/](model-checking/README.md) | Report | TLA+ models of the commit protocol, publication, truncation and the background flush, checked against executions of the code; the findings with their failing tests, and what is not covered. Also the [brief](model-checking/modeling-brief.md), the [reports](model-checking/bug-report.md), the [changes](model-checking/changelog.md), the [trace coverage](model-checking/harness/trace-coverage.md) and [what the repairs cost](model-checking/cost/README.md). |
| [cost-based-optimizer-design.md](cost-based-optimizer-design.md) | Design | Design of the cost-based query optimizer: PathSummary statistics, selectivity and cardinality estimation, predicate pushdown, join ordering. |
| [QUERY_MEMBERSHIP_OPTIMIZATION.md](QUERY_MEMBERSHIP_OPTIMIZATION.md) | Design | The equality membership rule that plans single-equality semi/anti-joins as a hash lookup: admission conditions, the value-comparison semantics it preserves, its work bound, and the SH1 Q12 evidence. |
| [LESSONS.md](LESSONS.md) | Reference | The collected lessons from bug write-ups: the broken assumption, what to do next time, and the repository evidence. |
| [model-checking/reader-page-safety/README.md](model-checking/reader-page-safety/README.md) | Report | TLA+ models of readers against the removal of pages from memory: scenarios, state counts, what is not covered. With the [findings](model-checking/reader-page-safety/bug-report.md), the [plan of the models](model-checking/reader-page-safety/modeling-brief.md), their [traces](model-checking/reader-page-safety/trace-coverage.md) and [changes](model-checking/reader-page-safety/changelog.md). |
| [postmortems/](postmortems/) | Report | One write-up per bug, with the root cause, why the tests missed it, the failing-before regression and the lesson. Start from [TEMPLATE.md](postmortems/TEMPLATE.md). |
| [lessons.d/](lessons.d/) | Reference | The lesson fragments a release collects into [LESSONS.md](LESSONS.md), and the convention they follow. |
| [CI_CORE_HEADROOM.md](CI_CORE_HEADROOM.md) | Report | Core CI timings and the measured plan for keeping the lanes inside their budget. |

## Design notes and development archive

These documents are kept for transparency and for the future reader who asks why a subsystem looks
the way it does. They record how the harder parts of the engine were designed, proven and
hardened, and several describe iterations that were superseded. They are not required reading to
use SirixDB, and nothing here overrides a Guide, Reference or Spec above.

### HOT index campaign

The **HOT (Height-Optimized Trie)** index was built through a long, heavily documented campaign.
[HOT_INDEX_SPECIFICATION.md](HOT_INDEX_SPECIFICATION.md) above is the current specification and
lists which of these documents are stale; the rest are the design process itself.

| Doc | Status | What it covers |
|-----|--------|----------------|
| [HOT_FORMAL_FOUNDATION.md](HOT_FORMAL_FOUNDATION.md) | Archive | The routing formal foundation and the verification plan the campaign worked from. |
| [HOT_INVARIANTS_CATALOG.md](HOT_INVARIANTS_CATALOG.md) | Archive | The catalog of HOT invariants from the multi-session verification campaign. |
| [HOT_OPERATIONS_INVARIANTS_MATRIX.md](HOT_OPERATIONS_INVARIANTS_MATRIX.md) | Archive | Which operations preserve which invariant, operation by operation. |
| [DEWEYID_HOT_INDEX_FORMAL_PROOF.md](DEWEYID_HOT_INDEX_FORMAL_PROOF.md) | Archive | The formal proof that a HOT secondary index can replace the DeweyID storage, and the corner cases it had to clear. |
| [HOT_PAPER_IMPOSSIBILITY.md](HOT_PAPER_IMPOSSIBILITY.md) | Archive | The campaign's failure evidence written up as the structural cost of fitting Binna's HOT to disk-page-sized leaves. |
| [HOT_STRICT_BINNA_DESIGN.md](HOT_STRICT_BINNA_DESIGN.md) | Archive | The multi-session project plan for strict Binna conformance. |
| [HOT_FIX_DESIGN.md](HOT_FIX_DESIGN.md) | Archive | The per-bug fix design from stage F of the campaign. |
| [HOT_FIX_DESIGN_V2.md](HOT_FIX_DESIGN_V2.md) | Archive | The rework of that design, and why the per-bug route was a dead end. |
| [HOT_ROUTING_ENCODING_REWRITE.md](HOT_ROUTING_ENCODING_REWRITE.md) | Archive | The routing-encoding rewrite that the last marginal invariant violation forced. |
| [HOT_OPTION_B_PHASE_5_DESIGN.md](HOT_OPTION_B_PHASE_5_DESIGN.md) | Archive | Phase 5 of option B: integrated constancy-aware insertion. |
| [HOT_PHASE_7_DESIGN.md](HOT_PHASE_7_DESIGN.md) | Archive | Phase 7: leaf-owned bits metadata. |
| [HOT_PHASE_7Q_DESIGN.md](HOT_PHASE_7Q_DESIGN.md) | Archive | Phase 7q: the structural lift design. |
| [HOT_INCREMENTAL_PORT_PLAN.md](HOT_INCREMENTAL_PORT_PLAN.md) | Archive | The detailed plan for porting incremental insert into the HOT path. |
| [HOT_BULK_BUILD.md](HOT_BULK_BUILD.md) | Archive | The reasoning behind the HOT bulk-construction path, including the memory arithmetic that shaped it. |
| [HOT_INCREMENTAL_SPLIT_VERIFICATION.md](HOT_INCREMENTAL_SPLIT_VERIFICATION.md) | Archive | The formal verification pass over incremental split. |
| [HOT_EXISTING_CODE_AUDIT.md](HOT_EXISTING_CODE_AUDIT.md) | Archive | The audit of the existing HOT code against Binna's thesis and reference implementation. |
| [HOT_WRITER_GETRECORD_AUDIT.md](HOT_WRITER_GETRECORD_AUDIT.md) | Archive | The writer-side `getRecord` caller audit that preceded dropping child snapshots. |
| [HOT_EMPIRICAL_FAILURE_TABLE.md](HOT_EMPIRICAL_FAILURE_TABLE.md) | Archive | The table of empirical failures from stage E, one row per failing case. |
| [HOT_PHASE_4B_DIAGNOSIS.md](HOT_PHASE_4B_DIAGNOSIS.md) | Archive | Phase 4b's concrete diagnosis of the failure and the fix plan it produced. |
| [HOT_CAMPAIGN_RESULTS.md](HOT_CAMPAIGN_RESULTS.md) | Archive | The engineering results of the strict-Binna conformance campaign. |
| [HOT_ADDENTRY_STRADDLE_FIX.md](HOT_ADDENTRY_STRADDLE_FIX.md) | Archive | The addEntry straddle fix, superseded by the straddle-guard removal. |
| [HOT_STRADDLE_GUARD_REMOVAL_PLAN.md](HOT_STRADDLE_GUARD_REMOVAL_PLAN.md) | Archive | The plan that removed the straddle guard, with its review record and the minimum-height argument later withdrawn. |
| [HOT_BETAISDISCBIT_REBUILD_ELIMINATION_PLAN.md](HOT_BETAISDISCBIT_REBUILD_ELIMINATION_PLAN.md) | Archive | Eliminating the betaIsDiscBit rebuild on top of the straddle-guard removal. |
| [HOT_REBUILD_FALLBACK_ELIMINATION_PLAN.md](HOT_REBUILD_FALLBACK_ELIMINATION_PLAN.md) | Archive | The rebuild-fallback elimination plan, whose height-minimality arguments were withdrawn after the lost-outer-spine regression. |

### Handoffs, lifecycles and older designs

| Doc | Status | What it covers |
|-----|--------|----------------|
| [PROJECTION_INDEX_STORAGE_REDESIGN.md](PROJECTION_INDEX_STORAGE_REDESIGN.md) | Archive | The projection storage redesign record, including the intermediate designs that were rejected and why. |
| [HANDOFF_COMMIT_READ_PATH.md](HANDOFF_COMMIT_READ_PATH.md) | Archive | A working handoff note for the commit protocol and read-path work, written for whoever picked it up. |
| [HANDOFF_SEGMENT_LANE_2026-09-06.md](HANDOFF_SEGMENT_LANE_2026-09-06.md) | Archive | The handoff note for the ClickBench segment-lane work of 2026-09-06. |
| [async-commit-failure-design.md](async-commit-failure-design.md) | Archive | The round-by-round record of the async commit failure and recovery work; current contracts live in [ASYNC_COMMIT_DESIGN.md](ASYNC_COMMIT_DESIGN.md). |
| [lifecycle-fence-review.md](lifecycle-fence-review.md) | Archive | The historical review-round notes for the lifecycle fences. |
| [lifecycle-mutation-accounting.md](lifecycle-mutation-accounting.md) | Archive | Mutation accounting across the lifecycle branch's rounds, kept as the rebase evidence record. |
| [COST_BASED_QUERY_OPTIMIZER_PLAN.md](COST_BASED_QUERY_OPTIMIZER_PLAN.md) | Archive | The original cost-based optimizer plan, mapped to the academic work it draws on. |

### ClickBench 100M storage and speed campaign

Working notes from the campaign to shrink the 100M-row ClickBench database without giving up query
speed. [CLICKBENCH.md](CLICKBENCH.md) owns the benchmark itself and its published numbers; these
documents record the plans, the arithmetic and the verdicts, including the levers that were
measured and rejected.

| Doc | Status | What it covers |
|-----|--------|----------------|
| [CAMPAIGN_PROGRESS.md](CAMPAIGN_PROGRESS.md) | Report | The campaign's running ledger: every session's measurements, gates, dead ends and verdicts in chronological order. The briefs below cite it for raw numbers. |
| [CLICKBENCH_100M_RESUMPTION_PLAN.md](CLICKBENCH_100M_RESUMPTION_PLAN.md) | Archive | The correctness and HFT plan the campaign resumed from after the 2026-08-29 crash: root cause, the failures it had to clear, and the measurement protocol. |
| [STORAGE_AND_SPEED_PLAN.md](STORAGE_AND_SPEED_PLAN.md) | Archive | Plan of record for cutting storage and latency together, including the generality contract every lever has to satisfy. |
| [STORAGE_FOOTPRINT_REDUCTION_PLAN.md](STORAGE_FOOTPRINT_REDUCTION_PLAN.md) | Archive | The measurement-gated plan for shrinking the primary tree, projection segments and global dictionaries without giving up SIMD execution or incremental updates. |
| [STORAGE_TO_MID_TABLE.md](STORAGE_TO_MID_TABLE.md) | Report | Where the bytes of the 69.6 GB database actually sit, and what would have to change to reach the leaderboard's ~15 GB median. |
| [ROADMAP_TO_30GB.md](ROADMAP_TO_30GB.md) | Archive | The stack of levers between 69.5 GB and the ~30 GB target, each with its delta, its status, and the gate that would accept it. |
| [SEGMENT_SCOPED_DICTIONARIES.md](SEGMENT_SCOPED_DICTIONARIES.md) | Archive | The design for retiring the load-time dictionary pre-pass by scoping record-page dictionaries to a segment, superseded by [SEGMENT_DICTIONARY_DESIGN.md](SEGMENT_DICTIONARY_DESIGN.md). |
| [P2_GLOBAL_DICTIONARY_DESIGN.md](P2_GLOBAL_DICTIONARY_DESIGN.md) | Archive | Resource-wide dictionaries for the fat string columns, and the post-mortem of why its first gate failed and the track was stopped. |
| [P2_SEGMENT1_BRIEF.md](P2_SEGMENT1_BRIEF.md) | Archive | Segment 1 of that design, with the acceptance corrected to distinct-weighted value lengths. |
| [INGEST_RADIX_ALLOCATION_BRIEF.md](INGEST_RADIX_ALLOCATION_BRIEF.md) | Archive | The allocation profile of the global value-dictionary radix during ingestion, recorded so the measurement survives. Deliberately not implemented. |
