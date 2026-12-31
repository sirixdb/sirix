# Sirix — Operations Guide

Production deployment, tuning, and troubleshooting for `sirix-core` and the
`sirix-rest-api` server. This document focuses on the operational surface — JVM
flags, cache budgets, OS limits, observability, backups — rather than on API
usage. For API documentation, see the project README and JavaDoc; for storage-
format internals, see [DISK_FORMAT.md](DISK_FORMAT.md).

> **Storage compatibility.** Check the format baseline and export/import policy in
> [FMT-401–402](../spec/FMT-disk-format.md#fmt-401--10-format-baseline) before opening an existing resource with a new build.

---

## 1. Supported environment

| Dimension | Value |
|---|---|
| **JDK** | Java 25 LTS (sourceCompatibility / targetCompatibility = 25). Earlier JDKs are not supported. |
| **OS / arch** | What is supported and what merely builds is specified per artifact in [OPS-101](../spec/OPS-operations.md#ops-101--supported-platforms). Linux x86_64 includes the bundled native LZ77 decoder; macOS and Windows run on the pure-Java LZ77 fallback (correct, slower). |
| **Other JVMs** | OpenJDK HotSpot is the reference. GraalVM Community / EE work; the perf-campaign baseline runs on a recent EA build for the MemorySegment fixes (see `graal-issue-13377.md` in project memory). |
| **Native image** | Each release attaches `sirix-rest-api` and `sirix-cli` for Linux x64. To build them, see [release binaries](NATIVE_IMAGE.md#release-binaries). |
| **Cluster** | Single-node only. No replication, no consensus. Multi-tenancy at the database level (one resource session writer per resource). |

---

## 2. JVM options

One option is required. A second one is recommended.

```
--add-modules=jdk.incubator.vector
--enable-native-access=ALL-UNNAMED
```

| Option | Why | Without it |
|---|---|---|
| `--add-modules=jdk.incubator.vector` | Page scans use the Vector API. The JDK ships it in an incubator module, which is not loaded by default. No entry in a jar manifest can load it. | The first call that creates or opens a database throws `SirixUsageException` and names the option. The REST server and the MCP server do not start. |
| `--enable-native-access=ALL-UNNAMED` | Page memory comes from `mmap`, called through the Foreign Function & Memory API. | Everything works. JDK 25 prints a warning of four lines. In a JVM started with `--illegal-native-access=deny` the first call throws and names the option. |

If SirixDB is on the module path, write the module name in place of `ALL-UNNAMED`; the message of
the refusal contains it. The REST fat jar carries `Enable-Native-Access` in its manifest, so
`java -jar` needs the first option only.

Where to add an option:

| You start your program with | Add |
|---|---|
| `java` | the option, before `-cp` or `-jar` |
| Gradle, `application` plugin | `application { applicationDefaultJvmArgs = ["--add-modules=jdk.incubator.vector"] }` |
| Gradle, tests | `tasks.test { jvmArgs("--add-modules=jdk.incubator.vector") }` |
| Maven, `exec:exec` | `<argument>--add-modules=jdk.incubator.vector</argument>` |
| Maven, `exec:java` | `export MAVEN_OPTS=--add-modules=jdk.incubator.vector`, because the program runs inside Maven |
| Maven, Surefire tests | `<argLine>--add-modules=jdk.incubator.vector</argLine>` |
| an IDE | the field *VM options* of the run configuration |
| anything that ends in the `java` launcher | `export JDK_JAVA_OPTIONS=--add-modules=jdk.incubator.vector` |

JDK 25 prints two more warnings. `Using incubator modules` confirms the option.
`sun.misc.Unsafe::arrayBaseOffset` comes from the checksum library `zero-allocation-hashing`.
Neither asks for an option.

Earlier versions of this guide listed twelve options. The other ten were `--enable-preview`, four
`--add-exports` and five `--add-opens`. No code needs them; remove them from your scripts.
[FIRST_HOUR.md](FIRST_HOUR.md#start-options) says for each what was checked.

---

## 3. Heap sizing and GC choice

Sirix is built around **off-heap** `MemorySegment`-allocated page memory. The
on-heap budget covers (a) the JVM and Brackit's query state, (b) per-thread
buffers and caches, (c) intermediate query result objects, and (d) on-heap
references to off-heap pages held by transactions. The following are starting points
for capacity planning, not measured minimums or latency guarantees:

| Workload | `-Xms` | `-Xmx` | `-XX:MaxDirectMemorySize` |
|---|---|---|---|
| Embedded library, single resource, ~1 GB working set | 2 GB | 4 GB | 1 GB |
| `sirix-rest-api` server, mixed workload | 4 GB | 8 GB | 1 GB |
| Analytical workload over multi-GB data (Chicago-scale) | 5 GB | 12 GB | 2 GB |

The Gradle test JVM defaults to `-Xms5g -Xmx12g`, overridable with
`-PtestHeapMin` and `-PtestHeapMax`. These are test settings, not REST server
requirements. The [Dockerfile](../Dockerfile) defaults to `SIRIX_XMS=256m`,
`SIRIX_XMX=2g` and `SIRIX_MAX_DIRECT=2g`, without pre-touching the heap.
Allow additional RAM for Sirix's allocator, the OS page cache and other processes.

### GC

The [test JVM configuration in build.gradle](../build.gradle) selects ZGC and
string deduplication. `AlwaysPreTouch` is **opt-in**: setting
`SIRIX_TEST_PRETOUCH` (documented convention: `SIRIX_TEST_PRETOUCH=1`) adds it;
leave the variable unset to disable it. Large pages are requested only on Linux
and require host configuration. Setting `SIRIX_GC_LOG` adds debug GC logging;
it is otherwise disabled. Both environment switches check presence, so `=0`
still enables them.

The commented `ZGenerational` flag is not an active setting. JDK 25's ZGC is
already generational; do not copy historical collector flags into a deployment.
Choose heap, collector and allocator budgets from measurements of your workload,
including tail latency and total resident memory, rather than from test-JVM defaults.

### Direct memory

The storage engine allocates no direct `ByteBuffer`s of its own. The buffers
file-channel reads land in, the storage writer's own file I/O, page
serialization, commit flush buffers and codec staging (LZ4's native copies
included) are borrowed from the off-heap allocator and count against its
budget (`sirix.allocator.maxSize`, see *Cache budgets* below); the
`sirix_allocator_scratch_*` metrics report them.

`-XX:MaxDirectMemorySize` therefore only has to cover what the JDK and the
HTTP server use: the JDK's per-thread temporary buffers for channel I/O on
heap buffers, and Vert.x/Netty's buffers in the REST server. The **1 GB** this
guide has always asked for remains a safe setting for the server.

### Other flags worth knowing

- `-XX:-UseJVMCICompiler` — workaround for a Graal JIT speculation bug
  (oracle/graal#13387) that caused 27% wall-clock regressions on
  `conjunctiveCountByGroup` queries. See `graal-jit-speculation-bug.md`.
- `-Xlog:gc*=debug:file=gc.log` for production GC tracing.
- `-Ddisable.single.threaded.check=true` — **obsolete, do not set.** This is a
  Chronicle-Bytes property; Chronicle Bytes is not a SirixDB dependency on the
  release line, so nothing on the classpath reads the flag. It was carried in
  the Dockerfile/Gradle test args as cargo cult and has been removed. Passing
  it is harmless but pointless.

---

## 4. Cache budgets

Sirix's `BufferManager` is a multi-tier cache. The caches that hold page frames share
one budget, the frame budget of the **effective process allocator allowance**; the
metadata caches have fixed entry counts. Startup system properties change both.

| Cache | Default | Property | Purpose |
|---|---|---|---|
| `RecordPageCache` | no cap: shares the frame budget | — | Most-recent record-page versions — primary data cache |
| `RecordPageFragmentCache` | no cap: shares the frame budget | — | Older revision fragments needed to reconstruct historical records |
| `StoredOverflowPages` | [JVM-wide heap budget (MEM-204)](../spec/MEM-memory-pool.md#mem-204--stored-overflow-records-have-a-heap-budget) | — | Written document overflow payloads, accounted separately from page frames |
| `PageCache` | 50,000 entries | `sirix.cache.page.max.entries` | Metadata pages, not records; count cap rather than a heap byte limit |
| `RevisionRootPageCache` | 20,000 entries | `sirix.cache.revisionRoot.max.entries` | Revision root pointers |
| `HOTLookupCache` | [Budget-derived and heap-share bounded](HOT_INDEX_SPECIFICATION.md#61-behaviour) | `sirix.hotLookupCache.maxEntries` | Memoized committed-revision point lookups (`0` disables) |
| `NamesCache` | 500 entries (fixed) | — | Interned QName / property-name strings |
| `PathSummaryCache` | 20 entries (fixed) | — | Per-resource path-summary readers |

The record-page cache, the record-fragment cache and the HOT leaf caches (complete leaves and the
native half of the leaf-fragment cache) hold allocator frames and have no cap of their own. Together
they may fill the frame budget, which is the allocator allowance less the execution floor and the
oversized headroom (13 GiB of the default 16 GiB), in whatever proportion the workload reads. When
the allocator refuses a request, the caches evict unguarded pages, each in proportion to the frame
memory it holds and by its own clock. They evict only what the request is short of, rounded up to
2 MiB, so a cache is never emptied by a quarter because another one grew. That relief is their only
reclamation: a cache without a cap has nothing for a background sweep to defend, so it gets no
clock-sweeper thread, and `sirix.clockSweeper.highWaterPercent` reaches only the caches that keep
one — the compact HOT images and the resolved-slot mini pages, both bounded by retained heap. No
frame cache can be capped on its own: `sirix.allocator.maxSize` sizes the one budget, where that
property applies (below).
`sirix.cache.recordPage` and `sirix.cache.recordPageFragment`, which sized these caches in earlier
versions, are removed, and startup fails when one of them is set. The
[memory-pool specification](../spec/MEM-memory-pool.md#requirements--step-2-one-frame-budget-in-the-buffer-manager)
owns these rules.

A cached complete HOT leaf keeps Java heap beside its 64 KiB frame, and that heap is not part of the
frame budget. `HOTLeafPage` estimates it as 4 KiB for the leaf itself, 128 bytes more while it keeps
a packed body, a little more for its prefix and partial-key arrays, and 144 bytes per side
reference: about 6.4 % of the frame for a leaf without side references, and about 13.5 % for one
with 32 of them. It grows with the number of leaves the cache holds, and proportional relief neither
counts nor frees it — only evicting the leaf does. At the default allowance the 13 GiB frame budget
admits about 212,992 leaves of that size, so an index-heavy workload that fills it with complete
leaves retains roughly 0.8 GiB of heap, and about 1.8 GiB if those leaves average 32 side references
each. Size `-Xmx` for that: the leaf cache has no bound of its own, and the allocator allowance is
the only setting over it, where that property applies (below).

The budget is not the caches' alone. Transient buffers (reads, serialization, commits, imports) and the
working memory of grouped scans (their group tables) are borrowed from the same allocator and counted by the
same budget; the `sirix_allocator_scratch_*` metrics report them. The compact-image pool behind native
compact HOT-leaf images also reserves slabs from this budget, and keeps them until the allocator shuts
down, so size the budget to fit them as well. The
[derived-memory contract](DERIVED_QUERY_CACHES.md) owns aggregation execution grants, derived-cache
allowances and the separate retained heap-cache envelope, including their override and disable controls,
and [its heap envelope](DERIVED_QUERY_CACHES.md#heap-envelope) owns the compact-image sizing rule.

One allocator, `FrameSlotAllocator`, serves all of it on every platform. The `sirix.allocator` property
once selected between it and two pool allocators, which are removed. It may be left unset or set to
`frame`; any other value, `pool` and `windowspool` included, stops the process at the allocator's first
use. Remove the property from launch scripts that still set it.

The allocator is process-wide. `sirix.allocator.maxSize` defaults to `16G`, accepts positive byte
counts or binary K/KB, M/MB and G/GB suffixes, and is limited to 1 TiB. Malformed, nonpositive and
overflowing caps fail with the property name and value. The first allocator initialization fixes
its allowance (subject to physical headroom); later persisted database requests cannot resize it,
and a mismatching request is logged with the effective allowance. Cache properties are read at
manager construction, so set them before any database or global cache access.

Where the property applies: it is the allowance of a database the process creates, and it is
persisted with that database; and it is the allowance of a process that initializes the allocator
before opening a database. A process whose first allocator use is opening an existing database gets
that database's persisted allowance, and setting the property does not change it. To read an
existing store under a different allowance, size the allocator before the store is opened — any
global cache access does it, `Databases.getGlobalBufferManager()` among them.

Recycled page frames can fund allocations in other size classes when the allocator would
otherwise refuse a reservation. Same-class reuse stays resident without an OS round trip. The
[memory-pool specification](../spec/MEM-memory-pool.md#requirements--step-1-frames-return-budget-across-classes)
owns transfer, platform-release and class-specific slot-relief semantics.

The legacy metadata byte estimate uses the same checked binary-unit parser; malformed, nonpositive
and overflowing values fail instead of falling back. Entry counts must be positive decimal integers.

The deprecated `sirix.cache.page` byte estimate and the long `PageCache` constructor translate
1,000 bytes to one entry, rounding down with a minimum of one. They do **not** measure or bound
retained heap bytes. `sirix.cache.page.max.entries` takes precedence over the byte property, which
takes precedence over the constructor estimate. The default remains 50,000 entries. An invalid
explicit entry count fails rather than silently restoring the default. Estimates that would exceed
2,147,483,647 entries also fail; use the explicit entry cap instead.

The frame caches take their size from the allocator allowance; metadata takes entry counts:

```
-Dsirix.allocator.maxSize=16G
-Dsirix.cache.page.max.entries=50000
```

Initial sizing log line (look for it in startup output):

```
INFO  io.sirix.access.Databases - Initializing global BufferManager with effective allocator allowance: 17179869184 bytes
INFO  io.sirix.cache.BufferManagerImpl -   - Frame cache caps in bytes (0: none): RecordPageCache 0, RecordPageFragmentCache 0, HOTLeafPageCache 0, native HOTLeafFragmentCache 0
INFO  io.sirix.cache.PageCache - PageCache created with maxEntries: 50000
```

Arena lifetime is also a startup policy: HotSpot uses `shared` (explicit close); native images
use `auto` (GC reclamation, for Vector API compatibility). `sirix.arena.strategy=global` and
`sirix.mmstorage.skipArenaClose=true` require `sirix.diagnostics.allowUnsafeLifetime=true`.
These retain native memory until process exit and are unsupported in production. Changing the
properties later cannot change ownership of live arenas.

The query path-summary thresholds are independent: `org.sirix.xquery.optimize.child.threshold`
defaults to `100000`, and `org.sirix.xquery.optimize.descendant.threshold` defaults to `-1`.
An existing child-only override now affects children only; set the descendant property explicitly
to apply a threshold there too.
`org.sirix.xquery.optimize.min.node.number`, by default `0`, is the number of nodes below which paths over a JSON
document are scanned instead of read through its indexes. It does not govern an equality with a whole number over all
elements of an array. All three are read once, when the query classes are loaded.

REST startup forwards its arguments to the Vert.x launcher. Supply the verticle and a portable
operator-owned configuration path, for example `io.sirix.rest.SirixVerticle -conf /etc/sirix/config.json`.

---

## 5. Native libraries

### `libsirix_lz77.so`

The bundled Linux x86_64 library contains the native LZ77 decoder. It is
embedded at `/native/linux-x86_64/libsirix_lz77.so`. `NativeCodecLibrary`
loads it once per process when the LZ77 decoder is first requested. Staging uses a content-addressed filename
under `${java.io.tmpdir}/sirix-native-${user.name}`, trying the same directory
under `${user.home}` if staging in the temp directory fails. Publication never
rewrites a library already mapped by another process.

- **If present:** ~1.8× decompression throughput versus the pure-Java fallback
  (measured on a 29 KB string region: 5,637 MB/s native against 3,145 MB/s in
  Java). Region decompression is the single largest term in a cold column scan.
- **If absent or platform mismatch:** falls back to `SirixLZ77Codec` pure-Java
  decoder, which is correct but slower.
- **Override:** `-Dsirix.lz77Codec.native.disable=true` forces pure-Java LZ77 for
  A/B testing. LZ4 uses the separate system library and is unaffected.

The `.so` is **not** committed; the build compiles it **by default** into
`src/main/resources/native/linux-x86_64/` so it lands in the JAR. It needs `gcc`
on `PATH` and is skipped with a log line when `gcc` is missing (the Docker deploy
image has none), so a build without a C toolchain still succeeds and simply ships
a JAR whose runtime uses the pure-Java decoder. Opt out with
`-Psirix.nativeLz77.skip`, or rebuild on demand with
`./gradlew :sirix-core:buildNativeLz77`. It is compiled with portable `-O3` only:
`-march=native` would let a JAR built on an AVX-512 host die of `SIGILL`
elsewhere, which no runtime fallback can catch, and it measured within noise.

### LZ4 (FFM)

The default `FFILz4Compressor` invokes the system `liblz4.so.1` via FFM. On
modern Linux distros this is in `apt install liblz4-1` / `dnf install lz4` and
present by default. macOS: `brew install lz4`. Windows: build / install
`liblz4.dll`.

For read compatibility and write fallback when `liblz4` is unavailable, see
[the disk-format portability contract](DISK_FORMAT.md#5-pre-freeze-checklist-ranked-decide-before-first-user-data).
`FFILz4Compressor.decompressSegment` calls system `LZ4_decompress_safe` directly
when available and uses the bounds-safe Java LZ4 block decoder otherwise.
LZ4 decoding does not depend on `libsirix_lz77.so`.

---

## 6. OS-level requirements

| Setting | Value | Why |
|---|---|---|
| `ulimit -n` | ≥ 65,536 | Each storage engine reader holds an open file handle to the resource; a busy server with hundreds of concurrent transactions will exceed the default 1024. |
| `vm.max_map_count` | ≥ 262144 | MemorySegment-backed allocations + memory-mapped file I/O can use many mappings. |
| Huge pages | Optional; configure host support before requesting `-XX:+UseLargePages` | See [GC](#gc) for the Gradle test setting; huge pages are not enabled by default in the JVM or Docker command. |
| Disk | local NVMe SSD strongly preferred | Sirix's read path is page-random; spinning disks are roughly 100× slower per page read. |
| Filesystem | ext4 or xfs | btrfs and ZFS work but add their own copy-on-write layer that interacts oddly with Sirix's CoW page format. |
| Time source | NTP-synced | Keeps commit times close to real time; clock regression handling follows [TXN-310](../spec/TXN-transactions-durability.md#txn-310--strictly-increasing-commit-timestamps). |

---

## 7. Observability

The `sirix-rest-api` server exposes Prometheus-format metrics at `GET /metrics`
via [Micrometer](https://micrometer.io). Wired in
`bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/MetricsHandler.kt`.

### HTTP-level metrics

| Metric | Type | Labels | Notes |
|---|---|---|---|
| `http_request_duration_seconds` | Timer | method, path, status | per-request latency histogram |
| `http_requests_total` | Counter | method, path, status | request rate |
| `http_active_requests` | Gauge | — | in-flight requests |

### Sirix-internal metrics

Bridged into the same Prometheus registry via `SirixMetricsRegistry` (no
dependency from `sirix-core` to Micrometer). Embedders calling
`MetricsHandler.install(router)` on the REST API get these for free; standalone
embedders can wire the same gauges into their own registry by implementing
`SirixMetricsRegistry.Bridge`.

| Metric | Type | Source |
|---|---|---|
| `sirix_record_page_cache_hits_total` | counter | `ShardedPageCache` |
| `sirix_record_page_cache_misses_total` | counter | `ShardedPageCache` |
| `sirix_record_page_cache_evictions_total` | counter | `ShardedPageCache` |
| `sirix_active_node_read_only_transactions` | gauge | `TransactionMetrics` |
| `sirix_active_node_read_write_transactions` | gauge | `TransactionMetrics` |
| `sirix_node_read_only_transactions_opened_total` | counter | `TransactionMetrics` |
| `sirix_node_read_write_transactions_opened_total` | counter | `TransactionMetrics` |
| `sirix_record_page_cache_size_bytes` / `_max_bytes` | gauge | `BufferManagerImpl`; `_max_bytes` is the cap, `0` while the cache has none (§ 4) |
| `sirix_record_page_fragment_cache_size_bytes` / `_max_bytes` | gauge | `BufferManagerImpl`; `_max_bytes` as above |
| `sirix_hot_leaf_page_cache_size_bytes` / `_max_bytes` | gauge | `BufferManagerImpl`; `_max_bytes` as above |
| `sirix_allocator_physical_memory_bytes` | gauge | the active allocator (`Allocators.getInstance()`) |
| `sirix_allocator_scratch_lent_bytes` / `_idle_bytes` | gauge | `ScratchStats`: scratch buffers lent now / kept resident for the next borrow |
| `sirix_allocator_scratch_requested_bytes_total` / `_rounded_bytes_total` | gauge (cumulative total) | `ScratchStats`: bytes borrows asked for / were served with |
| `sirix_allocator_scratch_acquisitions_total` / `_created_total` / `_reclaimed_total` | gauge (cumulative total) | `ScratchStats`: borrows served / buffers given fresh backing / backing returned |
| `sirix_allocator_scratch_refused_total` / `_refused_bytes_total` | gauge (cumulative total) | `ScratchStats`: borrows the budget had no room for |

Still on the production-readiness backlog: commit-queue depth and GC pause
attribution. For these, use JFR (`-XX:StartFlightRecording`) plus the Sirix
logback appender at `INFO` level.

For the embedded-library use case (no REST), Sirix logs cache initialization,
storage allocator decisions, and ClockSweeper progress at INFO. Logger names:

- `io.sirix.access.Databases` — startup, BufferManager init.
- `io.sirix.cache.BufferManagerImpl` / `io.sirix.cache.ShardedPageCache` — cache lifecycle.
- `io.sirix.cache.ClockSweeper` — eviction sweeps of the caches that have a cap (PostgreSQL bgwriter
  pattern); the uncapped frame caches have no sweeper (§ 4).
- `io.sirix.cache.FrameSlotAllocator` — off-heap allocator events.
- `io.sirix.access.Databases$Databases` — close/cleanup warnings.

---

## 8. Backup and restore

See [Backup & Restore](BACKUP.md) for the backup API and CLI, online-backup
prerequisites, cold copies, filesystem snapshots and restore verification.

A point-in-time recovery is possible via Sirix's revision system: open the
resource at the desired revision number or timestamp via
`session.beginNodeReadOnlyTrx(revision)` /
`session.beginNodeReadOnlyTrx(Instant)`. No external tool needed.

---

## 9. Supported workloads

| Dimension | Supported | Notes |
|---|---|---|
| **Document model** | JSON, XML | one or the other per resource; no mixing |
| **Document size** | up to 64 KiB per LZ77 block, unlimited overall | LZ77's 16-bit offset caps the back-reference window; documents larger than 64 KiB fall back to a literal-only token stream (no compression) |
| **Page size** | 256 KiB ceiling | all in-memory page buffers use this as the practical max |
| **Concurrency** | one owning process per database; many concurrent readers and exactly one writer per resource | an OS file lock excludes other processes; handles at one canonical path share storage and committed state, with a `Semaphore(1)` per resource path — see §10.1 |
| **Bitemporality** | system-time (revisions), valid-time (configurable paths via `validTimePaths`) | both queryable via `jn:all-times`, `jn:open-bitemporal`, `sdb:timestamp`, `sdb:valid-from` |
| **Versioning strategies** | FULL, INCREMENTAL, DIFFERENTIAL, SLIDING_SNAPSHOT | choose at resource creation; `SLIDING_SNAPSHOT` is the production default |
| **Indexes** | name index, path index, CAS index | creation and storage: [README indexes](../README.md#indexes) |
| **Query language** | JSONiq via Brackit; XQuery via Brackit | the cost-based optimizer (M1–M5) is wired in for JSONiq |

---

## 10. Known limitations and operational caveats

1. **One owning process per database, one writer per resource.** Opening a
   database acquires an exclusive OS lock with `FileChannel.tryLock()` on its
   `.lock` file. The file is created with the database and recreated on open if
   absent. Another process's open throws `SirixDatabaseLockException`, naming
   the canonical database path. This applies to every open, including one used
   only for reads; concurrent opening from separate processes is unsupported.
   Ownership lasts until the last database handle and shared backend close
   successfully. If session or backend cleanup fails during close or removal,
   ownership is retained; address the failure and retry the failed close or
   removal. The file remains after close: only a held lock excludes an opener, and the OS
   releases it when an owner exits or crashes. Do not delete `.lock` to unlock
   a database.

   Handles opened in one JVM at the same canonical path share one database
   backend. Their resource sessions retain each handle's user and transaction
   lifetime while sharing storage, committed revisions and index-catalogue
   state. New readers and writers see commits through either handle; existing
   readers retain their pinned revision. Closing one handle closes its sessions
   while other handles remain usable. While its close is running, that handle
   rejects new resource creation and resource-session admission. A failed close
   can be retried on the same handle. Removing a database force-closes its local
   handles before deleting its files; the canonical path remains reserved until
   the ownership channels close, preventing competing local lock acquisitions.
   The process-wide `WriteLocksRegistry` still supplies the `Semaphore(1)` per
   resource path. A second
   `beginNodeTrx()` on a resource with an active writer throws after a 5-second
   `tryAcquire` timeout. Plan for serialised writes; do batch ingestion in one
   writer.

2. **Brackit dependency.** Source builds consume the released Maven Central
   artifact `io.sirix:brackit:1.0-alpha10`, as declared in
   [`libraries.gradle`](../libraries.gradle). Published Sirix artifacts may
   declare a different Brackit version; inspect their POM. A release build
   refuses SNAPSHOT dependencies
   ([`release-dependencies.gradle`](../gradle/release-dependencies.gradle)).

3. **Storage upgrades.** Follow the
   [format baseline and export/import policy](../spec/FMT-disk-format.md#fmt-401--10-format-baseline).

4. **Auto-commit features are in flight on multiple branches**
   (`feature/warm-auto-commit-v1`, `feature/async-auto-commit`,
   `feature/eager-serialize-gc-fix`). The `AfterCommitState.KEEP_OPEN_ASYNC_FLUSH`
   path on `main` now passes a basic round-trip test (3000 inserts crossing
   the auto-commit threshold, final commit + read-back). Runtime guards in
   `AbstractResourceSession.beginNodeTrx` reject misuse: `KEEP_OPEN_ASYNC_FLUSH`
   requires `FILE_CHANNEL` or `MEMORY_MAPPED` (both append through the
   file-channel writer) + count-based auto-commit, while
   `KEEP_OPEN_ASYNC_COMMIT` stays `FILE_CHANNEL`-only; the `AsyncAutoCommitTest`
   suite covers the happy paths on both backends, a sync-vs-async
   content-parity differential, and the fail-fast guards. The branch
   consolidation (merging the three feature branches' design improvements
   into one) remains a multi-session effort.

5. **Chicago-scale ingestion tests are `@Disabled`.** The reference 3.6 GB
   Chicago dataset is not in CI; large-scale ingestion regressions are caught
   manually by removing the `@Disabled` annotation and running locally on a
   machine with ≥ 16 GB RAM.

6. **Recovery test coverage.**
   The [marker recovery contract](#marker-recovery) also applies after in-process
   commit or cleanup failures. `NodeTransactionAbortLifecycleTest` covers marker
   failures, failed admission and retry; `AsyncFlushFailurePathTest` covers real
   prewrites and cache removal before offset reuse.
   [`CrashRecoveryTest`](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryTest.java)
   covers markers, orphan tails, torn beacons and recovery, including stale-forward
   secondary-beacon repair. The [file layout](DISK_FORMAT.md#1-files) owns
   beacon placement and revision-record geometry.
   [`CrashRecoveryOrderingTest`](../bundles/sirix-core/src/test/java/io/sirix/access/CrashRecoveryOrderingTest.java)
   verifies truncation precedes recovery reads.
   [`FaultInjectingWriterTest`](../bundles/sirix-core/src/test/java/io/sirix/io/fault/FaultInjectingWriterTest.java)
   exercises the Writer decorator's before/after failure points.
   [`CrashRecoveryInjectionTest`](../bundles/sirix-core/src/test/java/io/sirix/crash/CrashRecoveryInjectionTest.java)
   is an opt-in SIGKILL loop checking acknowledged revisions, full traversal and
   writer reuse. SIGKILL retains the OS page cache; it is not a power-loss test.
   [`PowerLossSimulationTest`](../bundles/sirix-core/src/test/java/io/sirix/crash/PowerLossSimulationTest.java)
   separately records writes and force barriers and materializes bounded, seeded
   lost/reordered/torn-write states (`-Dsirix.crash.run=true`).
   [`ExplicitRollbackCrashSimulationTest`](../bundles/sirix-core/src/test/java/io/sirix/crash/ExplicitRollbackCrashSimulationTest.java)
   covers crash instants during explicit rollback. These model-based tests
   complement process-crash coverage; they cannot prove that a device or
   filesystem honors durability barriers. See [the commit protocol and integrity
   limits](DISK_FORMAT.md) before relying on durability or corruption detection.

### Marker recovery

For durable storage, `log/.commit` can remain after a crash, failed commit, aborted
prewrites or failed teardown. Ordinary close preserves this signal; successful commit cleanup or
rollback removes it. For commits that succeed despite cleanup failure, see the
[`NodeTrx.commit()` contract](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java).
Do not delete it to bypass a failed admission.

When the marker or process guard requires recovery, ordinary node-bound and
standalone page writer admission establishes the marker before constructing
reader state, reads the validated uber beacon,
truncates to that revision, invalidates later index catalogues and clears only
that resource's caches. This ordering prevents reuse of aborted offsets while
stale pages remain cached. A failure after durable publication preserves the
published revision. The beacon protocol is owned by [DISK_FORMAT.md](DISK_FORMAT.md#1-files).

Recovery failures reject writer admission, name the marker and failing stage,
close the temporary backend and release temporary write ownership. This includes
backend-open failure and unsupported truncation; recovery is never silently
skipped for a durable backend. If a durability barrier failed, follow
[the unknown-outcome recovery procedure](#a-commit-with-an-unknown-outcome) before retrying;
otherwise, correct the reported cause and retry admission.
If marker creation itself fails, an in-process guard keyed by marker path and
persisted database/resource identity retains the obligation across session close;
admission must establish the marker before recovery can proceed. Successful
explicit resource deletion retires this guard. It does not replace a persistent
marker across process exit.

`IN_MEMORY` has no durable state to recover and never writes a `.commit` marker,
including after a failed commit or teardown. It does not retain a durable-recovery
admission guard; once the failed transaction releases ownership, another writer
can open. This exception is based on storage durability, not truncate support:
a durable backend that cannot truncate still refuses unsafe admission.

### A commit with an unknown outcome

When a force of a commit fails, or the commit fails after hardening started and before the commit
point is known to be crossed, the revision may or may not be on the device. The commit then throws
`CommitOutcomeUnknownException` with the candidate revision and its commit timestamp
([TXN-705](../spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry)).
This is not a failed commit:

- Do not retry it. The transaction and every other writer of the resource refuse to write, commit
  and roll back with an exception that names the same commit, and the failed force is never issued
  again, because a force that succeeds after one that failed proves nothing. Reads of published
  revisions keep working, and other resources are unaffected.
- `isRefusal()` tells the two cases apart. It is `false` for the transaction whose commit is in
  doubt. It is `true` for a writer that was refused because of that commit: it wrote nothing and can be
  repeated after the reopen. `getDatabaseName()` and `getResourceName()` say which resource it is.
- A timed auto-commit has no caller. Its failure is logged as an error, and the next operation of the
  transaction reports it; if that is the close, the close completes and then throws.
- Close the transaction, the session and the database. The close succeeds, forces nothing and keeps
  the `log/.commit` marker.
- Open the database again and call `ResourceSession.resolveCommitOutcome(revision, commitTimestamp)`
  with the two values of the exception. It answers `COMMITTED` or `NOT_COMMITTED`, which is what a
  reader of the reopened resource sees. Ask before writing again: the next commit after one that
  was not committed reuses the revision number.
- `COMMITTED` read from the operating system's cache could still be lost if the power fails. The first
  writer that is admitted after the reopen writes the revision's root again and forces it. If something
  outside the database depends on the answer, open and close a write transaction first, then ask.

```java
try {
  wtx.commit();
} catch (CommitOutcomeUnknownException unknown) {
  database.close(); // closes the session and the transaction; nothing is forced
  try (var reopened = Databases.openJsonDatabase(path);
      var session = reopened.beginResourceSession(resource)) {
    session.beginNodeTrx().close(); // recovers: the answer below survives a power failure
    if (session.resolveCommitOutcome(unknown.getRevision(), unknown.getCommitTimestamp())
        == CommitOutcome.NOT_COMMITTED) {
      // apply the changes again
    }
  }
}
```

Behind a layer that wraps failures, `CommitOutcomeUnknownException.findIn(failure)` finds the
exception. For interface-specific reports and history checks, see the
[REST schema](../bundles/sirix-rest-api/src/main/resources/openapi.yaml),
[MCP error contract](MCP_SERVER_DESIGN.md#labels-and-guarded-revert) and
[CLI exit statuses](../bundles/sirix-kotlin-cli/README.md#exit-status).

The outcome is resolved when the last user of the open database is gone. A server whose requests on
that database always overlap never reaches that point: the resource stays readable, refuses every
write, and its history carries `commitOutcome: "unknown"`. Stop the requests to that database for a
moment, or restart the server.

For failures in newly created or staged resources, see
[TXN-705, clause 5](../spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry):
the report becomes an ordinary failure only after successful removal.

`NodeTrx.truncateTo(revision)` whose force fails throws an ordinary unchecked exception, not a
`CommitOutcomeUnknownException`. The published revisions stay readable. From then on the transaction and
every other writer of the resource refuse to write with a `SirixIOException` that carries the first
failed force as its cause. Close the database and open it again. The resource then holds either all
revisions from before the call or only those up to `revision`; ask for the most recent revision number
and repeat the truncation if it is still needed.

The answer after a reopen comes from the files as the operating system returns them. If the
device itself lost data that an earlier, successful force had acknowledged, no answer of the engine
can be trusted; see [the commit protocol and integrity limits](DISK_FORMAT.md).

---

## 11. Quick-start: launch the REST API server

For the local Docker first run, see the [README](../README.md#time-travel-in-60-seconds).
For fat-JAR startup with or without Keycloak and the Docker Compose workflow, see
the [quickstart](QUICKSTART.md). Use this guide's [heap and GC guidance](#3-heap-sizing-and-gc-choice)
and [cache budgets](#4-cache-budgets) when sizing a production deployment.

---

## 12. Where to look when something is wrong

| Symptom | First place to check |
|---|---|
| `SirixUsageException: SirixDB needs the JVM option …` | Add that option (§ 2). |
| `NoClassDefFoundError: jdk/incubator/vector/Vector`, in 1.0.0-beta7 and older | `--add-modules=jdk.incubator.vector` is missing (§ 2). |
| `unsupported format version` on resource open | check the [format baseline](../spec/FMT-disk-format.md#fmt-401--10-format-baseline) for the version named in the error. |
| `OutOfMemoryError: Direct buffer memory` | raise `-XX:MaxDirectMemorySize` (§ 3). |
| `OutOfMemoryError: Java heap space` | raise `-Xmx`, OR lower the retained heap-cache envelope ([derived caches](DERIVED_QUERY_CACHES.md)); on index-heavy workloads also the heap that cached complete HOT leaves keep beside their frames, which grows with the frame budget and has `sirix.allocator.maxSize` as its only lever (§ 4). |
| Page cache hit rate < 50 % | compare the working set with the frame budget (§ 4); raise `sirix.allocator.maxSize`. |
| Long GC pauses | confirm ZGC is engaged (`-Xlog:gc*=info`); avoid G1 on heaps > 8 GB. |
| Slow LZ77 decompression | confirm `libsirix_lz77.so` extracted (look for `SirixLZ77NativeDecoder loaded` at INFO). |
| `No read-write transaction available` (5s timeout) | another writer of this resource, of any session of this JVM, stayed open for the whole wait: close it first (§ 10.1). Waiting writers get their turn in the order in which they began to wait ([TXN-105](../spec/TXN-transactions-durability.md#txn-105--waiting-for-the-writer-permit)). |
| Process-level slowdown after writer churn | check whether a writer was orphaned without `close()`; the deprecated `finalize`-based detector was replaced by Cleaner — leak warnings now appear at WARN with `NodeStorageEngineWriter FINALIZED WITHOUT CLOSE`. |
| Concurrent reader-open contention | `beginNodeReadOnlyTrx` builds its reader outside any lock but takes the session monitor to register it, so it queues behind the registration of a writer and `close()` on the same session, but not behind a writer that waits for its turn ([Inv 4c](formal-verification.md#4-abstractresourcesessionbeginnodereadonlytrx--registration-under-the-session-monitor)); if you see throughput plateau, profile with `jfr`. |

---

## 13. Project memory

For deeper context, see:

- `docs/ARCHITECTURE.md` — page format, versioning, transaction model.
- `docs/cost-based-optimizer-design.md` — JQGM, histogram selectivity, DPhyp.
- `docs/NATIVE_IMAGE.md` — GraalVM native-image build/deploy.
- `AGENTS.md` — internal developer expectations (explicit imports, HFT-grade
  hot path, etc.).
- `ROADMAP.md` — open work items and target order.

## Commit callbacks and lifecycle calls

See [Database hooks](hooks.md) for callback timing, lifecycle restrictions, notification timeout
configuration and retained-owner retry. Session cleanup is defined by
[ResourceSession.close()](../bundles/sirix-core/src/main/java/io/sirix/api/ResourceSession.java);
storage worker ownership is covered by the
[async ownership design](ASYNC_COMMIT_DESIGN.md#failure-and-teardown-ownership).
