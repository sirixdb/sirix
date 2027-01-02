# sirix-bench native image (GraalVM)

The `:sirix-query:nativeCompile` task builds a Graal native image for
`io.sirix.query.bench.ScaleBenchMain` → `bundles/sirix-query/build/native/nativeCompile/sirix-bench`.

## Toolchain

The native build is pinned to **Oracle GraalVM 25.6 GA** (`GRAALVM_VERSION` 25.6.5.1,
`JAVA_VERSION` 25.0.5.1) in `.github/workflows/gradle.yml`,
`.github/workflows/native-library-smoke.yml` and `.github/workflows/release.yml`.
`.github/workflows/native-library.yml` names no version: its pin step is
`tests/native/check_library.py pin --github-output "$GITHUB_OUTPUT"`, which writes the step output
itself and fails the step when the workflows disagree, and the libsirix check rejects a binary
built by another version
([NATIVE-503](../spec/NATIVE-embedded-c-api.md#native-503--pinned-toolchain-dependencies-and-cpu-target)).
It therefore follows the GraalVM **innovation** line, not the 25.0.x LTS line: Native Image on the
LTS line cannot build build-time-initialized, address-less FFM downcall handles
([oracle/graal#14860](https://github.com/oracle/graal/issues/14860)), which costs the io_uring
reader microseconds per Java-to-native call instead of nanoseconds. The innovation line has a
shorter support window, so this pin has to move forward with each innovation release.
Do not move it back to 25i5 (25.5.5.0.3): its Graal compiler miscompiles AES
([oracle/graal#15090](https://github.com/oracle/graal/issues/15090)), which 25.6 fixes.

For local native builds, select this toolchain with `JAVA_HOME` (or `GRAALVM_HOME` for
`tests/native/run-smoke.sh`). For Gradle, pass `-Dorg.gradle.java.home=<graalvm>` to pin the
builder JDK and check its `Java version` / `vendor version` banner. Exporting `JAVA_HOME`
alone is insufficient when an existing Gradle daemon supplies its own JDK; it can silently
use another toolchain and fail with `linkToNative`.

Standard I/O remains the 1.0 default, and io_uring remains experimental until it passes the
latency bar.

## libsirix shared library

`./gradlew :sirix-native:verifyNativeLibrary` builds `libsirix.so.0`, the JVM-free shared library
of the [NATIVE chapter](../spec/NATIVE-embedded-c-api.md#25-shared-library-build-artifact), and
checks the built file. It is a separate target: its options live in the module's own
`native-image.properties`, its CPU target is the portable `x86-64-v3` with CLMUL, and nothing below about
`sirix-bench` applies to it. Build, outputs and checks: [tests/native/LIBRARY.md](../tests/native/LIBRARY.md).

## Build modes

- `./gradlew :sirix-query:nativeCompile`
  default `quickBuild = true` (good enough for iterative dev).
- `./gradlew :sirix-query:nativeCompile -Pquick-build=false`
  full `-O3 -march=native` build. On this codebase/host (20 cores, GraalVM 25.0.3)
  both modes finish in ~2 min — the compile phase is only ~70-80 s because the
  reachable method count is modest; peak builder RSS ~6 GB.

The main-image builder heap defaults to `-XX:MaxRAMPercentage=65` (coexists with
a live Gradle daemon on a 31 GB host); the smoke-test builder defaults to
`-XX:MaxRAMPercentage=80`. Both accept `-Pnative.builderXmx=10g` to replace the
percentage with an explicit compiler heap cap when other agents/suites share the box.

Override the main class/image name to reuse this recipe for the write smoke:
`-Pnative.mainClass=io.sirix.query.bench.NativeWriteSmokeMain -Pnative.imageName=sirix-write-smoke`.

## Query configuration regression guard

Run `./gradlew :sirix-query:nativeSmokeTest` to verify the shipped native-image
configuration. `NativeImageBitemporalQueryTest` creates a small indexed temporal
database and executes SH1 Q1–Q12 twice, comparing each result with the generic
evaluator. Q4 must use the routed masked-column join, which exercises Caffeine's
generated weak-key weighted cache implementation. The test runs in the existing
native-image CI job; `nativeImageSmokeTest` runs the same corpus on the JVM.

Core's `reachability-metadata.json` owns the Caffeine node constructors, cache
factory fields and built-in resource serializer/handler registrations needed
without query/REST. Query-specific registrations extend that baseline; tracing
the query workload with `native-image-agent` alone does not establish core-only
coverage. Keep unrelated JVM instrumentation and benchmark output resources out
of the shipped metadata. Validate changes with the
[core/query shared-image smoke](../tests/native/README.md#corenativemetadatasmoke--nativenojvmsmoke-i2)
and the query native smoke above; a passing JVM test cannot detect missing
native reachability metadata.

## PGO (profile-guided optimization)

```bash
./gradlew :sirix-query:nativeCompile -Ppgo-instrument
./bundles/sirix-query/build/native/nativeCompile/sirix-bench 1000000 true 5   # produces default.iprof
./gradlew :sirix-query:nativeCompile -Ppgo=default.iprof
```

The `-Ppgo` build also passes `-H:CAIRegularCompilationCoverage=1.0` (Oracle GraalVM). By default
PGO compiles every unit outside the top 99.9 % of the profile mass as "cold" (economy configuration,
no inlining, GC slow-path allocation), and for the sub-millisecond queries that set has included the
parser, the AST rewrites and the tuple/ordering code, with membership changing by training run
(about 10 % on those queries between two trainings of the same classes). Full coverage runs them
20-30 % faster and makes two trainings agree within 1-3 %; the binary grows from 62 MB to 126 MB.

## Release binaries

A release attaches `sirix-cli-<version>-linux-x64.tar.gz` and
`sirix-rest-api-<version>-linux-x64.tar.gz`. What they must contain, where they are supported and
how they are tested is specified in [OPS-101 to OPS-104](../spec/OPS-operations.md). The
[release workflow](../.github/workflows/release.yml) builds each of them twice: instrumented, to
collect a profile, and then with that profile. The profile belongs to one commit and is never
stored or reused.

### Processor and virtual machine

An x64 binary, and `libsirix.so.0`, needs a processor that shows AVX2 and CLMUL. Every Intel processor
from Haswell and every AMD processor from Excavator on has both. A virtual machine shows its guest
only what its CPU type lists, and a type that is named after the level `x86-64-v3` can leave CLMUL
out, because the level does not contain it. Set the CPU type to `host`, or to `Haswell` or a later
model when guests must move between machines. In the guest this prints both words when it is right:

```bash
grep -m1 -owE 'avx2|pclmulqdq' /proc/cpuinfo
```

Otherwise `sirix-cli` and `sirix-rest-api` end with status 1 before they open a store, and write

```text
The current machine does not support all of the following CPU features that are required by the image: [CX8, CMOV, FXSR, MMX, SSE, SSE2, SSE3, SSSE3, SSE4_1, SSE4_2, POPCNT, LZCNT, AVX, AVX2, CLMUL, BMI1, BMI2, FMA, F16C].
Please rebuild the executable with an appropriate setting of the -march option.
```

The list is what the binary requires, not what is missing. With `libsirix.so.0` no runtime can be
created and the host process goes on. The jars have no such need: the JVM chooses its instructions
when it starts, so they are the way out where the CPU type cannot be changed.

The build adds CLMUL (`-H:CPUFeatures=CLMUL`) because without it GraalVM compiles
`java.util.zip.CRC32C` as a table loop instead of the processor's instruction. The choice is made
when the image is built. [`cpu_features.py`](../tests/native/cpu_features.py) checks the built files
([OPS-101](../spec/OPS-operations.md#ops-101--supported-platforms),
[NATIVE-503](../spec/NATIVE-embedded-c-api.md#native-503--pinned-toolchain-dependencies-and-cpu-target)).
An arm64 build needs no option.

**The training workload** is [`tests/release/train-profile.sh`](../tests/release/train-profile.sh).
It generates its input, 20,000 JSON products and 2,001 XML products, the same on every run, and
exercises the operations a user runs most:

| Operation | `sirix-cli` | `sirix-rest-api` |
|---|---|---|
| Store the JSON and the XML document | once each | once each |
| Seven JSONiq queries: filter, nested filter with projection, count, sum, group by, order by, array access | once each, one process per query | 20 rounds in one process |
| Full read | head and revision 2, XML head | depth 3 of a past revision and the XML document in each round, the head once |
| Insert, which commits a revision | once | once per round |
| Diff of two adjacent revisions | once | once per round |
| History | once | once per round |
| Revert to revision 1 | once | once |
| XML query with a value predicate | once | - |

Every command-line run writes its own profile and the image builder merges them, so start-up
weighs as much as it does for a user of the tool. A training step that fails, or that leaves no
profile, fails the build.

To build, pack and test a release binary locally, with the [toolchain](#toolchain) selected:

```bash
module=sirix-kotlin-cli binary=sirix-cli        # or: module=sirix-rest-api binary=sirix-rest-api
version="$(grep '^version=' gradle.properties | cut -d= -f2)"
build="bundles/$module/build/native/nativeCompile"
./gradlew ":$module:nativeCompile" -Ppgo-instrument
profiles="$(tests/release/train-profile.sh "$build/$binary" /tmp/sirix-profile)"
./gradlew ":$module:nativeCompile" "-Ppgo=$profiles"
tests/release/smoke.sh "$(tests/release/package-native.sh "$build" "$binary" "$version" /tmp/sirix-release)"
```

The instrumented server image needs the most memory of these builds: its builder exhausts a heap of
8 GB and completes with 10 GB, which is what the release passes as `-Pnative.builderXmx=10g`.

## Arena blocker — RESOLVED (`io.sirix.io.SharedArenas`)

The write path is now native-clean. `MMStorage` (and the `ProjectionIndexHOTStorage`
scratch) used to map each generation into an `Arena.ofShared()` and `close()` it on
remap/teardown; closing a shared arena in a native image requires
`-H:+SharedArenaSupport`, which **GraalVM 25 cannot combine with the Vector API**.
`SharedArenas` routes all shared-access arena creation through a pluggable strategy:
`Arena.ofShared()` + explicit close on HotSpot (unchanged, deterministic unmap),
`Arena.ofAuto()` in a native image (same cross-thread access semantics, GC-reclaimed,
`close()` is a no-op). The full create/shred/commit/reopen/append-remap/time-travel
lifecycle passes in a native image — see `NativeWriteSmokeMain` (`:sirix-query:writeSmoke`
on the JVM, or build natively with `-Pnative.mainClass=io.sirix.query.bench.NativeWriteSmokeMain`).

The ownership restriction on `SharedArenas.close(Arena)` is documented on
[`SharedArenas.close`](../bundles/sirix-core/src/main/java/io/sirix/io/SharedArenas.java).
`ConfinedWriterArenaStrategyTest` runs in the `sharedArenaSharedStrategyTest`,
`sharedArenaAutoStrategyTest`, `sharedArenaDiagnosticGlobalTest` and `sharedArenaDiagnosticSkipTest`
forks, asserting the selected strategy and deterministic confined-arena release in every fork.

Run the bounded native-image-policy lifetime harness without building another image:

```bash
./gradlew :sirix-core:confinedWriterArenaLeakCheck
```

The task sets `-Dsirix.arena.strategy=auto`, the native-image default, and a 128–256 MiB JVM heap.
`ConfinedWriterArenaLeakHarness` rejects other policies. It creates and releases 4096
serializer-local confined writer tables, each containing a 64 KiB native payload. It retains every
payload handle, asserts that each scope is closed immediately after release, and checks zero live
payload bytes after all cycles. Its output reports cumulative allocated bytes and retained payload
bytes for the pull request. This checks the arena ownership contract directly, without relying on
GC or noisy RSS measurements;
it exercises the native-image arena policy on the JVM, rather than claiming an image execution.

See [Cache budgets](operations.md#4-cache-budgets) for startup lifetime policy and the
restrictions on diagnostic overrides. The native-image `auto` default remains supported.

### Why not `-H:+SharedArenaSupport` (GraalVM 25.0.3 matrix, reproduced)

| Build/run config (GraalVM 25.0.3, Vector API reachable) | Outcome |
|---|---|
| `-H:+SharedArenaSupport` **and** `-H:+VectorAPISupport` | build **rejected** up front: `Error: Support for Arena.ofShared is not available with Vector API support. Either disable Vector API support ... or replace usages of Arena.ofShared with Arena.ofAuto` |
| `-H:+SharedArenaSupport`, no `-H:+VectorAPISupport`, vector classes reachable | build **crashes** during `[6/8] Compiling`: `GraalError: ... AbstractLayout.varHandleInternal was not inlined and could access a session` at `SubstrateOptimizeSharedArenaAccessPhase.cleanupClusterNodes(:772)` (identical on 25.0.1 and 25.0.3) |
| `Arena.ofShared()` + `close()`, no `-H:+SharedArenaSupport` | builds; at **run time** the *close* throws `UnsupportedFeatureError: Support for Arena.ofShared is not active` — creation/mapping/cross-thread reads all succeed, only `close()` is gated |
| `Arena.ofShared()` **without** `close()`, no flag | works, but leaks the mapping every remap — rejected in favour of `Arena.ofAuto()` |
| **`Arena.ofAuto()`, no flag, `-H:+VectorAPISupport`** (current) | **works** — native write smoke passes (~50 ms), SIMD kernels keep AVX codegen |

The restriction is on shared-arena **close**, not creation; since the SIMD kernels are
non-negotiable for query speed we keep `-H:+VectorAPISupport` and drop the shared-arena
close instead (exactly what the builder's own error message recommends).

## Measured: native vs JVM (GraalVM 25.0.3, `-O3 -march=native`, no PGO)

Apples-to-apples: shred a 1 M-record DB **once**, then run the 9-query
`ScaleBenchMain` workload against that same on-disk DB on both runtimes
(`-Dsirix.db=<dir>`), so only query execution differs. Both use the columnar
`SirixVectorizedExecutor` over `jdk.incubator.vector` (AVX on both). Build:

```bash
# full -O3 -march=native (quickBuild=false); cap the builder heap on a shared box
./gradlew :sirix-query:nativeCompile -Pquick-build=false -Pnative.builderXmx=10g
DB=/tmp/sirix-perf-db
./bundles/sirix-query/build/native/nativeCompile/sirix-bench -Dsirix.shredDbPath=$DB 1000000 true 0   # shred once
perf stat -- ./bundles/sirix-query/build/native/nativeCompile/sirix-bench -Dsirix.db=$DB 1000000 true 30
```

### Warm steady-state (reuse DB, 30 iters) — native wins 7–17×

| query | JVM avg | native avg | factor |
|---|---|---|---|
| filterCount | 0.630 ms | **0.037 ms** | 17× |
| groupByDept | 0.323 ms | **0.067 ms** | 4.8× |
| sumAge | 0.300 ms | **0.028 ms** | 11× |
| avgAge | 0.191 ms | **0.029 ms** | 6.6× |
| minMaxAge | 0.262 ms | **0.049 ms** | 5.3× |
| groupBy2Keys | 0.282 ms | **0.096 ms** | 2.9× |
| filterGroupBy | 0.155 ms | **0.086 ms** | 1.8× |
| countDistinct | 0.092 ms | **0.060 ms** | 1.5× |
| compoundAndFilterCount | 0.128 ms | **0.065 ms** | 2.0× |

`perf stat` deltas (whole 30-iter run): native retires more of its work
(`tma_retiring` 71 % vs JVM 53 %), runs at higher IPC (3.18 vs 2.90 core),
and has a lower branch-miss rate (0.05 % vs 0.51 %) — no deopt guards, no
tiering, fully-hydrated data. This is the headline native query win and it
holds **even though predicate codegen falls back** (below).

### The runtime-codegen-fallback loss (the real native cost)

`SirixVectorizedExecutor.compileToClass()` JIT-emits a specialised
`BatchPredicate` class per distinct predicate via
`MethodHandles.Lookup.defineHiddenClass`. **A native image cannot define
classes at runtime**, so the first call of every distinct predicate throws

```
UnsupportedFeatureError: Classes cannot be defined at runtime by default
when using ahead-of-time Native Image compilation.
Tried to define class 'io/sirix/query/scan/SirixBatchPred$1'
```

and the executor falls back to the **interpreted** op-array predicate
(`evalCompiledBatch`). Correctness is identical, and *warm* the interpreter is
actually faster than the JVM's compiled predicate (above). But on a **true cold
first query** (`-Dsirix.noWarmup=true`, iter 1) the interpreted full-scan over
freshly page-faulted mmap data, with no JIT to amortise, is far slower than the
JVM:

| query (cold iter-1, no warmup) | JVM | native | note |
|---|---|---|---|
| filterCount (first predicate query) | 11.9 s | **43 s** | cold mmap hydrate + interpreted predicate |
| groupByDept | 1.48 s | 13.6 s | |
| sumAge | 0.29 s | 4.7 s | |
| avgAge / minMaxAge (pure aggregate, no predicate codegen) | ~1–2 ms | **~0.1 ms** | native already optimal — no fallback on this path |

So the earlier "cold iter-1 → 0.22 ms, 4000×" claim only held with a covering
**projection index** (`-Dprojection=true`, the `ProjectionIndexByteScan` path),
which sidesteps predicate codegen entirely — not the default generic predicate
path measured here. **Cheap mitigation applied:** `COMPILED_PREDICATE_ENABLED`
now defaults off in a native image (`SirixVectorizedExecutor`, gated on the
`org.graalvm.nativeimage.imagecode` property), so we skip the doomed classfile
build + throw/catch on the first call of each predicate and the noisy stderr
dump; the result is unchanged. The real fixes are larger and out of scope here:
emit the predicate variants at **build time** into static fields
(`--initialize-at-build-time`), or always use the projection-index scan for
predicate-bearing queries in native images.

### Ingest regression (unchanged): native shred ~8× slower

Native shred measured here: **25.4 K rec/s** (1 M records), vs JVM **~200 K
rec/s**. Profile (prior `perf stat`, 200 K records) showed IPC 3.74 but
`CPUs utilized = 1.72 / 20`: the Gson `JsonReader` tokenizer is effectively
single-threaded and native-image's per-thread tokenizer throughput is ~10×
below HotSpot tiered. Not compute-bound — it's serialization + single-thread.

**Pragmatic split: ingest on the JVM, query on native** — both share the
on-disk format specified in [DISK_FORMAT.md](DISK_FORMAT.md). A JVM-shredded DB queried
natively hits the same warm numbers above. Future levers: an AOT-friendly JSON parser (fastjson2 / a
record-shape-specific parser / simdjson) and parallel shred partitioning.
(**This split was largely unnecessary on the GraalVM 25.1-dev EA build
measured in the update below.**)

### Update — GraalVM 25.1-dev (EA): MemorySegment intrinsification closes most of the ingest gap

GraalVM commit `8edcbb77` ("Intrinsify MemorySegment.get/set before analysis",
2026-03-06) makes native-image intrinsify the scalar `MemorySegment` accessors
that HotSpot's JIT already intrinsifies. It was measured here on an Oracle GraalVM
**25.1-dev** EA build (`graalvm-jdk-25e1-25.0.3-ea.32`, 2026-06-16), and every
figure in this section comes from that build. A standalone scalar get/set
microbench goes **4466 ms → ~75 ms native (≈56×)** on it — native is now ~2× the
JVM instead of ~100×.

Re-measured on this codebase/host, same binary recipe (`-O3 -march=native`),
1 M records:

| ingest (shred 1 M) | rec/s | vs JVM |
|---|---|---|
| JVM (GraalVM 25.1-dev) | 110 K | 1.0× |
| **native, GraalVM 25.1-dev `-O3`** | **~90 K** | **~1.2× slower** |
| native, GraalVM 25.0.3 `-O3` | ~23 K | ~4.8× slower |

The native ingest penalty drops from **~4.8× → ~1.2×** (near parity). That a
*MemorySegment*-specific fix alone buys ~4× indicates the un-intrinsified scalar
accessor in the page-serialization **write path** was a substantial part of the
native ingest cost — not only the single-threaded Gson tokenizer the earlier
profile flagged. On that EA build a single native binary could ingest *and*
query with only a ~20 % ingest tax (was ~5×).

The warm analytical kernels above are **unchanged** — they are already
AVX-vectorized (Vector API) and never touched the slow scalar accessor.
**PGO did not help**: ingest stayed flat and the sub-ms query kernels *regressed*
(e.g. `filterCount` 0.053 ms `-O3` → 0.165 ms PGO) because the instrumented
profile is dominated by the ~28 s shred and mis-weights the microsecond kernels;
plain `-O3` is the better build here.

Caveat: the 25.1 line is no longer pre-release. GraalVM 25.1.3 reached GA on
2026-06-30, 25.2.4 on 2026-07-28, and GraalVM CE 25.3.4.1 on 2026-08-25. Whether
commit `8edcbb77` is in any of these shipped releases has **not been re-checked
here**, so the figures above describe the 25.1-dev EA build only. Re-measure
them before quoting them for a stable GraalVM. This intrinsification is a
separate matter from the build-time downcall-handle support that the next
section depends on.

## Segment handles are build-time constants

A `VarHandle` read compiles to a plain load only where the compiler sees the handle as a constant.
HotSpot C2 trusts every static final, so on the JVM a segment handle may live in any class. The image
builder folds only the static finals of classes initialized at build time: by configuration
(`--initialize-at-build-time`, which `native-image.properties` sets for `io.sirix.node.SegmentAccess`)
or by its simulation of the class initializer, which a logger, a counter or a system-property read
in the same class silently turns off. A segment handle held, or aliased, by a class the image
initializes at run time is invoked through the generic method-handle path on every read.

Measured on Oracle GraalVM 25 (`-O3 -march=native`, G1), one unaligned long read per row of a native
slab: 2.3 ns through a constant handle (own or aliased from a build-time-initialized class), 105 ns
and a boxed allocation per read through the alias of that same handle held by a run-time-initialized
class; HotSpot C2 reads every form at 0.5 ns. In the derived-cache campaign the dense join loops of
`SirixJoinedGroupAggregateExpr` (a run-time-initialized class) read their lanes through such an
alias and the native PGO image lost 44 % on t1M warm Q4 and 39 % on Q9 while the same classes won
36-41 % on C2; the kernels of `JoinKernels`, whose handle the builder had simulated into a constant,
won 8x natively on Q10 in the same image. The allocation showed first: twice main's heap per query
natively and less than main's on C2.

The same holds for memory layouts, and more strictly. `segment.get(layout, offset)` becomes a plain load
only when the layout is a constant while the builder parses the method. The JDK's layouts are, and so are
the fields of a class that is listed for build-time initialization. A layout that a class derives for
itself with `withOrder` is not, even when the class report calls the class `SIMULATED`: the results of a
simulated initializer arrive after parsing. Hot segment accesses therefore name the constants of
`io.sirix.node.LE` directly, and reverse the bytes of a big-endian value. `SegmentLayoutHoldersTest`
(`:sirix-core:test`) checks every class of the module for it; the
[write-up](postmortems/2027-01-native-checksum-layout-constants.md) lists what each form costs.

The rule: a segment `VarHandle` lives only in a class that a shared `native-image.properties` lists
for build-time initialization and that holds only constant access metadata. The configuration and
`SegmentHandleConstantsTest` own the permitted holders and their allowed fields. Join kernels
invoke a constant handle directly at their own bytecode (`JoinKernels.SLAB_LONG.get(...)`) rather
than through a helper method or a static alias of their own. The direct invocation matters on HotSpot
too: C2 compiles an inlined helper with the helper's process-wide type profile, which heap-array
segment reads elsewhere make bimorphic, so the kernel's reads carry a type switch and an out-of-line
call for the heap case (the helper form cost t250k warm Q10 60 % on C2 against the direct one).
Aggregation accessors instead keep an exclusively native segment profile; their access and debug
contracts are in [Derived query-cache memory](DERIVED_QUERY_CACHES.md#column-lanes).
`SegmentHandleConstantsTest` (`:sirix-query:test`) scans the query and projection packages for static
handles whose first coordinate is a `MemorySegment` outside the permitted holders, and checks the
holders against the shared configuration and constant-metadata contract. The build report
(`-H:BuildOutputJSONFile`, `--emit build-report`) shows the kind per class: a compiled `<clinit>`
means run-time initialization.

## Optional constant FFM adapters for optimized builds

The portable configuration initializes FFM downcall adapters at run time, because the GraalVM
25.0.x LTS line rejects build-time adapters with a `linkToNative` compilation error. Build-time
downcall handles need a GraalVM 25 **innovation** release 25.1.3 or later, which carries upstream
[oracle/graal PR 13309](https://github.com/oracle/graal/pull/13309), "Support build-time
initialization of downcall handles". CI uses the innovation release named under
[Toolchain](#toolchain); the adapters still require explicit opt-in on that toolchain. Keep
the run-time default on every toolchain, and do not add the adapters to the shared
`native-image.properties` build-time list: that list is also used by builds on the LTS line,
where it would fail the build.

An optimized main image can opt in with `-Pnative.preinitializeDowncalls=true`. This adds:

```text
--initialize-at-build-time=io.sirix.page.SirixLZ77NativeDecoder$DecodeCall,io.sirix.io.filechannel.PosixFadvise$AdviceCall,io.sirix.io.NativePageChecksum$ChecksumCall
```

The option is independent of the chosen main class, schema, query, storage contents, and PGO profile.
Only pure call-signature adapters are initialized early. Library loading, symbol addresses, file
descriptors, and allocator state remain runtime state. The smoke-test image retains its portable
configuration. Shell commands must single-quote the raw Native Image argument to preserve `$`.

This optimization was verified on GraalVM CE `25.3.4.1` and on the Oracle GraalVM 25.4 development
build (`25.4.4.1.1-dev`, Java `25.0.4.1.1`, compiler revision
`cb905c0ea0e868072ee525107e468ac2b5ff964d`), using `-O3`, G1 and the retained PGO profiles. Oracle
GraalVM `25.0.3` and `25.0.4` reject it with `linkToNative`. Earlier builds with the LZ77 and file advice
adapters preinitialized reproduced all five 100M JSONBench answers exactly and recovered the Q2/Q3
regression that the run-time adapters introduced: roughly 160 ms per Q3 query and 90-120 ms per Q2
query. This is ongoing call-path cost, rather than the 0.6-0.9 ms one-time adapter construction
(PR #1214, "Follow-up 2"). Treat the option as explicitly toolchain-dependent: validate that the
image builds and run the application's exactness checks before enabling it with another GraalVM
build. It is not enabled automatically by version string or by benchmark detection.

Follow the [builder-JDK setup](#toolchain) when enabling this option.

`NativeImageDowncallConfigTest` (`sirix-query`, part of the ordinary test task) keeps the build script
and the holder classes in step. The build script defines the argument once and hands the test what
Gradle evaluated, so it checks that the opt-in produces exactly one argument naming the holders
and the default produces none, that the main image initializes the holders early only when the
build asked for it, that the smoke-test image never does, that the property the build consults is
still the `-P` switch named above, that the argument names classes that exist and still hold nothing
but their call signature, and that no shared `native-image.properties` initializes a holder early.
Without that guard, renaming a holder would turn the option into a silent no-op, because Native
Image does not reject a name that matches nothing; with it, a rename that reaches only one side
fails the test instead. Only the argument quoted earlier in this document is unchecked prose — keep
it in step by hand. The test builds no image, so it **cannot** tell whether an image built with the
option is fast, or builds at all on a given GraalVM; only a timed run of a real image can.

## Core/query shared-library feasibility (I2)

`tests/native/run-smoke.sh all /absolute/evidence/directory` builds separate
core-only and query test libraries and drives them from C11 with an emptied
runtime environment. See [the test specification](../tests/native/SMOKE.md) and
[execution instructions](../tests/native/README.md#corenativemetadatasmoke--nativenojvmsmoke-i2).
These are private test entrypoints, not a public C ABI or a replacement for the
existing CLI/REST executable targets.

The [shared-image specification](../tests/native/SMOKE.md) owns the core-only
bootstrap checks, loader/exec oracles and teardown diagnostics.

Snapshot append/serialization pools expose an explicit terminal shutdown hook;
ordinary database close still retains the engine's bounded warm caches. I4 must
supply the complete terminal runtime owner and prove allocator release,
outstanding-handle refusal and repeated isolate cycles. Passing this
small C fixture is not full NATIVE-406 conformance or permission to hot-unload.

## Optional XXH3 page verification

When a verified FileChannel read brings in a page, Sirix checks the entire
stored image before it decodes any part of it. On 64-bit Linux, a process
can use an installed libxxhash for this step. The default remains Java.
For example, on a Debian x86-64 host with libxxhash installed, pass
`-Dsirix.io.xxhashLibrary=/usr/lib/x86_64-linux-gnu/libxxhash.so.0`
when launching the image. Use only a trusted, administrator-controlled
absolute path. Loading a library executes code before its output can be
checked. Never take this setting from a client or a database.

Build an optimized image with `-Pnative.preinitializeDowncalls=true`
on a supported toolchain as described above. That build setting alone
does not load a library. The property is read once on first use.
Before using the system implementation, Sirix compares it with the
Java result in every XXH3 length class, from a single byte through
the multi-stripe range. If the setting is absent, linking is
unavailable or the comparison fails, Sirix uses Java. The JVM can
also use the setting with native access enabled, though measurements
below give little reason to enable it there.

Only nonempty, direct, non-mapped buffers qualify. The linker receives
the segment covering position through limit exclusive and protects
its lifetime during the call. A mismatch still raises the original
corruption error. Writes, heap buffers, memory mappings, checksums on
disk and the page format remain unchanged. See
[FMT-202](../spec/FMT-disk-format.md#fmt-202--page-framing-and-checksum-scope).

### Historical string experiment

We measured this change with an experimental historical reader under
development for #1610. That reader and its fixture are separate from
the checksum change. These figures describe the combined build. They do not establish a
latency guarantee for other clients or the default configuration.

The fixture held 32 changing strings in each of 128 JSON revisions.
Each cold request opened a pin at the requested revision or prepared
a SQLite statement in an already open database. A warm batch reused
the latest pin or statement. The timer included consuming each value.
Application caches and OS file residency were cleared before every
cold request. The driver verified zero resident file pages and positive
physical input. No keys were prepared. Timing excluded eviction and
database open. The SQLite 3.45.1 C client used a WITHOUT ROWID table
with a primary key on node and time.

Four trials rotated process order for each runtime, with 9,600 cold
and 2,304,000 warm queries per mode. Warm entries are the medians of
batch percentiles over batches 41–48 of 12,000 requests. The two
updated modes used the same binary. All native builds used Oracle
GraalVM 25.6.5.1 and the same PGO profile. The JVM used C2 with the
Vector module. The system library was libxxhash 0.8.2.

| Runtime and reader | Open ms | Cold p50 µs | Cold p99 µs | Warm p50 ns | Warm p99 ns |
| --- | ---: | ---: | ---: | ---: | ---: |
| Native PGO, previous | 10.40 | 258.3 | 579.0 | 155 | 447 |
| Native PGO, Java checksum | 11.26 | 261.1 | 566.0 | 156 | 462.5 |
| Native PGO, system XXH3 | 9.04 | 213.2 | 503.2 | 155.5 | 427.5 |
| SQLite with native series | 0.69 | 228.6 | 626.0 | 738 | 891.5 |
| JVM, previous | 646.90 | 471.0 | 2,228.4 | 195 | 522.5 |
| JVM, Java checksum | 635.93 | 468.7 | 2,170.6 | 174.5 | 485 |
| JVM, system XXH3 | 638.38 | 476.5 | 2,142.2 | 177 | 479.5 |
| SQLite with JVM series | 0.68 | 279.3 | 690.0 | 991 | 1,211.5 |

The accelerated native reader had lower cold median and p99 than
SQLite in all four trials. The smallest median lead was 1.6 µs.
A second comparison pinned the driver and just these two engines
to one performance core. With a fresh random seed and another 9,600
cold requests each, Sirix measured 140.3 and 224.8 µs against 145.7
and 280.4 µs for SQLite. These comparisons concern point reads in
an open session. SQLite opened faster. Warm readings vary between
runs, so the small differences between Sirix warm results are not
a reliable speedup.

On the JVM the option slightly increased cold median latency. Even
the final 1,200 cold requests of each trial measured 371.6 and 797.9 µs
against 272.1 and 688.3 µs for SQLite. Keep Java checksums as the
default. All 28 Sirix copies retained the original two files and
matched their SHA-256 digests, with 548,864 data bytes and 65,536
revision bytes. That measures growth relative to Sirix's own baseline.
The corresponding SQLite fixture occupied 176,128 bytes.

With the option enabled, all 5 JSONBench answers, 43 ClickBench answers
and 12 Supply History 1 results matched their oracles. These checks
establish correctness on the tested fixtures. They do not measure
the speed of analytical queries.
