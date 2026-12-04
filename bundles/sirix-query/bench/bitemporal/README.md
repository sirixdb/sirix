# Supply History 1 bitemporal benchmark

Supply History 1 (SH1) is a deterministic, reduced supply-contract workload for exact
bitemporal queries. It is an adaptation of temporal operator categories and supply-domain
ideas; it is not TPC-BiH, TPC-H, or an audited TPC result.

This kit establishes correctness before measurement. It does not contain a score, ranked
rounds, a native image, PGO, or a claim that either engine is faster. A later campaign must use
the repository's [measurement protocol](#measurement-protocol-boundary) and may find that XTDB wins.

## Logical model

All valid-time intervals are half-open `[from,to)` at exact UTC midnights. Day zero is
`2024-01-01T00:00:00Z`; day 366 is `2025-01-01T00:00:00Z`. Amounts are integer cents and all
query arithmetic must remain exact signed 64-bit arithmetic.

| Relation | Identity and payload | Initial interval |
|---|---|---|
| `contracts` | `id,pid,sid,cost,qty,grade` | `[0,366)` |
| `products` | `id,category,retail` | `[0,366)` |
| `suppliers` | `id,region,tier` | `[0,366)` |
| `epochs` | `id,epoch,ts` | immutable publication schedule |
| `days` | `id,day_no,ts` | immutable 366-day calendar |

There are 25 atomic logical publications, E0 through E24, at `day(15 * epoch)`. A PUT replaces
an identity's payload only within its interval, preserving/splitting outside pieces. A DELETE
removes only its interval. Adjacent equal pieces may coalesce. Sirix stores the three business
relations as revisioned JSON arrays with explicit `vf`/`vt`; XTDB uses native system and valid
time. Sirix also maintains the declared temporal aggregate indexes described below. Neither
adapter stores query-result fixtures or flattened system history.

Contract 1 is a public boundary fixture: E6 puts `[90,210)` at base cost +100, E12 puts
`[150,180)` at +200, E18 deletes `[160,170)`, and E20 puts `[164,168)` at +300. Random changes
are selected by the first eight bytes of SHA-256 over seed `20260920`; no runtime PRNG or map
iteration order affects the stream.

All five Sirix resources explicitly set `ResourceConfiguration.storeDiffs(false)`. The builder
default is `true`, which the first T100k attempt inherited; at commit time that default serializes
an update-diff sidecar. That attempt was stopped because each array position was then resolved by
its own walk over the array's left siblings, making publication work quadratic; the resolver has
since been made linear in the touched prefix — `docs/JSON_UPDATE_DIFFS.md` owns that behavior and
its bounds. The sidecars remain off here for reasons the fix does not change: they are not read by
any SH1 query, are not part of the revision or valid-time model being measured, and have no
corresponding XTDB work. They are therefore disabled as benchmark configuration, while ordinary
revision storage, custom commit timestamps, path summaries and VALIDTIME indexes remain enabled.
Any later correctness or timed result from this kit must explicitly disclose that diff-sidecar
storage is off.

## Tiers and capacity

| Tier | Contracts | Products | Suppliers | Events |
|---|---:|---:|---:|---:|
| `development` | 2,000 | 200 | 100 | 4,776 |
| `t25k` | 25,000 | 2,500 | 500 | 58,724 |
| `t100k` | 100,000 | 10,000 | 2,000 | 234,884 |

The development stream SHA-256 is
`bc0c819476a6ee4804ad246262ce223a04d044fcaf363b15e87d6bb542378fa2`; T25k is
`0d7a24032cf76152e1fbbb00f9972890a608c1a42470db3ab036b35d6f03c597`; T100k is
`fe3f025b5e143e75a6ec63badef4c2d830c91d1a0067cb41ba824a6e61f42c39`.

The original design used a 1.85-GiB combined planning cap. On 2026-09-20 the approved envelope
was raised, before target results were available, to 6 GiB per engine and 12 GiB for the complete
campaign, with a 20-GiB free-space floor. Both loaders enforce the applicable gates after every
publication. Input, databases, dependency cache, temporary files and outputs live only below
`/var/tmp/sirix-bitemporal` on ext4. Existing `/var/tmp/sirix-jsonbench-*` trees are never read or
modified by this kit.

T25k and the target T100k tier are complete: the independent oracle, Sirix and XTDB produced
byte-identical answers for all twelve queries at both scales. T100k uses the generic HOT repair at
commit `44fc2f4afe0194972a1899c315de1fe70b9a3da1` and the explicitly documented diff-sidecar
configuration above. The earlier validator-detected T100k failure and the intervening diagnostic
attempts remain in the evidence record; neither indexes, events nor query bodies were changed to
obtain the passing result.

## Queries and Sirix routes

The literal JSONiq bodies are in `BitemporalQueries.java`; the paired XTDB 2.1.0 SQL is in
`xtdb.clj`. Both adapters execute their `ORDER BY`, validate schema/integer/key order, materialize
raw results, and emit the same canonical TSV bytes.

| Q | Operator shape | Sirix serving route | strict end residual |
|---:|---|---|:---:|
| 1 | point belief at E24 | revision scan + half-open predicate | no |
| 2 | point belief at E12 | revision scan + half-open predicate | no |
| 3 | valid-range price extrema | revision scan + strict overlap | no |
| 4 | corrections, system-time self-join | VALIDTIME row masks + column-side row join and residual | no |
| 5 | one entity's publication history | revision scan per publication | no |
| 6 | grouped publication evolution | temporal aggregate, per publication | no |
| 7 | latest grouped exposure | temporal aggregate | no |
| 8 | supplier/grade distribution | temporal aggregate | no |
| 9 | supplier temporal join/group | VALIDTIME row masks + column-side hash join + group | no |
| 10 | interval-overlap product join | VALIDTIME range masks + projection join/group with distinct counts | no |
| 11 | daily temporal aggregation | temporal aggregate, per day | no |
| 12 | disappearance anti-join/group | VALIDTIME row masks + column-side key subtraction + projection group (fallback: [membership anti-join](../../../../docs/QUERY_MEMBERSHIP_OPTIMIZATION.md#plan-and-invariants)) | no |

Q4, Q6-Q9, Q11 and Q12 call `jn:open-bitemporal` directly, using its half-open validity
(`valid-from <= valid < valid-to`) without an additional strict end residual. Physical predicate folding, lazy evaluation, and dependency
requirements are documented in [Valid-time key slices](../../../../docs/VALID_TIME_KEY_SLICES.md).
Each business resource also declares a projection (column) index at E0 (`BitemporalProjections`), and
projection admission and fallbacks are specified in
[Index-routed row source](../../../../docs/INDEX_ROUTED_ROW_SOURCE.md).
The projection declares `vf`/`vt` as timestamps and payload fields as longs. Q10's range selection
and paired overlap comparisons follow
[Range intersections and joined overlap residuals](../../../../docs/VALID_TIME_KEY_SLICES.md#range-intersections-and-joined-overlap-residuals).
Contracts additionally declare temporal aggregates at E0 (`BitemporalTemporalAggregates`);
[the aggregate reference](../../../../docs/TEMPORAL_AGGREGATE_INDEX.md) owns their declarations,
maintenance and admission; [loader comparison controls](#loader-comparison-controls)
own declaration overrides. The grouped queries retain the
VALIDTIME row-mask and projection-group route when aggregate admission declines.

The loader consumes generated events through a reusable one-record window and
streams E0 JSON into the original single subtree insertion. It makes a single
forward pass and refuses a stream that departs from the generator's strict
`(epoch, table, id)` order or from the tier's exact event count above.
Retained interval state uses reusable native slabs owned by the load, with a
shared 512-MiB reservation limit across the three business relations; closing
the load releases them, including on failure. This is benchmark-harness state,
separate from the engine's retained state.

`BitemporalLoaderBudgetTest` measures replacement/read/write windows of
40,000 and 80,000 operations after an unmeasured warm-up and requires exactly
zero allocated bytes in every one of them. A regression control rejects equal
nonzero allocations in both window sizes, and another rejects a nonzero figure
in any single window.
The test prints every window's operation count and allocated bytes to the Gradle
console so CI can distinguish fixed overhead from growth with operation count.
Each window checks that half its operations insert an interval. One escaping
object in a whole 80,000-operation window must be counted, alone, and fail the
same budget; an escaping per-operation allocation control must produce a
positive slope and fail it too.
Canonical input parsing has its own exact zero-byte assertion on every pass
after the first.
Both budgets follow
[CONV-306](../../../../spec/CONV-conventions.md#conv-306--exact-zero-allocation-budgets):
they run in the JVM of `:sirix-query:bitemporalLoaderAllocationTest`, which has no
top-tier compiler, and fail in any other.

The loader emits `SIRIX_COMMIT` lines with epoch, resource, event count and
separate apply/commit milliseconds. For E1–E24, `apply_ms` excludes time spent
advancing the input reader, reported as `parse_io_ms`. E0 reports `apply_ms=0.0`
as a placeholder; its construction work is not timed there. `SIRIX_INPUT`
reports the consumed event count, cumulative `parse_io_seconds` and
`native_state_bytes` (reserved interval slabs and identity heads, including
reusable free slots, not engine memory). `SIRIX_LOAD seconds` now includes
streaming input, database creation and loading, close, sync and footprint
collection; previously input parsing preceded this timer.
`load_excluding_parse_seconds` subtracts the measured input-reader advances from
that total, not all harness work. Report harness gains separately from engine
gains when comparing loads.

Q1-Q3, Q5 and Q10 use explicit half-open or strict-overlap predicates. The Sirix runner refuses
to run when the persisted VALIDTIME definitions are absent and records the route and residual flag
in its manifest. The manifest's route labels describe declared query routes; they do not prove
which physical operator served a particular execution. Q12's membership route is described in the
linked implementation reference. The loader's business-key index configuration and physical routing
for eligible queries are documented in
[Runtime revision routing for CAS lookups](../../../../docs/RUNTIME_REVISION_CAS.md).

### Loader comparison controls

Commit-maintenance comparisons can override the loader's defaults through JVM
system properties on the JVM executing `BitemporalSirixLoadMain`. For the Gradle
loader task, command-scoped `JAVA_TOOL_OPTIONS='-Dsirix.bitemporal.versioning=INCREMENTAL'`
also reaches the forked loader JVM.

| Property | Effect on a fresh load |
|---|---|
| `sirix.bitemporal.versioning` | Selects the business resources' versioning by an exact [`VersioningType`](../../../../bundles/sirix-core/src/main/java/io/sirix/settings/VersioningType.java) enum name; unset retains the resource builder default. |
| `sirix.bitemporal.disableProjection=true` | Omits business-resource projection declarations and the dependent contracts temporal aggregates. |
| `sirix.bitemporal.disableBusinessKeyIndex=true` | Omits the contracts/products business-key CAS declarations. |
| `sirix.bitemporal.disableValidTimeIndexes=true` | Skips automatic VALIDTIME declarations for the business resources. |
| `sirix.bitemporal.disableTemporalAggregates=true` | Omits contracts temporal aggregates without disabling projections. |

All disable switches default to false. These controls change declarations, not
existing stores or query bodies. Disclose the selected versioning and index
configuration with comparison results: the query routes above describe the
default declarations, and the query runner refuses a store without VALIDTIME
definitions.

## Runtime prerequisites

- Sirix runs from this checkout on its configured JDK 25 toolchain.
- XTDB is exactly 2.1.0 on `/usr/lib/jvm/java-21-openjdk-amd64`.
- `pom.xml` resolves XTDB/Clojure dependencies into `/var/tmp/sirix-bitemporal/m2`; no jars are
  vendored in the repository.
- Python 3, Maven, GNU `time`, `cmp`, `du`, `findmnt`, Docker CLI and ext4 `/var/tmp` are required.

Prepare XTDB once:

```bash
bundles/sirix-query/bench/bitemporal/setup-xtdb.sh
```

## Reproduce an exactness run

The orchestrator accepts a tier and a fresh run name. It refuses to overwrite evidence:

```bash
bundles/sirix-query/bench/bitemporal/run-exactness.sh development dev-20260920
```

Equivalent explicit commands, shown for development, are:

```bash
ROOT=/var/tmp/sirix-bitemporal/dev-20260920
mkdir -p "$ROOT/input" "$ROOT/logs"

./gradlew --console=plain :sirix-query:bitemporalGenerate \
  "-Pbitemporal.args=development $ROOT/input"

python3 bundles/sirix-query/bench/bitemporal/oracle.py \
  --tier development --events "$ROOT/input/events.jsonl" \
  --out "$ROOT/oracle" --cross-check-intervals

./gradlew --console=plain :sirix-query:bitemporalSirixLoad \
  "-Pbitemporal.args=development $ROOT/input/events.jsonl $ROOT/sirix"

bundles/sirix-query/bench/bitemporal/run-xtdb.sh \
  load development "$ROOT/input/events.jsonl" "$ROOT/xtdb"

./gradlew --console=plain :sirix-query:bitemporalSirixRun \
  "-Pbitemporal.args=$ROOT/sirix $ROOT/sirix-results"

bundles/sirix-query/bench/bitemporal/run-xtdb.sh \
  run "$ROOT/xtdb" "$ROOT/xtdb-results"

python3 bundles/sirix-query/bench/bitemporal/compare-results.py \
  --oracle "$ROOT/oracle" --sirix "$ROOT/sirix-results" \
  --xtdb "$ROOT/xtdb-results" --out "$ROOT/exactness.json"
```

The query commands reopen closed stores. XTDB startup explicitly waits until all 25 committed
transactions are visible; this is essential because node construction may return before replay has
indexed the log tail. The XTDB adapter preserves a primary load or query exception if node close
also fails, attaching the close failure as suppressed instead of masking the actionable cause. The
comparator invokes `cmp` for every Q1-Q12 pair and reports the first differing row. SHA-256 is an
integrity aid, never the equality decision. Development additionally replays a second interval-list
oracle and compares every dense `(epoch,table,id,day)` cell.

Run the fast kit tests with:

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest \
  bundles/sirix-query/bench/bitemporal/test_bitemporal_protocol.py
./gradlew :sirix-query:spotlessCheck :sirix-query:test \
  --tests io.sirix.query.bench.bitemporal.BitemporalCanonicalizerTest
```

## Measurement protocol boundary

This exactness runner is intentionally not the timed head-to-head. Before later scoring, freeze the
event hash, query hashes, engine revision/version, index manifest and capacity tier; then use the
three-try paired rig, one heavy process at a time. Each timed try must use a new process,
include compile/prepare plus full canonicalization in its query timer, preserve raw and canonical
answers, verify cache eviction where claimed, and byte-match the oracle. Do not infer a performance
winner from the load facts or one untimed correctness execution in `evidence/`. A comparison of two
Sirix builds on this benchmark is judged by the timed acceptance rule and recorded in the results
ledger; [`../common/README.md`](../common/README.md) describes the run-length rule and recording.

## Recorded evidence

`evidence/2026-09-20/` records the exact commands, three-way proofs for development, T25k and
T100k, route assertions, resource facts and diagnostic provenance. The original T25k E11
prefix-rebuild failure and the original T100k E1 malformed structural splice are retained; generic
HOT repairs cleared both. A later T100k load inherited Sirix's default update-diff sidecars and was
stopped after diagnosing their quadratic sibling walk; the final, disclosed configuration disables
those unused sidecars for all five resources. The first XTDB T100k load then failed after E19, but
its primary exception was masked by a close-time Arrow leak error. No external kill or OOM evidence
was found, so its cause remains unexplained; a fresh-store retry completed and supplied the passing
answers. None of these single executions is a timed head-to-head or supports a performance winner.
