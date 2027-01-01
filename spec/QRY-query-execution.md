# QRY — Query execution: column-served predicated aggregates

Spec target: **1.0.0**. Chapter status: **Draft; maintainer decisions of 2026-11-28 folded in**.
Code baseline: sirix `321a718f63929166e8bcb9ccd3ddfabc20635e83`, brackit
`master` `e6515a9ffa0a9565db7baa024b1a9a9c42ec63c0` (28 November 2026).
[Conventions](CONV-conventions.md) define requirement status, evidence and conformance. Every
requirement below remains `proposed`, except QRY-701 and QRY-702, which are `partial` since
descendant-count step 2, QRY-801, which is `partial` since the implicit-revision resolver,
QRY-802, which is `partial` since the failed-query release, QRY-803 and QRY-804, which are
`partial` since the reader-ownership fix, QRY-805, which is `partial` since the kept-document fix,
QRY-806, which is `partial` since that release is bounded,
QRY-807, which is `partial` since the shell loads JSON,
QRY-808, which is `partial` since the one-argument forms work,
QRY-809, which is `partial` since a document node answers every step,
QRY-810, which is `partial` since both axes start at the element of an attribute,
and QRY-910, which is `partial` on the
exact scan.
The named sirix tests now have sources in
[the scan test package](../bundles/sirix-query/src/test/java/io/sirix/query/scan) and, for QRY-501
and QRY-502, [the budget test package](../bundles/sirix-query/src/test/java/io/sirix/query/budget).
Step-dependent checks stay **Planned** until the step that enables them lands:
[QrySteps](../bundles/sirix-query/src/test/java/io/sirix/query/scan/QrySteps.java) owns their step
enablement and forced-execution option, and test-source presence alone establishes no conformance.
For QRY-101 to QRY-103, the sirix tests check the consumed brackit build; brackit-local tests
remain planned. QRY-103's negative table, `interpreterObservations` and
`fixturesHoldTheirLocations` run without waiting for a landing step.
Tests are derived from this chapter by a separate test author before implementation (CONV-103).

## Scope

This chapter covers one route in the vectorized executor: aggregates over a conjunctive filter in
which a nested array-membership test appears next to boolean flags. The route answers them from a
page's in-page PAX regions (columns) without rebuilding the page's records. The shape it serves is

```
count(for $r in SRC where B and M return $r)
count(for $r in SRC where B and M return $r.N)
sum  (for $r in SRC where B and M return $r.N)
```

where `B` is zero or more boolean field tests, `M` is zero or more array-membership tests over a
path of one or more named object steps (`$r.user.tags[] = "admin"`), at least one of `B`/`M` is
present, and `N` is a direct field of the record, numeric for `sum`. QRY-101 defines the exact
set. The chapter also covers the brackit detection that hands this shape to the executor and
the fallback for everything outside it.

The chapter also covers the two query-side readers of stored descendant counts: the function
`sdb:descendant-count` (QRY-701) and the planner's size estimates (QRY-702). Their storage and
maintenance belong to FMT-501, CONF-110 and TXN-901 to TXN-908.

It also covers how every read path resolves a revision that a query does not name (QRY-801), the
engine side of the REST snapshot (REST-403), what the diff functions promise: the update script of
`xn:diff` and the session both diff functions borrow (QRY-901, QRY-902), and the temporal functions of
XML resources (QRY-910), whose records and paths belong to VER-402, VER-403 and CONF-112.

Last, it covers what a failed query releases in a session that outlives it, and what survives the
failure for the next query (QRY-802), how long that release may wait (QRY-806), and who owns every
reader a query opens: `jn:diff` (QRY-803) and the general rule behind it (QRY-804). It also says when
a document that a collection keeps may be answered again (QRY-805).

Out of scope: secondary indexes (CAS, path, name), the projection index and the question of
giving it a membership column (a separate specification, decision D3), group-by, order-by, string or numeric literals
compared with something other than `=`/`eq`, and every other query shape, which keeps its current
route.

**Terms.** *Interpreter*: brackit's generic FLWOR pipeline with vectorization off
(`sirix.query.autoVectorize=false`, or no executor installed). It is the only oracle in this
chapter. *Route*: the new column-served evaluation. *Record*: one item bound to `$r`, an
object that is a member of the source array. *Page*: one KeyValueLeafPage of the document index
(1024 node-key slots). *Serve*: a page's contribution is computed from its regions. *Page
decline*: the page's contribution is computed by the exact record-at-a-time path of the
executor instead. *Query refusal*: the executor returns no result (or throws
`VectorizedRouteRefusedException`) and the interpreter evaluates the whole query.
*Seam record*: a record whose nodes lie on more than one page.

## Background (informative)

Measured on 2026-11-27/28 on an i7-12700H (P-cores 0–11), GraalVM 25.0.3, 5,000,000 records of
Lemire's `simdjson_compressed_demo` corpus (812 MB NDJSON, records
`{"id","active","user":{"name","tags":[...]},"score","note"}`), loaded with the parallel
bulk importer (FULL versioning, path summary on):

| query | 1 thread | 12 threads |
|---|---:|---:|
| `sum(for $r in $d[] where $r.active and $r.user.tags[] = "admin" return $r.score)` | 5.50 s | 6.26 s |
| the same, interpreter only | — | 4.58 s |
| `count(for $r in $d[] where $r.active return $r)` (region scan, existing) | 0.27 s | 0.107 s |
| ClickHouse MergeTree, `sumIf(score, active AND has(user.tags,'admin'))` | 0.40 s | 0.105 s |

Expected answers: count 5,000,000, active 3,332,024, admin sum −2,273,353. Every route returned
them. The admin sum, the plain `sum(... where $r.active return $r.score)` and the nested
membership count incremented no served counter: they ran at about 1 µs per record.

Code reading of the baseline gives four reasons, and each one shapes a requirement below:

1. **Detection.** `VectorizedGroupByDetection.arrayContains` claims only
   `some $g in $r.F[] satisfies $g eq "lit"`, with `F` a *direct* field of the loop variable
   (`directLoopVarDerefField`). Neither the general comparison `$r.F[] = "lit"` nor a nested path
   `$r.user.tags` is claimed, so the query never reaches the executor (QRY-101, QRY-102).
2. **No predicated region sum.** Region kernels exist for predicated *counts*
   (`countPageFromRegions`: number, string, boolean, fused and tree plans) and for the
   *unpredicated* integral sum (`aggregateIntegralPageFromRegions`). A predicated sum always
   takes `parallelGenericPredicateAggregate`, which rebuilds every record.
3. **Record alignment with nested objects.** The fused kernels pair columns by record through
   `RecordOrdinalRegion.alignedLead`. It requires a field's slots to map to ordinals `0..m-1` in
   order. Ordinals number every *enclosing object* in first-appearance order, so a nested object
   such as `user` takes its own ordinal between two records (record 0 → 0, its `user` → 1,
   record 1 → 2, …). By code reading, the certificate then fails on every page of this corpus;
   no probe has confirmed that yet (QRY-302).
4. **The membership column route is opt-in.** `countArrayContainsFromRegions` is used only for a
   single, unconjoined `ArrayContains`, and only when `sirix.scan.arrayContainsColumnar=true`
   (`ARRAY_CONTAINS_COLUMNAR_ENABLED`, default `false`). Its Javadoc records ~43 % of pages served
   on the movie corpus, with the remaining declines undiagnosed (QRY-601).

## Requirements — detection (brackit)

### QRY-101 — Claimed shapes

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** brackit [VectorizedGroupByDetection.java] `extractPredicate`, `arrayContains`, `tryAnnotate`; brackit [PredicateNode.java]
- **Verified by:** **Planned:** sirix `NestedArrayMembershipDetectionTest` through the consumed brackit build; brackit-local counterpart: for each claimed form below, the annotated `PREDICATE_TREE`, `VECTORIZED_AGGREGATE`/`AGGREGATE_FIELD` or `VECTORIZED_COUNT` equals the expected value. For each form listed in QRY-103, no claim is made.
- **Evidence class:** doc-only
- **Gap/note:** Today only the `some … satisfies` form over a direct field is claimed.

The detector MUST claim, and represent as one `PredicateNode` tree, a `where` clause that is a
conjunction (`and`, parentheses allowed, conjuncts in any order, one or more `where` clauses) of
leaves of these two kinds:

1. **Flag test:** `$r.F`, the effective boolean value of a direct field: today's `BoolRef(F)`.
2. **Membership test** over a *member path* `P = p1 … pk` (k ≥ 1) of named object steps, each a
   plain `.name` deref with no array step, filter, descendant deref (`..`) or function between
   them, and a string literal `L`. Accepted forms, each with either operand order:
   - `$r.p1…pk[] = L` (general comparison `=`), and
   - `some $g in $r.p1…pk[] satisfies $g eq L` or `… satisfies $g = L`.

The surrounding expression MUST be claimed as follows:

- `count(for $r in SRC <where> return $r)` as the filtered count;
- `count(…)` or `sum(…)` with `return $r.N`, `N` a direct field, as the predicated aggregate.

`avg`, `min` and `max` are not claimed by this chapter. QRY-205 is reserved and MUST NOT be
reused.

Claims MUST keep today's strict-anchor rule: a predicated aggregate is claimed only when
`findSoundAnchorField()` finds a field. A membership leaf is false on every record that lacks
`p1`, so its anchor field is `p1`.

### QRY-102 — Representing a nested member path

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** brackit `PredicateNode` (sealed); sirix `SirixVectorizedExecutor` switches over it
- **Verified by:** **Planned:** sirix `PredicateNodeMemberPathTest` through the consumed brackit build; brackit-local counterpart: `ArrayContainsPath` keeps its path through `collectFields`, `excludesRecordsMissingField(p1)` is true, `excludesRecordsMissingField(pj)` for j > 1 alone does not make the leaf anchorable, equality and `toString` distinguish `["user","tags"]` from `["user.tags"]`. sirix compile of every exhaustive switch.
- **Evidence class:** doc-only
- **Gap/note:** Representation and landing order decided 2026-11-28 (D1).

The membership leaf MUST be a new permitted subtype of `PredicateNode`,
`ArrayContainsPath(List<String> path, String value)`. It carries the member path as an ordered,
immutable list of exact field names, with at least one step. `ArrayContains(field, value)`
MUST stay unchanged, and a depth-1 `ArrayContainsPath` MUST mean exactly what it means. A path
MUST NOT be encoded by joining names with a separator, because field names may contain `.` and
`/`. Two leaves are equal only if their paths are equal step by step and their literals are
equal.

Between brackit releases sirix consumes it as a moving SNAPSHOT, and `PredicateNode` is sealed. A new
permitted subtype or a changed record component makes exhaustive sirix switches fail to compile
when brackit publishes. The brackit change and the sirix change MUST therefore land so that sirix
`main` compiles at every published brackit snapshot. The landing order MUST be:

1. a sirix change that compiles against both the current and the new brackit, for example by a
   `default` arm in each exhaustive switch over `PredicateNode`, which refuses an unknown leaf;
2. the brackit change that adds `ArrayContainsPath` and its detection;
3. the sirix route.

### QRY-103 — Shapes that stay unclaimed

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** brackit `VectorizedGroupByDetection`
- **Verified by:** sirix `NestedArrayMembershipDetectionTest.unclaimedFormIsNotClaimed` (enabled): negative table for parseable forms. **Planned:** brackit-local counterpart.
- **Evidence class:** doc-only
- **Gap/note:** —

The detector MUST NOT claim a membership leaf for any of these forms. Each one either has
different semantics or raises an error the route would hide:

- a value comparison over the unboxed array (`$r.P[] eq L`): it is a singleton comparison and
  raises an error on an array with more than one element;
- `!=`, ordering operators, `every … satisfies`, or a negated membership (`not(…)`) outside the
  rules PredicateNode already applies to negation;
- an index or slice (`$r.P[[1]]`, `$r.P[1:2]`) instead of `[]`;
- a non-string literal, a variable or a computed right-hand side;
- a path step that is an array step (`$r.a[].b[]`), a descendant deref or a function call;
- a disjunction that contains a membership leaf, unless an executor declares decomposable
  support for this leaf kind (it does not today).

## Requirements — results

### QRY-201 — Result equality with the interpreter

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** sirix `SirixVectorizedExecutor` `executePredicateAggregate`, `executePredicateCount`; `VectorizedFallbackExpr`
- **Verified by:** **Planned:** `RegionPredicatedAggregateDifferentialTest`: every query in the QRY-202/203/204 corpus table runs with the interpreter and with the route. The serialized results and the error codes are compared exactly, and the served and declined counters (QRY-503) are asserted for each row. **Planned:** jqwik `RegionPredicatedAggregateProperty`: random documents over the same value domain (record count 0–3,000, so pages and seams vary) and random claimed queries; the property is equality with the interpreter.
- **Evidence class:** doc-only
- **Gap/note:** —

For every claimed query, the observable result with the route MUST equal the interpreter's
result on the same revision: the same item type (for example `xs:integer` against `xs:decimal`)
and the same value. Where the interpreter raises an error, the query MUST raise an error with
the same error code. The route meets this either by computing the same answer or by query
refusal, after which the interpreter's own evaluation produces the result or the error. The
route MUST NOT return a result for a query on which the interpreter raises an error.

### QRY-202 — Existential per-record semantics

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** new route kernel; record-path evaluator for nested member paths
- **Verified by:** **Planned:** `RegionPredicatedAggregateDifferentialTest` rows E1–E9; the sum rows assert the sum is unchanged when a matching record's array repeats the literal.
- **Evidence class:** doc-only
- **Gap/note:** —

A record satisfies a membership leaf exactly when at least one element of the array reached by
`$r.p1…pk[]` equals `L` under the interpreter's string equality, which is codepoint equality with
no normalization. Each record that satisfies the whole conjunction MUST be folded at most once,
whatever the number of matching elements. A sum MUST fold its `N` value once when present,
subject to QRY-203/204, and add nothing when missing. `count(… return $r)` MUST add one per
matching record.
`count(… return $r.N)` MUST add one when `N` is present, regardless of its value kind (including
`null`, strings, booleans, objects and arrays), and zero when `N` is missing. Counting a present
non-numeric value MUST NOT raise a numeric-type error. The corpus MUST cover:

| row | record |
|---|---|
| E1 | the literal once in the array |
| E2 | the literal twice or more in the same array |
| E3 | non-matching elements only; an empty array `[]` |
| E4 | `tags` missing; `user` missing; `user` an empty object |
| E5 | `tags` is the string `L` itself (not an array) |
| E6 | `user` is an array of objects that carry `tags` |
| E7 | an element that is a prefix, suffix or case variant of `L`; `L = ""`; a non-ASCII and an escaped `L` |
| E8 | an array of more than 1024 elements, so its elements span pages |
| E9 | the literal on no page at all; on exactly one page |

### QRY-203 — Missing, NULL and type-mismatch values

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** new route kernel; `checkedAggregateResult`, `MixedAgg`
- **Verified by:** **Planned:** `RegionPredicatedAggregateDifferentialTest` rows T1–T8, each in a record that satisfies the rest of the conjunction and again in one that does not. T4/T5 run `sum(… return $r.N)`, `count(… return $r)` and `count(… return $r.N)` separately: missing `N` contributes nothing to sum and zero to field count, every present T5 value contributes one to field count without error, and record count contributes one in both rows. Sum errors are compared with the interpreter's error codes.
- **Evidence class:** doc-only
- **Gap/note:** The interpreter's results for T2, T3 and sum in T5 decide the expected values. The recorded observations are owned by `RegionPredicatedAggregateDifferentialTest.observations` and checked by its enabled `interpreterObservations` test. The route must reproduce them, not a value chosen here.

The route MUST decide a record from columns only when the record's in-scope values have the
types it models: booleans under each flag path, string elements under each member path, and
integral numbers (QRY-204) under `N` for sum. `count(… return $r.N)` depends only on the presence
of `N`, not its value kind; `count(… return $r)` does not inspect `N`. A page holding any other
in-scope value MUST be declined for that page. If the record path cannot evaluate such a value
with interpreter semantics, the query MUST be refused. Type checks MUST look only at values that
the interpreter would evaluate:
a record that fails a flag test MUST NOT cause an error because of its `N` value. The corpus
MUST cover:

| row | value |
|---|---|
| T1 | flag field missing |
| T2 | flag field `null`, a string, a number, an object or an array |
| T3 | an array element that is a number, `null`, a boolean, a nested array holding `L`, or an object holding `L`, before the matching element and after it |
| T4 | `N` missing in a matching record (sum adds nothing; `count(… return $r.N)` adds 0; `count(… return $r)` adds 1) |
| T5 | `N` is `null`, a string, a boolean, an object or an array in a matching record (sum reproduces the interpreter's error; both count forms add 1 without error) |
| T6 | `N` a decimal (`1.5`) or a double (a shredder-typed double) in a matching record |
| T7 | the same field name nested elsewhere in the record (`user.active`, `user.score`, `profile.tags`) |
| T8 | records whose keys come in different orders (`tags` before `name`, `user` last, `active` after `user`) |

### QRY-204 — Numeric fold exactness

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** `MixedAgg` (`addLong`, `addLongBatch`, `addDecimal`, `result`), `requireOrderIndependentAggregate`
- **Verified by:** **Planned:** `RegionPredicatedAggregateDifferentialTest` rows N1–N3.
- **Evidence class:** doc-only
- **Gap/note:** The rule is today's predicated-aggregate rule, applied to the new route.

Integer sums MUST be exact over any number of records, including totals outside the signed
64-bit range (N1: values near `Long.MAX_VALUE` and `Long.MIN_VALUE` whose total overflows a
`long`). The result type and value MUST be the interpreter's. Decimal values MUST be summed
exactly. If any value that contributes to a `sum` is a double, the query MUST be
refused (N2), because the interpreter's sum of doubles depends on order. An empty selection MUST
give `xs:integer` 0 for `sum` and `count` (N3).

### QRY-206 — A grouping answers for any number of groups

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** sirix `ScanResult.GroupByResult`, `SirixVectorizedExecutor` `parallelGroupByCount`, `typedGroupKeyCounts`, `encodeTypedGroupKey`, `requireDenseGroupField`; `SirixTranslator` `withGenericCall`
- **Verified by:** `GroupByManyValuesTest` (4,095 to 9,000 values, texts with a common beginning, compressed texts, distinct counts, joins, several fields), `GroupingAndMembershipPropertyTest` (random documents and revisions, all versioning types, against the interpreter), `MembershipBehindAggregatesTest`, `TypedGroupByDifferentialTest`; the table alone against a map, and the spread of its keys: `GroupTableTest`; compressed texts on every way to a text: `CompressedTextRoutesTest`, `CompressedFieldTextReadTest`; allocation: `GroupTableAllocationBudgetTest`.
- **Evidence class:** code+test (local execution)
- **Gap/note:** Groupings whose numeric keys the interpreter merges depending on their order (integers beside integral doubles from 2^53 on, decimals that collide with the double of another key, a stored -0.0) still end in an error of the route and not in the interpreter's answer, as `TypedGroupByDifferentialTest` fixes it. The result caches of an executor keep whole group results as long as the executor lives.

A `group by` and a count of distinct values MUST end and MUST give the interpreter's rows for any number of
distinct values that memory holds, in any number of group fields, for texts that share a beginning of any
length and for texts a resource stores compressed. The key of a group is the text of the field, never its
stored form.

- A group key that is an array or an object, whatever it holds, MUST raise the interpreter's error. Its first
  element is not the value of the field.
- A record without a group field belongs to the group of the missing value. When the route cannot find those
  records, it MUST refuse, and the interpreter answers.
- The table of the groups MUST grow with the number of groups and not with the number of records. Counting a
  record of an existing group allocates nothing. A new group allocates its text; a table of the text groups has
  12 bytes per slot, doubles, and is never filled above three quarters.

| groups of an 8-byte text | allocated by one worker's table | per group |
|---|---|---|
| 3,000 | 121,216 bytes | 40 |
| 9,000 | 560,192 bytes | 62 |
| 200,000 | 17,334,048 bytes | 86 |
| one more record of an existing group | 0 bytes | — |

### QRY-207 — A membership test decides alike in front of every result

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** sirix `SirixVectorizedExecutor` `loadFields`, `loadFieldsTypedGroups`, `loadArrayElements`, `arrayContainsAt`, `evalCompiled`, `CompiledPredicate.requireDecided`; `SirixTranslator` `withGenericCall`
- **Verified by:** `MembershipBehindAggregatesTest` (sum, avg, min, max, both counts, groupings by one and two fields; elements that are no strings), `ArrayContainsScopeDifferentialTest.anElementTheInterpreterCannotCompareIsItsError`, `GroupingAndMembershipPropertyTest`.
- **Evidence class:** code+test (local execution)
- **Gap/note:** For the membership test this follows QRY-201: a `count` over `[3, "L"]` counted the record before and raises `XPTY0004` now. The other conditions of a `where` follow the same rule under QRY-208.

`some $g in $r.f[] satisfies $g eq "L"` MUST select the same records for `count`, `sum`, `avg`, `min`, `max`
and `group by`, and these MUST be the records the interpreter selects.

- An array that is missing or empty, and a `null` in it, match nothing.
- An element that is a number, a boolean, an array or an object is an error of the interpreter unless an
  element before it matches. The route MUST then refuse the whole query after its workers have ended, so that
  the interpreter answers, also when the aggregated field occurs nowhere in the document.

### QRY-208 — The vectorized route decides `where` as the interpreter does

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** sirix `WhereRules`, `WhereOrder`; `SirixVectorizedExecutor` `loadFields`, `evalCompiled`, `collectColumns`, `requireDecided`, `requireDecidableElsewhere`, `countPageFromStringRegion`, `anyColumnMissesArrays`; `CheapFirstConjunctStage`; `SirixTranslator`, `TextComparisonExpr`; `DecNumericJsonDBItem.booleanValue`; `RegionTable.holdsOnlyTextOrNull`, `ObjectKeyNameKeyRegion.namesOfOtherValues`, `SlotKindsScratch`, `SirixLZ77Codec.decodePrefix`
- **Verified by:** `WhereConditionPropertyTest`; `WhereConditionTest`; `WhereRulesTest`; `WhereOrderTest`; `TextComparisonExprTest`; `CheapFirstConjunctTest`; `WhereConditionWorkBudgetTest`; `ValueKindsAllocationBudgetTest`; `ValueKindsOnReadTest`; `SlotKindsOfAPageTest`; `ValueKindsOfNamesTest`; `SirixLZ77PrefixDecodeTest`.
- **Evidence class:** code+test (local execution)
- **Gap/note:** The interpreter answers `false` for `eq` with a text on the left and a number on the right, where the language asks for `XPTY0004`; the comparison belongs to Brackit. The route gives the same answer as the interpreter for it. A record that holds one member name twice is outside this requirement.

A query with a `where` clause MUST give the same answer, or raise the same error code, whether the
vectorized route or the interpreter runs it. The value `v` of a compared field, `$r.f`, decides as follows.
`N` is a numeric literal, `T` a text literal, and "error" is the error of the interpreter.

| `v` | `v op N` | `v op T` | `v` as a condition | `contains(v, T)` |
|---|---|---|---|---|
| missing | false | false | false | false |
| `null` | `eq`, `gt`, `ge` false; `ne`, `lt`, `le` true | as for `N` | false | error `XPTY0004` |
| `true`, `false` | error `XPTY0004` | error `XPTY0004` | itself | error `XPTY0004` |
| number | compared by value | error `XPTY0004` | true unless zero | error `XPTY0004` |
| text | error `XPTY0004`; see the note for `eq` | compared by code point | true unless empty | substring test |
| array, object | error `FOTY0012` | error `FOTY0012` | error `FOTY0012` | error `FOTY0012` |

1. `=`, `!=`, `<`, `<=`, `>`, `>=` between single values decide like `eq`, `ne`, `lt`, `le`, `gt`, `ge`.
2. A text is not comparable with a number or a boolean. `ne` and `!=` between them MUST raise `XPTY0004`
   in the interpreter too, whichever side the text stands on.
3. `not(c)` is the opposite of `c`, and the error of `c` where `c` has one.
4. A condition that an earlier one has made superfluous is not evaluated and raises no error. "Earlier" is the
   order in which the interpreter evaluates the conditions of the same query.
5. The route MAY answer by itself where the table gives `true` or `false`. Where the table gives an error, and
   wherever it cannot decide, it MUST refuse the whole query before it has given any result, so that the
   interpreter answers or raises the error (QRY-304).
6. A page that a stored summary lets the route skip, and a record that the route never visits because it lacks
   the scanned field, MUST be judged by the same table. The route MUST NOT skip them unless it has proven that
   no condition the interpreter evaluates there has an error.
7. A refusal costs the scan and the evaluation by the interpreter. A query that the route answers MUST NOT
   read more pages, or allocate more per record, than without this requirement.
8. The value of a member with a number is true unless the number is zero, also between -1 and 1.
9. A conjunction in parentheses is part of the conjunction around it. Its cheap conditions are evaluated before
   its expensive ones, like those of the outer one.
10. A projection index has one value for each record in a column that is no set. The route MUST NOT answer
   from such a column if a record holds an array under its field.

### QRY-209 — The pages a scan leaves out belong to one revision

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** sirix `PageSkipRegistry`; `SirixVectorizedExecutor` `planPageScan`, `PageScanSchedule`
- **Verified by:** `PageSkipRegistryTest`; `WhereConditionTest.theNextRevisionIsScannedByItsOwnPages`; `WhereConditionTest.aPageWithoutAMatchIsNotLeftOutLater`; `WhereConditionPropertyTest`; `PageSkipRevisionPropertyTest`; `VectorizedAnswersAfterTruncateTest` and `ReissuedRevisionAnswersTest` (a revision number that a truncation freed).
- **Evidence class:** code+test (local execution)
- **Gap/note:** Clause 3 is checked through whole queries only.

A scan that goes by one field visits every page the first time and remembers which pages hold the field, so
that the next scan by the same field leaves out the others.

1. The remembered pages MUST be used only for a scan of the revision they were read from. The number and the
   incarnation of the resource (TXN-404) identify the revision. The number of pages does not: a change can
   give the field to a record on an existing page. The commit time does not either: a caller can choose it, so
   that after a truncation another revision has the same number and the same time.
2. Changes of an open write transaction belong to no revision. A `where` clause over them MUST be left to the
   interpreter.
3. A scan that stopped early MUST NOT leave remembered pages.
4. The remembered pages of one resource MUST be bounded in number, however many revisions are read.

## Requirements — scope, attribution and fallback

### QRY-301 — Scope proof from the path summary

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** `resolveCountPathScope`, `resolveTargetPathNodeKey`, `structuralSourcePathMatcher`
- **Verified by:** **Planned:** `RegionPredicatedAggregateScopeTest`: fixtures with `tags` under `/[]/tags`, `/[]/user/tags`, `/[]/user/profile/tags`, `/[]/other/tags` and `/[]/user/[]/tags`, each queried by every one of those paths. Each answer equals the interpreter's, and the counters show where the route served and where it refused. Mutation seams, test-only and off by default as in `ArrayContainsScopeDifferentialTest`, bypass each proof, and with a seam bypassed the answer must be wrong.
- **Evidence class:** doc-only
- **Gap/note:** —

Columns are found by name key and are tagged by path node key, so a value in a column does not
by itself say which field path holds it. The route MUST count, test or add a value only after
proving, from the bound revision's path summary, that it belongs to the queried path. For each
flag field, member path and `N`, the full path (source path + field steps, and for a member path
its anonymous array layer `…/pk/[]`) MUST resolve to exactly one path node. If a path is
ambiguous, has no summary, or is reachable through another structure that the interpreter's
deref would also reach (for example `user` holding an array of objects, row E6), the query MUST
be refused or decided by the record path with the structural source matcher. A path that the
summary proves absent MUST contribute nothing; this is not an error. Proving that the path is
absent MUST NOT turn into a name-only scan of the whole resource.

### QRY-302 — Record attribution with nested objects

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** new route kernel; `RecordOrdinalRegion`, `ObjectKeyNameKeyRegion`, `StringRegion`, `BooleanRegion`, `NumberRegion`
- **Verified by:** **Planned:** `RegionPredicatedAggregateAttributionTest`: pages built so that each certificate below fails on its own (a duplicated flag field in one record, a missing `user` on one record, `tags` before `name`, a periodic key order of the `(a,c)/(b,d)` kind from `RecordOrdinalRegion`'s Javadoc, an object element inside `tags`). Each answer equals the interpreter's, and the counter for the expected reason increments. **Planned:** the Lemire-shaped fixture of QRY-501 is served with no page declines.
- **Evidence class:** doc-only
- **Gap/note:** A design note follows; it is not normative.

From columns alone, the route MUST attribute each flag bit, each matching element and each `N`
value to exactly the record that holds it. A page MUST be declined when the attribution cannot
be proven exactly, never served approximately. In particular:

1. Ordinals of non-record enclosing objects (for example each `user` object) MUST NOT be counted
   as records. Records are the enclosing objects of fields at the source-path level.
2. A member-path element MUST be attributed to its record through the chain *element → its
   array's key slot → the enclosing object at each step `pk-1 … p1` → the record*, and each link
   MUST be checked against the stored record-ordinal and name-key columns.
3. For each column used, the route MUST check that no record on the page carries that field
   more than once. A page where one does MUST be declined.
4. The element-count certificate of `countArrayContainsFromRegions` (segments account for the
   tag's values exactly) MUST hold for each member path the route uses.

The route MUST use only region kinds that exist in the 1.0 disk format. If an implementation
finds it needs a new region kind or new region contents, that is an FMT change: it needs its own
specification and the maintainer's decision before it is built.

*Design note (informative).* On a preorder shred, the key slot of `user` is a fused
`OBJECT_NAMED_OBJECT` node with the record's ordinal `o_r`. The first key slot inside it carries a
new ordinal `o_u`, the next unused one. That pair gives a map `o_u → o_r` in one pass over the
ordinal column. A generalised `alignedLead` that ranks only record ordinals would then pair the
`active`, `tags` and `score` columns by record.

### QRY-303 — Page seams

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** new route kernel; `settleTrailingSeamOnly`, `RegionHeaderScratch` pending boundary
- **Verified by:** **Planned:** `RegionPredicatedAggregateSeamTest`: `jn:store` shreds sequentially, so node keys follow document order. Use that to place each of these on the last or first slot of a page: the record object, its `active` key, its `user` key, its `tags` array node, a matching element, a non-matching element, its `score` key. Cover each position with the literal before and after the seam, and run at 1 and 4 threads.
- **Evidence class:** doc-only
- **Gap/note:** —

A seam record MUST be decided exactly once across the whole scan, by exactly one page or by the
record path, and the flag test, membership test and `N` value MUST all come from the same
record. A page that hands a seam record to the record path MUST NOT also count it. When a page
declines, it MUST clear any seam state it set, so that no later page applies that state.

### QRY-304 — Fallback granularity

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** `parallelGenericPredicateAggregate`, `evalCompiled`, `loadFieldsTypedGroups`, `VectorizedFallbackExpr`
- **Verified by:** **Planned:** `RegionPredicatedAggregateDifferentialTest` asserts, for every row, which outcome occurred (served, page-declined or refused) and that the result is equal in each case. A mixed sum fixture (one page holding a decimal `score`) shows exactly one page declined and the others served; a contributing double instead requires query refusal (QRY-204).
- **Evidence class:** doc-only
- **Gap/note:** The record-at-a-time evaluator does not descend nested member paths today. Declined pages and seam records need that descent, or the query has to be refused.

A page decline MUST give exactly that page's records' contributions, computed by a record path
that evaluates the full claimed predicate, nested member paths included, with interpreter
semantics. If the record path cannot evaluate any leaf of the predicate, the route MUST refuse
the whole query before scanning, not page by page. A query refusal MUST discard every partial
result and MUST NOT publish anything to a result cache. A query that is claimed but not servable
(for example an open write transaction, where `wtx != null`) MUST be refused.

## Requirements — concurrency and revisions

### QRY-401 — Multi-threaded scan

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** `parallel`, `PageScanSchedule`, per-worker scratch
- **Verified by:** **Planned:** `RegionPredicatedAggregateThreadsTest`: the QRY-303 and QRY-501 fixtures at 1, 2, 3, 4 and 8 executor threads give bit-identical results, equal to the interpreter's, and equal served plus declined page totals (each page handled once). Run each configuration 20 times, so that work-stealing order varies.
- **Evidence class:** doc-only
- **Gap/note:** —

The result MUST NOT depend on the executor's thread count or on scheduling order. Each page
MUST be handled (served or declined) exactly once. Each record MUST be folded at most once,
with its contribution determined by QRY-202 if it matches. Workers MUST NOT share mutable state
in the per-page loop beyond what the existing scans already share (the page cursor and the
page-skip bitmap publication).
Partial results MUST be merged only after every worker has finished. A refusal or failure on any
worker MUST lead to query refusal or propagation as in QRY-304, never to a partial result.

### QRY-402 — Revision and time-travel correctness

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** executor `revision` binding; `getRecordPageRegionsOnly` on reconstructed/merged pages
- **Verified by:** **Planned:** `RegionPredicatedAggregateVersioningTest`, parameterized over FULL, INCREMENTAL, DIFFERENTIAL and SLIDING_SNAPSHOT. Revision 2 changes the data in each of these ways: it flips `active`, adds the literal to an array, removes it, replaces `score`, deletes a matching record, inserts a record mid-array, renames `tags`, and turns `tags` into a string. Querying every revision with `jn:doc(db, res, n)` and by timestamp gives the interpreter's answer for that revision, cold and warm, and old revisions are queried after newer ones are written.
- **Evidence class:** doc-only
- **Gap/note:** —

The route MUST read the page versions, region columns and path summary of the revision that the
query's source resolves to, and no other. On a page assembled from several fragments, the
merged columns MUST equal the columns of the reconstructed page; otherwise the page MUST be
declined. Values that were updated or removed in a later or an earlier fragment MUST NOT be
resurrected or counted twice.

### QRY-403 — Result and plan caches

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** `predicateAggregateCache`, `predicateStatsCache`, region page caches, page-skip bitmaps
- **Verified by:** [TruncatedHistoryQueryConformanceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/TruncatedHistoryQueryConformanceTest.java):`aScanVisitsThePagesOfTheRevisionItReads` and [PageSkipRegistryTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/pageskip/PageSkipRegistryTest.java) (a page-skip bitmap is used for its own revision only); [PageSkipRevisionPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/PageSkipRevisionPropertyTest.java) (random histories against a plain list). **Planned:** `RegionPredicatedAggregateVersioningTest` interleaves queries on revisions 1, 2, 1, 2 with one session and asserts each answer. A cache test runs the same predicate with literal `"admin"` and then `"guest"`, and with path `user.tags` and then `tags`, and asserts that no answer is reused.
- **Evidence class:** doc-only
- **Gap/note:** —

A cached result or plan MUST NOT be used for a different revision, member path, literal, flag
set, aggregate function or `N`. Cache keys MUST distinguish member paths step by step (see
QRY-102). A page-skip bitmap records only where a field occurs, not where it matches. It MAY be
reused across literals and functions, but MUST NOT be reused across revisions or for another
anchor field or path. An unchanged page count does not show that two revisions are the
same. A revision is identified by the incarnation of the resource and the revision number, because
a truncation issues numbers again (TXN-404).

## Requirements — cost

### QRY-501 — Work budget

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** new route kernel; served/declined counters (QRY-503)
- **Verified by:** **Planned:** `RegionPredicatedAggregateWorkBudgetTest` (sirix-query `budget` package, CONV-301). Fixture: FILE_CHANNEL, FULL, path summary on, 20,000 Lemire-shaped records generated with a fixed seed (about 180 pages at ~9.2 nodes per record, seams on most of them), cold (`Databases.clearGlobalCaches()`), one executor thread, then four.
- **Evidence class:** doc-only
- **Gap/note:** Bounds are in counted work, never in time (CONV-301).

For the admin-sum query and for the nested membership count on the fixture:

1. every scheduled page MUST be served: zero page declines and zero query refusals;
2. the number of full record-page reads (QRY-503) MUST be at most the number of seam records
   handed to the record path, and at most two seam records per served page may be handed over;
3. a page in which the anchor field does not occur MUST read no region beyond the name-key
   column.

A positive control MUST show that the counters see the work: on the same fixture, the route
switched off (QRY-601) MUST show at least one full record-page read per scheduled page. A
negative control for the admin-sum query MUST show that the bound detects a page being declined:
one page holding a decimal `score` in a matching record MUST show exactly one declined page and
at least one more full record-page read (QRY-203/204).

### QRY-502 — Allocation budget

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** per-worker scratch, `RegionHeaderScratch`
- **Verified by:** **Planned:** `RegionPredicatedAggregateAllocationBudgetTest` (clean allocation JVM, escape analysis and Graal JIT off as in CONV-302 allocation legs; skipped where thread allocation accounting is unsupported). It measures allocated bytes for the warm route over fixtures of P and 4P pages.
- **Evidence class:** doc-only
- **Gap/note:** Decided 2026-11-28 (D4): the 4 KiB tolerance is a starting value. The first measurement fixes it, and after that it is never widened.

After warm-up, the route's per-page and per-record loop MUST NOT allocate. Allocation per query
MUST have no term in page count or record count: `A(4P) − A(P) ≤ 4 KiB`. Literal encodings,
member-path keys and scratch arrays MUST be resolved once per scan, not once per page.

### QRY-503 — Observability

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** `SirixVectorizedExecutor` static counters
- **Verified by:** **Planned:** every QRY test above asserts these counters, both that the route was reached and the decline reason.
- **Evidence class:** doc-only
- **Gap/note:** —

The executor MUST expose, with a reset hook for tests: pages served by this route, pages
declined by reason (one enum value per decline condition in QRY-203, QRY-301, QRY-302 and
QRY-303, in the style of `ArrayContainsDecline`), seam records handed to the record path,
query refusals by reason, and full record-page reads (`getRecordPage`). The last counter counts
every such read the executor makes while it evaluates a claimed predicated count or aggregate,
whether the read comes from this route's record path or from `parallelGenericPredicateAggregate`.
Without that, the QRY-501 positive control could not see the reads of the route that is
switched off. Counters MUST be `LongAdder`s or equivalents, updated at most once per
page or per seam record, never once per value.

### QRY-504 — Timed acceptance

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** bench harness; `bundles/sirix-benchmarks` `ArrayMembershipRouteBenchmark` (to extend)
- **Verified by:** **Planned:** `RegionPredicatedAggregateDifferentialTest.composedObjectServesAdminSum` checks routing and consumes all object members against interpreter outcomes; a CONV-302 timed verdict, route against baseline, on the Lemire 5M corpus on the reference rig at 1 and 12 threads. The other CONV-302 suites show no regression for queries the route does not claim.
- **Evidence class:** doc-only
- **Gap/note:** Decided 2026-11-28 (D4): the CONV-302 verdict is the gate, and the time target is informational.

The route MUST obtain a CONV-302 `improvement` verdict against the baseline for the admin-sum query at
1 and 12 threads. It MUST NOT obtain a `regression` verdict on any existing suite query. Target,
informational (D4): ≤ 0.6 s at 1 thread and ≤ 0.25 s at 12 threads on the
reference rig. That is about twice the measured region `count(active)`, because the route also
reads the string, number and ordinal columns. The full `{count, active, admin_sum}` object query
MUST reach this route for its `admin_sum` member, as shown by the served counter.

## Requirements — switch

### QRY-601 — Kill switch and default

- **Level:** MUST · **Status:** proposed · **Since:** 1.0
- **Code:** new system property; brackit `brackit.predicate.arrayContains` (existing)
- **Verified by:** **Planned:** `RegionPredicatedAggregateDifferentialTest` runs once with the switch on and once with it off. With it off, the route counters stay at zero and the results are unchanged. **Planned:** `RegionPredicatedAggregateStartupTest` launches fresh JVMs for the pre-evidence default and explicit startup settings, crossed with both `arrayContainsColumnar` settings.
- **Evidence class:** doc-only
- **Gap/note:** Default decided 2026-11-28 (D2).

The route MUST have its own system property, independent of `sirix.scan.arrayContainsColumnar`,
that turns it off with no rebuild. Turning it off MUST give interpreter-equal results through the
record path. The detector's claim of the new forms MUST be switchable on its own too, either by
the existing `brackit.predicate.arrayContains` or by a new property.

The route MUST be on by default. The change that turns the default on MUST carry passing QRY-501
evidence (zero page declines on the fixture) and the timed acceptance evidence of QRY-504. Until
both exist, the route MUST stay off by default.

## Requirements — descendant-count readers

### QRY-701 — `sdb:descendant-count` answers or refuses

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [GetDescendantCount.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/sdb/trx/GetDescendantCount.java):`execute`; [SDBFun.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/sdb/SDBFun.java):`ERR_NO_DESCENDANT_COUNTS` (error QNames)
- **Verified by:** [DescendantCountFunctionConformanceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/sdb/trx/DescendantCountFunctionConformanceTest.java):`answersOrRefuses`, enabled since descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java). The test runs for JSON and XML, on resources with counts on and `hashType` NONE and ROLLING, and with counts off. It calls the function on the document root, on a container and on a leaf, on the latest revision and on an older one opened by revision number. With counts on, it asserts the TXN-901 oracle value, typed `xs:long`. With counts off, it asserts the error code and that the message names the resource and the `descendantCounts` setting. A `try`/`catch` in the query sees `sdb:SIRIXDBF0007`.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-11-28 (Q4 A). Since descendant-count step 2 the function raises `sdb:SIRIXDBF0007` (`SDBFun.ERR_NO_DESCENDANT_COUNTS`) on a resource without counts. Before, it returned the stored value, which was 0 on every node of a resource without hashes. The local name `SIRIXDBF0007` is already used in the `jn:` and `xn:` namespaces for "resource not found"; the `sdb:` code is distinct by its namespace.

On a resource with descendant counts (CONF-110), `sdb:descendant-count($node)` MUST return the
TXN-901 count of `$node` as `xs:long`: the stored count of a container, and 0 for a leaf. On a
resource without counts, it MUST raise the dynamic error `sdb:SIRIXDBF0007` for every node,
leaves included. The error's message names the resource and the `descendantCounts` setting. The
function MUST NOT return 0 there, and MUST NOT count by traversal. The code MUST be registered
with the other `SDBFun` error QNames, and MUST NOT be used for any other condition. A query that
does not call the function is unaffected by the setting.

### QRY-702 — Planner estimates never depend on the refusing getter

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [DocumentNodeCount.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/stats/DocumentNodeCount.java):`estimate`; [HistogramCollector.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/stats/HistogramCollector.java):`sampleValues`
- **Verified by:** [DescendantCountPlannerConformanceTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/compiler/optimizer/stats/DescendantCountPlannerConformanceTest.java):`estimateUsesTheStoredCountOnlyWhenTheResourceHasCounts`, `samplingStrideFollowsTheStoredCountOnlyWithCounts`, `storedCountStrideIsAtLeastOne`, `queryResultsDoNotDependOnCounts`, enabled since descendant-count step 2 of [CountSteps.java](../bundles/sirix-core/src/test/java/io/sirix/counts/CountSteps.java). The test uses the same JSON fixture created with counts on and with counts off. With counts on, `DocumentNodeCount.estimate` returns the root's stored count. With counts off, it returns the node-key frontier. With counts off, the histogram sample is exactly the first values, as stride 1 gives; with counts on it reaches past them, as the stride of the stored count divided by twice the sample size gives, and a stored count below twice the sample size samples every value. Neither resource throws. A set of planner-sensitive queries returns identical results on both resources.
- **Evidence class:** code+test (source inspection)
- **Gap/note:** The fallbacks are those of [the hash-default postmortem](../docs/postmortems/hash-default-consumers.md). Since descendant-count step 2 `DocumentNodeCount` uses the stored count where the resource has counts and the node-key frontier otherwise; `HistogramCollector` uses the stored count only with counts and samples every record (stride 1) without. Before, both readers called `getDescendantCount()` and treated 0 as "unavailable"; under JAPI-112 that call throws on a resource without counts.

The planner's size estimates from the document root MUST read the stored count only when
`hasDescendantCounts()` is true (JAPI-112). This covers `DocumentNodeCount` and the histogram
sampling stride in `HistogramCollector`. Otherwise they MUST use their existing fallbacks: the
node-key frontier for estimates, and stride 1 for sampling. They MUST NOT call the refusing
`getDescendantCount()`, and MUST NOT traverse to compute a count. A query's result MUST NOT depend
on whether its resource has counts.

## Requirements — implicit revisions

### QRY-801 — One resolver answers every implicit revision

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [ImplicitRevisionResolver.java](../bundles/sirix-query/src/main/java/io/sirix/query/ImplicitRevisionResolver.java); `implicitRevisions` of [JsonDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBStore.java) and [XmlDBStore.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBStore.java); [TemporalNavigation.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/temporal/TemporalNavigation.java); [JsonDBCollectionImpl.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBCollectionImpl.java) and [XmlDBCollectionImpl.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBCollectionImpl.java), the one owner of every document a store's collection answers, REST-403's pinned documents included; the read sites listed below
- **Verified by:** [ImplicitRevisionResolverTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ImplicitRevisionResolverTest.java); [JsonCollectionQueryRegressionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/json/JsonCollectionQueryRegressionTest.java); [XmlCollectionQueryRegressionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlCollectionQueryRegressionTest.java); [IndexRoutedGroupWorkBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/budget/IndexRoutedGroupWorkBudgetTest.java); through REST-403, [QueryRevisionPagingTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/QueryRevisionPagingTest.kt); [FailedLookupTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/FailedLookupTest.java); [ReaderOwnershipPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ReaderOwnershipPropertyTest.java); [JsonCollectionRootTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/json/JsonCollectionRootTest.java):`failedImportsKeepTheSessionOnceTheirWriteIsCommitted`
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Decided by the maintainer on 2026-12-09, after a snapshot pin (REST-403) was measured leaking through the vectorized pipeline, and extended to the JSON temporal functions on 2026-12-10. Changed by the maintainer on 2026-12-24: until then a lookup that failed to open its reader released the shared session and evicted its cached documents, which ended the readers of other threads and rolled back an open writer ([write-up](../docs/postmortems/2026-12-24-failed-lookup-closes-session.md)). What remains open: the XQuery temporal axes on XML nodes - `future::`, `next::`, `previous::`, `first::`, `last::` and `all-time::` - are stepped by brackit's accessor through the node itself, with no query context, so no resolver bounds them: they read the most recent revision, the head, and not the pinned revision. Under a snapshot pin `future::`, `next::`, `last::` and `all-time::` therefore answer revisions committed after the pin, and the last-of test behind `last::` compares against the head; `previous::` and `first::` start from the pinned node and stay at or before it. Closing this gap is a recorded follow-up. The JSON `isLastOf` of `AbstractJsonDBArray` and `JsonDBObject` stays unchanged because no query path reaches it: brackit's `Axis.LAST` check takes a `Node`, which only the XML item tree implements. Updates keep resolving "most recent" as the write path always did, whatever the resolver; the REST snapshot refuses updating queries (REST-404). The planner's statistics are read at the most recent revision: they choose a plan, never an answer.

A query's store, `JsonDBStore` for JSON and `XmlDBStore` for XML, carries an *implicit-revision
resolver*. Given the resource's session, it answers the revision that a selection naming no
revision reads; the session names the resource the engine opened and the database directory it lies
in, so the resolver is asked with that one argument and no query-visible name. The default answers
the session's most recent revision, so a query on a store without another resolver MUST behave as
before.

Every read path that selects a revision the query does not name MUST resolve it through its
store's resolver, and through nothing else:

- the documents a store's collections answer for `jn:doc` / `xn:doc` without a revision or with
  `-1`, for their document sequence and for the single document of a single-resource collection;
- the vectorized pipeline (`VectorizedPipelineExpr`), the index scan (`IndexExpr`), the path and CAS
  index rewrites (`AbstractJsonPathWalker`, `JsonCASSourceStep`) and the valid-time index rewrite
  (`JsonValidTimeStep`), at compile time and at evaluation;
- the store-bound executors (`StoreBoundExecutorCache`) and a session-bound executor: an executor
  bound to revision `r` MAY serve a source that names no revision only when the resolver answers
  `r` for it, and a query holding no such source MUST be admitted or refused without consulting
  the resolver at all;
- the functions that start from the most recent revision: `sdb:most-recent-revision` MUST answer
  the resolved revision, and `jn:last-existing`, `jn:first-existing`, `sdb:item-history` and
  `sdb:is-deleted` MUST treat the resolved revision as the most recent one, never returning or
  consulting a later revision;
- the JSON temporal functions that navigate forward in time: `jn:next` MUST answer the empty
  sequence when the item's own revision is the resolved one or a later one, `jn:last` MUST answer
  the item's node in the resolved revision, as the item's own view of that node - the whole array, a
  positional slice, an object's key or value array - exactly as every other temporal navigation of
  it answers, and nothing when the node does not exist there, and
  `jn:future` and `jn:all-times` MUST end their run at the resolved revision. The item's own
  revision is where the navigation starts, whether the query named it or not; the resolved revision
  bounds where it may arrive.

The resolved revision MUST bound a read without first reading the most recent revision to decide
whether it binds: a commit between that read and the read path's own read of the head would escape
the bound. Resolving the most recent revision reads exactly what the unbounded path read. A forward
run MUST NOT open or prefetch revisions beyond the resolved bound, including when its starting item
is already at or beyond that bound. Every reader opened by the run MUST either be yielded to its
consumer or closed by the run before it ends or is closed. Structural array views MUST retain their
bounds and key/value representation in every yielded revision. A temporal navigation MUST use
its item's stored node identity, even when an access to another item has displaced their shared
reader. This applies to objects, arrays, positional slices and object key/value views, in both
range directions and with or without the starting revision.

A resolved revision 0 means the resource held no document then: 0 is the internal empty revision a
resource is created with, and the floor at an instant before the resource's first commit. The
resource MUST contribute no document to its collection's document sequence and MUST NOT be the
single document of a single-resource collection, in the JSON and in the XML collection alike, a
`jn:doc` / `xn:doc` of it MUST answer the empty sequence, and a function that reads the resource's
document - `jn:diff`, `xml:diff`, `jn:valid-at`, `jn:open-bitemporal` - MUST fail with a query
error naming the resource, as for a resource that is not there, and never dereference the absent
document. Answering no document MUST NOT close the resource session the lookup opened for it: the
database hands out one session per resource and owns its lifetime, so a cached document, a
selection at an explicit revision, a writer, and a borrower that holds the session before it begins
its transaction all share that one object, and a lookup that reads nothing through it releases
nothing - it stays cached and usable until the database closes, whatever the session's active
transaction count. A lookup that resolves the revision before it reads MUST reach that answer
without opening a reader for revision 0; a point-in-time lookup that learns the floor revision
from the reader it opens MUST close that reader instead. A resolver that refuses, raising instead
of answering, MUST reach the caller unchanged and MUST leave that session alone by the same rule;
this holds for the JSON and the XML collection alike, and for the vectorized pipeline, on every
route that resolves a revision the selection does not name. A lookup that fails to open its reader
follows the same rule. It MUST close only what it opened itself: the session, its other readers, an
open writer and every document the collection has cached - including one cached for exactly the
revision whose open failed, which is of a committed revision and therefore still correct - stay
open, cached and usable, and the caller gets the error the open raised. This holds for JSON and XML
alike, for a lookup by revision or by point in time, for the single document, the document sequence
and the range of revisions of a collection, whose failure at one resource or revision also closes
the documents it opened before it, for the vectorized pipeline, and for the document an import
reads back after its commit. What such an open had acquired when it failed is released by the
storage engine
([TXN-205](TXN-transactions-durability.md#txn-205--a-failed-reader-open-leaves-the-session-usable)),
so the session needs no repair by closing it. A resource-scoped query whose context revision is implicitly resolved to 0 MUST likewise
have no context item, even when `nodeId=0` names the internal bootstrap root. Context-independent
queries still execute; a query requiring an absent context item raises the ordinary undefined-context
query error rather than reading that root. Explicit node-key validation still applies. A selection
that names revision 0 MUST still be served: it is explicit. At an implicitly resolved revision 0,
`jn:last`, `jn:first-existing`, `jn:last-existing` and `sdb:item-history` MUST return absence before
opening a reader for that revision, including for node key 0. `sdb:is-deleted` MUST answer true;
the bootstrap root is not a document that exists at that instant.

`jn:first`, `jn:previous` and `jn:past` need no resolver: they never reach a revision later than the
item's own.

Optimizer metadata probes MUST distinguish an implicit selection from an unresolved explicit
revision/time operand, even when both are represented internally by revision -1. Only a genuinely
implicit selection may invoke the implicit-revision resolver. A known explicit revision is probed
at that revision; an unresolved explicit revision or instant is probed at the resource's physical
head - its most recent revision - without invoking the resolver, and MUST NOT lose the index route
it would take without a snapshot: the revision it selects still resolves at execution, and an index
absent there falls back to the generic pipeline by the rule below. Omitted revisions and
literal -1 retain their implicit-head meaning and are resolved; an empty optional revision becomes
implicit when evaluated and is probed at the head. A dynamic operand
that evaluates to -1 becomes implicit only when evaluated; its metadata probe must not pin it in
advance. A resource selected solely at an explicit revision or instant must not acquire a snapshot
pin from compilation. Explicit timestamp `jn:open` and `jn:open-bitemporal` sources MUST still
install the executor provider needed for projection and grouped serving. Their bootstrap hint
MUST NOT invoke the implicit resolver: the hint may use the physical head to install the provider,
while the serving expression resolves and acquires the explicitly selected revision at execution.

A rewrite planned against the resolved revision is evaluated against that revision; an index route
whose index is missing there falls back to the generic pipeline, as at any other revision.

## Requirements — failed queries

### QRY-802 — A failed query releases the read transactions it opened

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [ReadTransactionScope.java](../bundles/sirix-core/src/main/java/io/sirix/access/ReadTransactionScope.java); `beginNodeReadOnlyTrx` and `closeReadOnlyTrxs` of [AbstractResourceSession.java](../bundles/sirix-core/src/main/java/io/sirix/access/trx/node/AbstractResourceSession.java); `executeInteractively` of [Main.java](../bundles/sirix-query/src/main/java/io/sirix/query/Main.java); the holders and hand-over sites named below
- **Verified by:** [FailedQueryReaderReleaseTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/FailedQueryReaderReleaseTest.java); [ReadTransactionScopeTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ReadTransactionScopeTest.java); [ReadTransactionScopePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ReadTransactionScopePropertyTest.java); [ReadTransactionReleaseFailureTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/ReadTransactionReleaseFailureTest.java)
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Limited to the failure path. Read transactions opened by a query that succeeds keep the lifetime they had: they stay open until their session closes, and changing that is a separate follow-up. The boundary is applied by `sirix-shell`, whose session outlives its queries. REST and MCP close the store of each request, which releases every reader of a failed query with it. An embedder that reuses a context decides its own boundary. Query pipelines run by brackit's own workers (`SirixCompileChain.createParallel`), which the shell does not use, read through the session's per-thread readers, a cross-query holder below.

A session that runs several queries over the same stores MUST give each query a failure boundary. A
query *fails* when a runtime exception ends its compilation, evaluation, update application or
serialization. When a query fails, before the failure is reported and before the session accepts the
next query:

- every node read transaction the query opened and still holds MUST be closed, whichever of its
  items, sequences or temporal navigations holds it, and on whichever resource session it was
  opened. This includes a transaction that a task the query started opened for it: the parallel
  revision reads of `sdb:item-history` and the look-ahead of the temporal functions;
- a transaction MUST NOT be closed while such a task may still use it: the release waits for the
  query's running tasks. The producers of a concurrent axis are not such tasks: the failing
  pipeline closes its iterators, which ends them, before the release begins. A task that has not
  started when the release begins MUST NOT open a transaction. The release MUST NOT wait for work
  the query has not started, and it waits for the revision reads already in flight no longer than
  QRY-806 allows; what a read that outlasts the wait keeps open is closed when it ends;
- a failure to close one transaction MUST NOT keep another open, and MUST NOT replace the query's
  failure as the one reported: it is suppressed on it.

The release MUST NOT touch a transaction the query did not open, such as the context item's or one
an earlier query left open, and MUST NOT close a resource session or a database: the next query
reuses them. Read-only state that is deliberately held across queries MUST survive the failure, even
when the failed query was the one that filled it. These holders are:

- the vectorized executor's per-thread record cursor;
- the query context's derived-aggregate readers (`DerivedAggregateReaders`), which are page-level
  readers and not node transactions;
- a collection's cached XML documents, selected by an explicit revision or an instant;
- a session's per-thread shared readers;
- a pooled worker's own transactions (record prefetch, projection warm-up), which the worker closes.

A query that succeeds is outside this requirement: the release MUST NOT run for it.

The prompt MUST return after a failure without waiting for a store, database or session to close.

### QRY-803 — `jn:diff` releases the read transactions it opens

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `execute` of [Diff.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/diff/Diff.java)
- **Verified by:** [DiffReaderReleaseTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/diff/DiffReaderReleaseTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Issue 1650 ([write-up](../docs/postmortems/2026-12-24-jn-diff-open-reader.md)). Partial until the test has passed in a default CI lane. Only `jn:diff` is claimed here. The functions found leaking or over-releasing while this was written, and the general rule, are QRY-804.

`jn:diff` answers a value that holds no node read transaction. It borrows the resource session from
the database and asks the collection for the resource's document, the one owner of the rule QRY-801
refuses on: no document at the implicit revision. That document is no part of the answer, so the
call releases its reader - that reader alone, never the session's shared readers of its revision -
before the diff opens its own. When a call returns, every read transaction it opened or took over
MUST be closed, on both of its routes - the stored per-revision diff and the computed diff - and the
same MUST hold when it fails: on refused arguments, on a revision the resource does not have, and on
the refusals of QRY-801. After a call, the resource session's number of open node transactions and
of open storage readers MUST equal the numbers before it, however often it is called. The call MUST
NOT close a transaction it did not open - a document an earlier expression read stays readable - and
MUST NOT close the resource session, which it borrows from the database. Releasing MUST NOT add a
read transaction or a page read to the call.

### QRY-804 — Every reader a query opens has one owner

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `releaseOwner` of [ThreadSafeJsonReadOnlyTrx.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/ThreadSafeJsonReadOnlyTrx.java); [ValidAt.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/temporal/ValidAt.java); [OpenBitemporal.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/temporal/OpenBitemporal.java); [ValidTimeIntervalIndex.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/temporal/ValidTimeIntervalIndex.java):`routedKeys`, `takeRoutedKeys`; [RoutedGroupRequest.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/translator/RoutedGroupRequest.java); [TemporalAggregateRoute.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/translator/TemporalAggregateRoute.java):`point`; [SirixGroupAggregateExpr.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/translator/SirixGroupAggregateExpr.java):`serveRouted`; [SirixValidTimeScanExpr.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/translator/SirixValidTimeScanExpr.java) and [SirixValidTimeRangeExpr.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/translator/SirixValidTimeRangeExpr.java):`routedKeys`; [ItemHistory.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/sdb/trx/ItemHistory.java); `movedToOrClosed` of [AbstractTemporalAxis.java](../bundles/sirix-core/src/main/java/io/sirix/axis/AbstractTemporalAxis.java) and `itemIn` of [TemporalNavigation.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/temporal/TemporalNavigation.java), for `jn:next`, `jn:previous`, `jn:first`, `jn:last`, `jn:first-existing` and `jn:last-existing`; [VectorizedPipelineExpr.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/expression/VectorizedPipelineExpr.java):`evaluate`; [HistogramCollector.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/stats/HistogramCollector.java):`collect`; [SirixStatisticsProvider.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/stats/SirixStatisticsProvider.java):`clearCaches`; [JsonDBCollectionImpl.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBCollectionImpl.java):`openRevisions`, `getDocuments`, `importResource`, `addAll`; [XmlDBCollectionImpl.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBCollectionImpl.java):`getDocuments`; [SirixTranslator.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/translator/SirixTranslator.java)
- **Verified by:** [ReaderOwnershipTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ReaderOwnershipTest.java); [RoutedReaderOwnershipTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/RoutedReaderOwnershipTest.java); [ReaderOwnershipFailureTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ReaderOwnershipFailureTest.java); [ReaderOwnershipPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ReaderOwnershipPropertyTest.java); [FailedLookupTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/FailedLookupTest.java); [TemporalAxisReaderOwnershipTest.java](../bundles/sirix-core/src/test/java/io/sirix/axis/temporal/TemporalAxisReaderOwnershipTest.java); [TemporalAxesAcrossRevertsConformanceTest.java](../bundles/sirix-core/src/test/java/io/sirix/revert/TemporalAxesAcrossRevertsConformanceTest.java):`aFailureAtAGapLeavesNoReader`
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** [Write-up](../docs/postmortems/2026-12-24-query-reader-ownership.md). Partial until the tests have passed in a default CI lane. Not covered: a call whose write into the resource failed closes the session of that resource, and with it the readers of other threads; the readers of a query that succeeded stay open until their session closes (QRY-802), also those of a descendant step, which opens several and keeps the ones it has when it fails to open the next, or of a lazy sequence nobody reads; when a routed grouping or a routed range drops the sequence of a valid-time slice that found no usable index and fell back, nobody holds that slice's reader, which stays open until its session closes. Writers that an updating expression or an index function opens are not readers and are not claimed.

A *reader* is a node read transaction or a storage reader (a path summary holds one). In sirix-query
every reader and every session has exactly one owner, and only the owner closes it:

| What | Opened by | Closed by | When |
|---|---|---|---|
| Resource session | `Database.beginResourceSession`, for whoever asks first | the database handle | when that handle closes |
| A session's per-thread shared readers | the session, for a thread that reads an item another thread opened | the session | when the session closes |
| A reader that a function, expression or optimizer stage opens, itself or through a document lookup | that code | **handed out:** the session it was opened on | when the session closes |
| | | **not handed out:** the code that opened it | before it returns or throws |
| A reader opened by a holder named in QRY-802 | the holder | the holder | when the holder closes |

A reader is *handed out* when the value the code returns reads through it: an item, or a sequence
that reads lazily, even one that turns out to be empty. It is not handed out when the code refuses,
fails, or returns only what it read - a configuration, record keys, a count, atomic values.

- Code that borrows a resource session MUST NOT close it, also when it fails to open its reader
  (QRY-801). Two cases are not borrowing: a call that removes or replaces the resource, and a call
  whose write into the resource failed.
- Code MUST close every reader it opened and does not hand out, on success, refusal and exception.
  After such a call the session's number of open node transactions and of open storage readers MUST
  equal the numbers before it, however often it is called. A failure to close one of them MUST NOT
  keep another one open.
- Closing such a reader MUST close only that reader. A document item's `close` also closes the
  session's shared readers of its revision, which other threads read through, so code that is not
  their owner MUST NOT use it to release a document.
- The temporal axes of sirix-core, whose answers are readers, follow the same rule: a reader of a
  revision that does not hold the node, or that cannot be moved to it, is closed by the axis.
- A reader that another thread holds, an earlier document and the session MUST stay usable across
  every call, whether it succeeds, refuses or fails.
- Releasing MUST NOT open another reader or read another page.

### QRY-805 — A document a collection keeps is the one its selection names now

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `documentAt` and `CachedDocument` of [XmlDBCollectionImpl.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBCollectionImpl.java)
- **Verified by:** [XmlKeptDocumentTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlKeptDocumentTest.java); [XmlKeptDocumentPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlKeptDocumentPropertyTest.java); [XmlMoveSelectionHistoryTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlMoveSelectionHistoryTest.java); [XmlKeptDocumentAllocationBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/budget/XmlKeptDocumentAllocationBudgetTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** [Write-up](../docs/postmortems/xml-document-kept-over-truncation.md). Partial until the tests have passed in a default CI lane. Only the XML collection keeps documents; the JSON collection opens a reader for each selection. What the engine itself keeps by revision number - names, path summaries, idle readers - is not covered here. A document the caller already holds is not covered either: what it reads after its own revision was removed is TXN-404's subject.

An XML collection keeps the document of a revision a query selected and answers later selections of
the same revision with it, so that they share one reader. A selection - `xn:doc` with a revision,
`xn:open` with an instant, `xn:open-revisions`, and the collection's `getDocument` methods - MUST
answer the document that the named resource holds at that revision or instant when the selection is
evaluated, exactly as a collection that kept nothing would:

- After a truncation (TXN-404) a number may name another revision. A document kept from before a
  truncation MUST NOT answer a selection made after it. The revision number alone does not identify
  a revision across a truncation; the resource incarnation id (FMT-209) with it does. This holds
  whichever session, database handle or thread of the process truncated.
- An instant selects the floor revision (VER-202) of the history that exists when the selection is
  evaluated. A later commit or a truncation may change which revision that is, so an instant MUST be
  resolved for every selection and MUST NOT be a key under which a document is kept.
- A kept document whose reader is closed MUST NOT be answered. The selection opens a new reader.
- When the collection releases the session of a resource or removes the resource, it MUST let go of the
  documents it kept for it. A store that creates and removes resources for a long time otherwise holds
  documents that no selection can be answered with.

Without a truncation and with its reader open, a kept document MUST be answered again, without
opening another reader. A repeated selection naming a kept revision MUST allocate at most its
existing lookup key (24 bytes on the pinned JVM layout). Replacing one MUST NOT close its reader:
a caller may still read a retained revision through a document it was given before. That reader
keeps its owner (QRY-802) and closes with the resource session at the latest.

### QRY-806 — The release of a failed query waits a bounded time

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `release` and `carry` of [ReadTransactionScope.java](../bundles/sirix-core/src/main/java/io/sirix/access/ReadTransactionScope.java); `executeInteractively` and `run` of [Main.java](../bundles/sirix-query/src/main/java/io/sirix/query/Main.java); `submitNext` and `close` of [RevisionPrefetcher.java](../bundles/sirix-core/src/main/java/io/sirix/axis/temporal/RevisionPrefetcher.java)
- **Verified by:** [StalledTaskReleaseTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/StalledTaskReleaseTest.java); [ReadTransactionScopeTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ReadTransactionScopeTest.java); [ReadTransactionScopePropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/ReadTransactionScopePropertyTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Issue 1636 ([write-up](../docs/postmortems/2026-12-25-shell-release-waits-forever.md)). Partial until the tests have passed in a default CI lane. Two waits are not covered: `sdb:item-history` whose one read fails waits for its other reads before it reports the failure, without a limit; and a query that waits for the result of a stalled read has not failed.

A *task* is a read the query started on another thread (QRY-802). It *stalls* when it does not end,
for example because the storage under it does not answer.

A failure boundary MUST give its query a bound, and `sirix-shell` gives two seconds. Nothing that
waits for the query's tasks may wait longer than the bound: neither the release nor a look-ahead axis
that the failing pipeline closes before it. Once one wait has reached the bound, no other wait for
this query's tasks may follow until they have ended, so that several stalled reads do not add up.
Tasks that end within the bound leave QRY-802 as it is. When a task still runs after the wait:

- the release MUST return and name every task that still runs, and no other: what it reads, the
  revision and the resource. The shell MUST print these names on standard error after the report of
  the failure, one line for each task, and then show its prompt;
- the release MUST NOT close any transaction of the failed query yet, whoever opened it, because a
  task can read through any of them. A look-ahead axis that is closed gives up only the readers of its
  own reads that have ended, which no task uses, and logs a warning with the time it waited;
- when the last of these tasks ends, every transaction of the query that is still open MUST be
  closed, also one that a task opened after the bound expired. Nobody has to ask for it. A failure to
  close one is suppressed on the failure of the query and does not keep another one open;
- an interrupt of the waiting thread MUST NOT shorten the wait, and MUST be handed back to it.

A later query MUST NOT wait for a task of an earlier one, and the release of a later failed query
MUST NOT close, name or wait for what belongs to an earlier one.

At its end the shell waits for tasks that still run once more, whichever of its queries began them,
for the same bound in all. If one still runs then, it names it and MUST end the process with a
failure status and without closing the stores, since closing them closes the reader under the task.
This loses no commit: a commit is durable when it is acknowledged (TXN-302). A transaction that was
never committed ends with the process.

The bound MUST cost nothing on the paths of a query that runs in no scope, and in a scope no page
read, no reader and no allocation for each task beyond the one object that carries it.

### QRY-807 — The shell loads its default document as the type the caller names

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `loadDefaultDocument` of [Main.java](../bundles/sirix-query/src/main/java/io/sirix/query/Main.java)
- **Verified by:** [ShellCommandLineTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ShellCommandLineTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** [Write-up](../docs/postmortems/2027-01-shell-json-default-document.md). Partial until the tests have passed in a default CI lane.

`sirix-shell -f <document>` loads a document and makes it the context item of every query of the
session. `-fType` names its type: `xml`, which is the default, or `json`. The order of the two options
MUST NOT matter. Any other type MUST be refused with an error that names the value and the two types,
and nothing is loaded; the type is never guessed from the name or the content.

`<document>` is a path of the file system or a URI, for both types alike. The document is stored in a
database of the shell's location that is named after the last segment of the path, and nowhere else: the
file, and the directory it lies in, MUST stay as they are. A document without such a segment MUST be
refused.

### QRY-808 — Every declared form of an index-creating function works

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `execute` of `CreatePathIndex`, `CreateCASIndex` and `CreateNameIndex` in [function/xml/index/create](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/index/create/CreatePathIndex.java) and [function/jn/index/create](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/index/create/CreatePathIndex.java); [ScanNameIndex.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/index/scan/ScanNameIndex.java)
- **Verified by:** [CreateIndexDeclaredFormsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/index/CreateIndexDeclaredFormsTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** [Write-up](../docs/postmortems/2027-01-create-index-one-argument.md). Partial until the tests have passed in a default CI lane.

`create-path-index`, `create-cas-index` and `create-name-index` exist in `xn:` and in `jn:` with the
document as their only mandatory argument. An argument that is left out MUST mean what the empty
sequence means in its place:

- paths left out: every path;
- names left out: every name;
- the type of a CAS index left out: `xs:string`.

The functions that scan an index keep the same meaning for their last argument: `()` for the paths or the
names of a scan MUST select every node the index covers.

So `jn:create-path-index($doc)` MUST create the same definition, number it the same way and answer the
same scans as `jn:create-path-index($doc, ())`.

### QRY-809 — A step that leads nowhere selects nothing

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `getAttribute` and `isAttributeOf` of [XmlDBNode.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBNode.java); `execute` of [GetPath.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/sdb/trx/GetPath.java) and [SelectParent.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/sdb/trx/SelectParent.java)
- **Verified by:** [DocumentNodeStepsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/DocumentNodeStepsTest.java)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** [Write-up](../docs/postmortems/2027-01-attribute-step-from-a-document.md). Partial until the tests have passed in a default CI lane. Not covered, because the cause lies in the query library: `..` is parsed as `parent::*`, so that it does not reach the document node; `<<` and `>>` leave out ancestors; and, when a program compiles with the library's own `CompileChain`, `preceding::` leaves out the nodes before the root element. The engine has no `fn:id`, `fn:idref`, `fn:element-with-id` or `fn:path`.

A node that has nothing on an axis, above all a document node, MUST give the empty sequence for a step on
that axis and MUST NOT raise an error (XPath 3.1, 3.3.2). A document node has no attribute, no parent, no
sibling, and nothing precedes or follows it. This holds

- for a step by a name as for a step without one: `$doc//@name` passes through the document node, through
  text and comments and through elements without that attribute, and MUST select the attributes there are;
- for whichever compile chain evaluates the query over SirixDB's nodes, `SirixCompileChain` or the query
  library's own `CompileChain`;
- with and without stored Dewey IDs;
- for the functions that step from an item, for XML and JSON: `sdb:select-parent` of the document node is
  empty, and so is `sdb:path` of a node that has no path, which the document node is. `sdb:path` MUST NOT
  answer with the path of another node.

In the programming interface of a node "nothing" is `null` for a single node. `isAttributeOf` is true for
an attribute and its element, and false for every other pair.

### QRY-810 — `following` and `preceding` from an attribute

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [FollowingAxis.java](../bundles/sirix-core/src/main/java/io/sirix/axis/FollowingAxis.java); [PrecedingAxis.java](../bundles/sirix-core/src/main/java/io/sirix/axis/PrecedingAxis.java)
- **Verified by:** [StepsFromAnAttributeTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/StepsFromAnAttributeTest.java); [XPathAxisTest.java](../bundles/sirix-core/src/test/java/io/sirix/service/xml/xpath/XPathAxisTest.java); [XmlDocumentOrderAxesPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/XmlDocumentOrderAxesPropertyTest.java) (every node of random documents against the definition)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** [Write-up](../docs/postmortems/2027-01-axes-from-an-attribute.md). Partial until the tests have passed in a default CI lane. Not covered, because the cause lies in the query library: when a program compiles with the library's own `CompileChain`, `following::` from an attribute leaves out the content of its element, and `preceding::` from an attribute is wrong as well. Index scans and vectorized scans replace steps over JSON only.

`following` holds the nodes that come after the context node in document order and are none of its
descendants, `preceding` the nodes that come before it and are none of its ancestors; neither holds an
attribute or a namespace (XPath 3.1, 3.3.2.1). An attribute stands after its element and before the
children of that element, and has no descendants. From an attribute, and in the programming interface from
a namespace as well,

- `following` MUST therefore give the descendants of its element and then what follows the element;
- `preceding` MUST give what precedes its element. The element is an ancestor and not on the axis.

This MUST hold for every node test and predicate, for a step from several attributes, which gives each node
once and in document order, for an attribute that an index function returned, with and without Dewey IDs,
and for the XPath engine of the library.

### QRY-811 — A JSON document node is printed as its value

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [JsonDBDocument.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBDocument.java):`rootValue`; [DocumentValues.java](../bundles/sirix-query/src/main/java/io/sirix/query/DocumentValues.java); [SirixStringSerializer.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixStringSerializer.java); [JsonDBSerializer.java](../bundles/sirix-query/src/main/java/io/sirix/query/JsonDBSerializer.java); [XmlDBSerializer.java](../bundles/sirix-query/src/main/java/io/sirix/query/XmlDBSerializer.java)
- **Verified by:** [JsonDocumentNodeOutputTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/JsonDocumentNodeOutputTest.java) (every serializer, every kind of value, alone, in sequences and inside constructed values); [ShellCommandLineTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ShellCommandLineTest.java) (the shell); [JsonDocumentNodeQueryTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/JsonDocumentNodeQueryTest.kt) (both query routes)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** [Write-up](../docs/postmortems/2027-01-json-document-node-output.md). Partial until the tests have passed in a default CI lane. The rule is about writing a result: in an expression a document node stays a node, and atomizing it is an error.

A query result that holds a JSON document node, such as the one `sdb:select-item($doc, 0)` returns, MUST
be written exactly as if the value of the document stood in its place: the object, the array or the single
string, number, boolean or `null` the document holds, in the revision of the node. A document that holds
nothing is written as `null`, as REST-203 says for a read.

This MUST hold for every serializer of SirixDB, that is for the shell, `xn:serialize`, the CLI, MCP and
both query routes of the server, with and without pretty printing; for a node that is the whole result, one
item of several, or a member at any depth of an object, array or sequence that the query constructed.

## Requirements — updates and revisions

### QRY-812 — The automatic commit saves every resource a query changed

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `commitJsonTrx`, `commitXmlTrx` of [SirixQueryContext.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java)
- **Verified by:** [AutomaticCommitTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/AutomaticCommitTest.java); over the server by the property of REST-231
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** The commit told the writers of two JSON resources apart by a number that is unique within one resource only. When the numbers were equal it left the second writer open: an embedded caller's change was lost when its session was closed, and a store that was closed published it without the message and the timestamp of the query ([write-up](../docs/postmortems/2027-01-lost-update.md)).

When an updating query has ended without an error under the automatic commit strategy, every resource it
changed MUST have exactly one new revision with its changes, and each of these revisions MUST carry the
commit message and timestamp of the query context. No writer the updates used stays open.

The resources are committed one after the other. There is no transaction over several resources.

### QRY-813 — An updating query is evaluated once

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [EvaluatedOnceModule.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/EvaluatedOnceModule.java); `compile` of [SirixCompileChain.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixCompileChain.java); [EvalQuery.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/EvalQuery.java); [PermissionCheckingQuery.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/PermissionCheckingQuery.kt)
- **Verified by:** [UpdatingQueryEvaluationTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/UpdatingQueryEvaluationTest.java); [HeldWriterUpdateTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/HeldWriterUpdateTest.java) (the explicit commit strategy); over the server [UpdatingQueryAnswerHttpTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/UpdatingQueryAnswerHttpTest.kt)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** The query library reads the lazy result of an updating query once to collect its updates and returns the same lazy result, so whoever wrote it out evaluated the query again, after the commit. That repeated every side effect, could raise an error for a change that was already saved, and created an index a second time: the server saved it in a revision of its own, and an embedded caller was left with an open writer it had not asked for. Under the explicit commit strategy the applied updates stayed in the list of the context, so the next query of the context, or the end of a query that had evaluated one with `bit:eval`, applied them again ([write-up](../docs/postmortems/2027-01-updating-query-evaluated-twice.md)). A query compiled with the chain of the library itself is not covered.

Running a query that a `SirixCompileChain` compiled and whose body is an updating expression, or evaluating
such a query with `bit:eval`, MUST evaluate the body exactly once, whether its result is executed,
serialized or read several times. Every side effect of a function happens once, and the updates are
applied after the evaluation has ended. An index created in such a query together with an update of the
same resource is part of the one revision the query saves. A variable the query declares has one value in
one run.

Updates are applied once under either commit strategy. What the writers hold after a query, or after a
nested evaluation, MUST NOT be applied to them again when the same context applies updates later.

A query that is not updating stays lazy, and MUST NOT pay for this.

### QRY-814 — An update never drops a revision it has not seen

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [WriterAdmission.java](../bundles/sirix-query/src/main/java/io/sirix/query/WriterAdmission.java); [RevisionConflictException.java](../bundles/sirix-query/src/main/java/io/sirix/query/RevisionConflictException.java); `isRevisionRequested` of [NodeReadOnlyTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeReadOnlyTrx.java); `basisFor` of [NodeTrx.java](../bundles/sirix-core/src/main/java/io/sirix/api/NodeTrx.java); [ChangeBasis.java](../bundles/sirix-core/src/main/java/io/sirix/api/ChangeBasis.java); [RevisionOrigin.java](../bundles/sirix-query/src/main/java/io/sirix/query/RevisionOrigin.java); [HistoryWalk.java](../bundles/sirix-core/src/main/java/io/sirix/axis/temporal/HistoryWalk.java)
- **Verified by:** [StaleUpdateTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/StaleUpdateTest.java); [HeldWriterUpdateTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/HeldWriterUpdateTest.java) (a writer that stays open); [RevisionOriginTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/RevisionOriginTest.java) (the origin of an item); [ChangeBasisTest.java](../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/ChangeBasisTest.java) (what a writer answers); [HistoryWalkOriginTest.java](../bundles/sirix-core/src/test/java/io/sirix/axis/temporal/HistoryWalkOriginTest.java) (the origin of the readers of a walk)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Before this requirement an update whose item came from a revision that was no longer the newest returned the resource to that revision first, so a change committed in between was missing from the newest revision although its writer had been told that it was saved ([write-up](../docs/postmortems/2027-01-lost-update.md)). The fault was in the query engine and reached embedded callers and the command line as well as the server.

An item a query updates, or a document whose indexes or revision it changes, was read from one revision.
What the query asked for decides what that revision means:

- The query *named* it: a revision number, a point in time, a range of revisions, or a navigation through
  the history to a revision that was not the newest. A caller that binds an item to a query names its
  revision by marking the reader (`markRevisionRequested`). The change then starts from that revision,
  and the commit publishes its content with the change as the newest revision (TXN-403).
- The query named none. The change then belongs to the newest revision.

The decision MUST follow what was asked for and MUST NOT be derived afterwards from revision numbers. A
reader whose origin is not known counts as one for which no revision was named. An item reached from
another item, and a reader opened to compute one, have the origin of the item they started from.

A change for which no revision was named MUST be applied only if the revision it was evaluated on is
still the newest one when the writer is taken. Commits of that same writer, while it is held, do not
count as foreign. Otherwise nothing of it is written, a writer opened for it is released, and the engine
MUST raise `sdb:SIRIXDBF0008` (`RevisionConflictException`) with the database, the resource, the revision
the change was evaluated on and the newest revision. The engine MUST NOT return the resource to an older
revision that the query did not name.

What a change is computed from counts like what it is applied to. When an evaluation has read the changed
resource at an older revision without naming one, by a second selection, through the context item or
through a bound variable, and another writer has committed in between, a change for which no revision was
named MUST be refused with the same error, with the older revision as the one it was evaluated on. A
commit of the query itself does not count as foreign. What the query reads from *other* resources is not
protected, because the engine has no transaction over two resources.

All changes one writer carries start from one revision. Several changes of a query that name the same
revision are all applied to it. A change that would need another starting point than the uncommitted
changes its writer already holds MUST be refused with `sdb:SIRIXDBF0009`, because either answer would
drop one of them.

Uncommitted changes that a caller's own writer held before the query are treated as the caller's. A
pending XML update is applied to what such a writer holds. A JSON update, a function that creates or
drops an index and `sdb:commit` return the writer to a revision the query *names* and discard them, as
`revertTo` does. They are never discarded for a change that names no revision.

The rule holds for every updating expression on JSON and XML, for the functions that create or drop an
index, and for `sdb:commit`, which raises the same error instead of publishing an older revision again.
Operations of the Java API that open a writer and change nodes through it always work on the newest
revision and are not affected.

A query that only reads waits for nobody: it keeps the revision of each resource it opens, in its own
context. A change pays for a comparison of revision numbers.

### QRY-815 — The updates of one query take their writers in one order

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `takeInOrder` and `giveBackUnused` of [WriterAdmission.java](../bundles/sirix-query/src/main/java/io/sirix/query/WriterAdmission.java); [ResourceId.java](../bundles/sirix-query/src/main/java/io/sirix/query/ResourceId.java); `takeWriters` of [QueryAttempts.kt](../bundles/sirix-rest-api/src/main/kotlin/io/sirix/rest/crud/QueryAttempts.kt)
- **Verified by:** [WriterOrderTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/WriterOrderTest.java); the last attempt of a request [WriterOrderOfAttemptTest.kt](../bundles/sirix-rest-api/src/test/kotlin/io/sirix/rest/crud/WriterOrderOfAttemptTest.kt)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Added on 2027-01-01. Before, each update took its writer when it was applied, in the order of the query text. Two queries that named the same resources in opposite orders each held what the other one waited for, until the bounded wait of five seconds ended and one of them failed. Two cases keep no order, because what they need is not known before: functions that change several resources while the query is evaluated take the writers one by one, and a caller that holds a writer already takes the others after it.

When the pending updates of a query change several resources of which the query holds no writer, the engine
MUST take all these writers before it applies the first update, in ascending order of the id of the database
and then the id of the resource, for JSON and XML alike. The last attempt of a request takes its writers in
the same order (REST-231). Queries whose resources are known before then never wait for each other in a
circle: who waits for a writer holds only writers that come before it.

If one of the writers cannot be taken, the query MUST give back those it has taken, and nothing is changed.
An update that finds nothing to change MUST save for its resource what it saves when it is the only one: its
writer is given back if no update asked for it. An updating query that changes one resource takes its writer
when it applies the update, and does nothing for an order.

### QRY-816 — A failed automatic commit leaves no writer and says what it saved

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `commitChanges` of [SirixQueryContext.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java); [PartialCommitException.java](../bundles/sirix-query/src/main/java/io/sirix/query/PartialCommitException.java)
- **Verified by:** [FailedAutomaticCommitTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/FailedAutomaticCommitTest.java) (a storage failure at every barrier of the commits)
- **Evidence class:** code+test (CI verification pending)
- **Gap/note:** Added on 2027-01-01. Before, the writers after the failed one stayed open with the changes of the query, so an embedded caller's next commit saved them, later writers of these resources waited in vain, and the error did not say that other resources were saved ([write-up](../docs/postmortems/2027-01-failed-commit-left-writers-open.md)). **Choice a maintainer could take differently:** a writer the caller held before the query is given up as well. It holds the changes of the query, which the automatic commit would have saved and closed with it.

When the commit of one of the resources an updating query changed fails (QRY-812), the engine MUST roll back
and close the writer of that resource and of every resource it has not committed yet. That includes a writer
the caller held before the query. Nothing the query changed there MUST be visible later, in no revision and
through no item that was read before, and the next writer of each resource MUST be admitted. A resource whose
commit has an unknown outcome stays fenced (TXN-705).

If at least one resource was committed, the failure MUST name each of them with its database and its new
revision (`PartialCommitException`), and MUST carry the failure of the commit as its cause. An error of the
machine keeps its type and carries this report as suppressed. If none was committed, the failure of the
commit is reported as it is, so a failure that carries no such report says that the automatic commit saved
nothing.

The updates of the failed query MUST NOT be applied again when the same context applies updates later: what
was committed would be changed twice.

## Requirements — diff functions

### QRY-901 — An `xn:diff` script applied to the first revision yields the second

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [XmlDiffScript.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/diff/XmlDiffScript.java); [Diff.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/diff/Diff.java); `checkNodeNamesOrValues` of [XmlFullDiff.java](../bundles/sirix-core/src/main/java/io/sirix/diff/XmlFullDiff.java); [AbstractDiff.java](../bundles/sirix-core/src/main/java/io/sirix/diff/AbstractDiff.java):`compareMovement`
- **Verified by:** [XmlDiffScriptPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/diff/XmlDiffScriptPropertyTest.java), random edits against a node-by-node oracle; [XmlDiffScriptTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/diff/XmlDiffScriptTest.java), the text of each kind of operation; [DiffNamespaceReplayTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/diff/DiffNamespaceReplayTest.java); [XmlProcessingInstructionDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/XmlProcessingInstructionDiffTest.java); [XmlTopLevelNodeDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/XmlTopLevelNodeDiffTest.java); [XmlMovedNeighbourDiffTest.java](../bundles/sirix-core/src/test/java/io/sirix/diff/XmlMovedNeighbourDiffTest.java) (the full and the structural diff for a neighbour that moved)
- **Evidence class:** code+test
- **Gap/note:** Partial, because one case lies in how an update is applied, not in the script: an empty comment inside an inserted element is dropped (#1686).

`xn:diff($db, $resource, $rev1, $rev2)` MUST answer an XQuery update script that names the document
of `$rev1`. Run on the unchanged resource, the script MUST produce a revision whose document equals
the document of `$rev2`. This MUST hold for every pair of retained revisions, adjacent or not and in
either order. When the documents are equal, the answer MUST be the empty sequence.

Two documents are *equal* when they have the same nodes in document order, each with the same depth,
kind, name with prefix and namespace URI, value and set of attributes, and each element with the same
namespace bindings in scope. Node keys are not part of it, because an inserted node is a new node;
neither is the order of attributes, nor whether a binding is declared on an element or inherited.
A prefix-only rename of an element, attribute or namespace binding MUST be reported as a name
change, even when its namespace URI and local name stay the same. The script MUST reproduce the
new prefix, and equal documents MUST still produce no script.

A node *stays* when both revisions hold it under the same parent and in the same order among the
nodes that stay. From the definition above it follows that:

- every node an operation addresses MUST exist in `$rev1`. An insertion MUST be placed by a sibling
  that stays or is replaced, or by the parent, and never by a node that `$rev1` does not hold;
- inserted siblings that stand next to each other MUST keep their order;
- an attribute MUST be addressed by the node that holds its name in `$rev1`, because insertions are
  applied before renames and deletions. An attribute removed and set again is a new value;
- an element whose own namespace declarations changed MUST be replaced as a whole, since the XQuery
  Update Facility has no expression that changes them, and no other operation may address a node
  inside it;
- when the root element of `$rev2` is another node than that of `$rev1`, or stands on the other side
  of a comment or processing instruction beside it, the script MUST replace the root element. It MUST
  NOT insert the new one and delete the old one, because insertions are applied first and a document
  has at most one root element
  ([JAPI-304](JAPI-java-api.md#japi-304--an-xml-document-has-at-most-one-root-element)). The
  neighbours keep their places around it; one that changed the side is deleted and inserted again;
- the nodes beside the root element MUST be compared like any other nodes, also when the first
  top-level node did not change;
- names in a namespace MUST carry their URI, because the script declares no prefix;
- values and names MUST be written so that the query parser reads back exactly the same characters,
  including quotes, backslashes, ampersands, braces, carriage returns and other line ends, characters
  outside the Basic Multilingual Plane, and text of white space only.

A revision the resource does not have MUST fail the call.

### QRY-902 — A diff borrows the session of the resource

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [Diff.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/diff/Diff.java); [XmlDiffScript.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/diff/XmlDiffScript.java); [Diff.java of `jn:diff`](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/diff/Diff.java)
- **Verified by:** [XmlDiffSessionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/diff/XmlDiffSessionTest.java); the property of QRY-901 checks the open transactions around every diff
- **Evidence class:** code+test
- **Gap/note:** Partial until its tests have passed in a default CI lane for an assessed baseline. `jn:diff` never closed the session; the readers it opens are QRY-803.

A database hands out one session per resource and owns its lifetime (QRY-801). `xn:diff` and
`jn:diff` MUST NOT close it, whether they answer or fail. A document that the query context read
before the call, from the collection's cache as well, MUST stay readable after it, a second diff
MUST answer the same, and a writer that was open during the call MUST be able to commit. `xn:diff`
MUST close every transaction it opened before it returns or fails, and MUST NOT close another one.

## Requirements — XML valid time

### QRY-910 — XML temporal functions

- **Level:** MUST
- **Status:** partial
- **Since:** 1.0
- **Code:** [XMLFun.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/XMLFun.java); [ValidAt.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/temporal/ValidAt.java); [OpenBitemporal.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/temporal/OpenBitemporal.java); [XmlTemporalSource.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/temporal/XmlTemporalSource.java); [XmlValidTimeScan.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/xml/temporal/XmlValidTimeScan.java); [GetValidFrom.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/sdb/trx/GetValidFrom.java); [GetValidTo.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/sdb/trx/GetValidTo.java); [ReadOnlyQuery.java](../bundles/sirix-mcp/src/main/java/io/sirix/mcp/ReadOnlyQuery.java)
- **Verified by:** [XmlTemporalFunctionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/temporal/XmlTemporalFunctionsTest.java); [XmlTemporalReadOnlyQueryTest.java](../bundles/sirix-mcp/src/test/java/io/sirix/mcp/XmlTemporalReadOnlyQueryTest.java); [ReaderOwnershipTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/ReaderOwnershipTest.java); [XmlValidTimeBoundReaderAllocationBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/budget/XmlValidTimeBoundReaderAllocationBudgetTest.java); [XmlAbsentValidTimeBoundAllocationBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/budget/XmlAbsentValidTimeBoundAllocationBudgetTest.java); [XmlCollectionQueryRegressionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/XmlCollectionQueryRegressionTest.java); **Planned:** XmlValidTimeIndexDifferentialProperty; XmlValidTimeWorkBudgetTest
- **Evidence class:** code+test (source inspection)
- **Gap/note:** Implemented: `xn:valid-at`, `xn:open-bitemporal`, `sdb:valid-from` and `sdb:valid-to`, on the exact scan. Not implemented, and not registered: `xn:create-valid-time-index`, `xn:drop-valid-time-index`, `xn:scan-valid-time-index` and the index route (VER-403). No optimizer rewrite is specified for XML: a FLWOR that compares the bounds itself is evaluated as written. Covers NATIVE-204 for XML once the native library calls the same code. The wording `Resource not found` is misleading for a resource that exists but held no document at the requested transaction time; both models say it and it is not changed here.

These functions MUST exist and mean for XML records what the `jn:` function of the same name means
for JSON records:

| Function | Result |
|---|---|
| `xn:valid-at($coll, $res, $validTime)` | records of the latest revision with start <= t <= end |
| `xn:open-bitemporal($coll, $res, $transactionTime, $validTime)` | records of the revision current at the transaction time with start <= t < end |
| `xn:create-valid-time-index($doc)` | creates the index if none exists; returns its definition |
| `xn:drop-valid-time-index($doc)`, `($doc, $id)` | drops the index; older revisions keep it |
| `xn:scan-valid-time-index($doc, $validTime)` | as `xn:valid-at`, on the revision of `$doc` |

They MUST return element nodes bound to the selected revision, use the index when one exists and the
view is not that of a writer, and use the exact scan otherwise. Both routes MUST return the same
records. The index route returns them by ascending node key and the scan in document order; the two
orders can differ once a record was inserted before an older one, so a caller that needs an order
asks for it. A resource without valid-time paths MUST raise the error that JSON raises. A refused call
MUST open no reader (QRY-804).

Where a call finds no document it MUST raise what the `jn:` function of the same name raises. Three
cases reach that: a transaction time before the resource's first commit, a resource whose only
revision is the internal empty one, and a resource that does not exist. The first two MUST be the
query error `Resource not found: <res>`, the third the engine's refusal to open the resource, naming
its path.

`sdb:valid-from` and `sdb:valid-to` MUST return the parsed bound of an XML element, by the same
configured path, and the empty sequence where the JSON form does. They run once per row, so the
configured paths MUST be parsed with the resource's configuration and MUST NOT be parsed, or raise,
per row.

A bound a record does not carry is the open-ended record of VER-402, not an error: the configured
attribute or child element is absent, or it is there and holds no text. Answering such a bound MUST
NOT raise, and MUST NOT cost more per row than reading, parsing and answering a bound that is there -
neither in the scan nor in the two bound readers.

A point in time names a revision and nothing else (VER-202). A lookup by a point MUST therefore read
through the document the same revision number reads through, and MUST NOT retain a reader of its own:
after the same commits, lookups by a point MUST leave the open readers that lookups by the revision
number leave.

Creating and dropping an index are writes: they MUST pass the mutation authorization, be refused in a
result window (REST-219), and be refused by the read-only MCP tool, whose list already names both.

A query answered by the index MUST NOT read a record that its postings exclude, and MUST NOT read the
bounds of a record whose interval the index holds exactly.

## Requirements — items and their cursor

### QRY-930 — An answer about an item does not depend on what was asked before

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `getTrx` of [JsonDBObject.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBObject.java), [AbstractJsonDBArray.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/AbstractJsonDBArray.java) and [StructuredDBItem.java](../bundles/sirix-query/src/main/java/io/sirix/query/StructuredDBItem.java); [AbstractScanIndex.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/jn/index/scan/AbstractScanIndex.java) of `jn:` and `xn:`; [LevelOrder.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/sdb/trx/LevelOrder.java)
- **Verified by:** [StoredItemPositionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/StoredItemPositionTest.java); [StoredItemPathPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/StoredItemPathPropertyTest.java); [XmlSequencePassesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/xml/index/XmlSequencePassesTest.java); [IndexRoutedGroupWorkBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/budget/IndexRoutedGroupWorkBudgetTest.java) (an index route does not move the cursor); [ItemsOfSeveralRevisionsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/json/ItemsOfSeveralRevisionsTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Partial until its tests have passed in a default CI lane for an assessed baseline. `sdb:level-order` gives the right siblings of its start node first; whether it should is not decided here.

The items of a query that belong to one transaction share its cursor. A function that is given an item
MUST answer for that item, whichever items were read, compared or navigated before: the transaction an
item hands out stands on the item, unless the transaction is closed.

A sequence that a function returns MUST give the same items on every pass over it, as long as no update
lies between the passes. A pass opens what it uses up, such as an axis or the iterator of an index.

Placing the cursor MUST NOT open a transaction or allocate.

What does not depend on the cursor, such as the revision, the reader and the session of an item, MUST
be read without placing it. A route that serves rows from an index MUST NOT go back to its document
for each row.

### QRY-931 — The path of an item names its place

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [JsonItemPaths.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonItemPaths.java); [GetPath.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/sdb/trx/GetPath.java)
- **Verified by:** [StoredItemPathPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/StoredItemPathPropertyTest.java); [JsonItemPathsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/json/JsonItemPathsTest.java) (cursor moves); [StoredItemPositionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/StoredItemPositionTest.java); [GetPathTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/sdb/trx/GetPathTest.java); [GetPathNodeStoreTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/sdb/trx/GetPathNodeStoreTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Partial until its tests have passed in a default CI lane for an assessed baseline. A query that asks for the elements of an array in no order at all still counts from the start of the array or from the element asked last, whichever is nearer. Choice: an array ends its path with `/[]`, as named arrays already did, so that the text without its numbers is the path an index definition uses. Ending it with the array's own name or position would be shorter, but `/a` would then be the array where a definition says `/a/[]`. The path a revision diff reports is not changed.

`sdb:path` of a JSON item MUST be the steps from the root of its document to the item, in order:

| Step | Text |
|---|---|
| the member with the name `n` of an object | `/n`, with the spelling of CONF-116 for the empty name |
| the element at position `p` of an array, counted from 0 | `/[p]` |
| the item itself, if it is an array | a last `/[]` |

Hence the root array has the path `/[]`, its first element `/[0]`, and an array at position 4 of the
member `t` the path `/t/[4]/[]`. Every element has a path, whatever its kind. The path is empty for a
document, for the root of a document that is no array, and in a resource without a path summary.

The position MUST be the one the element has in the revision of the item. Asking for the paths of all
elements of an array in document order, or in the reverse order, MUST take a number of cursor moves
linear in the number of elements.

## Requirements — index routes

### QRY-940 — An index gives what the scan gives

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [RepeatedNames.java](../bundles/sirix-core/src/main/java/io/sirix/index/path/summary/RepeatedNames.java), [SirixVectorizedExecutor.java](../bundles/sirix-query/src/main/java/io/sirix/query/scan/SirixVectorizedExecutor.java):`usesRepeatedName`, [TemporalAggregateRoute.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/translator/TemporalAggregateRoute.java), [JsonSteps.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/walker/json/JsonSteps.java), [AbstractJsonPathWalker.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/walker/json/AbstractJsonPathWalker.java), [JsonCASStep.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/walker/json/JsonCASStep.java), [IndexExpr.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/expression/IndexExpr.java)
- **Verified by:** [TemporalAggregateGroupTypesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/TemporalAggregateGroupTypesTest.java); [IndexAnswersPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/IndexAnswersPropertyTest.java); [IndexAnswersTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/IndexAnswersTest.java); [RepeatedNamesPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/RepeatedNamesPropertyTest.java); [RepeatedNamesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/RepeatedNamesTest.java); [IndexFormsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/IndexFormsTest.java); [IndexKeysTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/compiler/expression/IndexKeysTest.java); [IndexRouteWorkBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/budget/IndexRouteWorkBudgetTest.java); [MinimumDocumentSizeTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/compiler/optimizer/walker/json/MinimumDocumentSizeTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Partial until its tests have passed in a default CI lane for an assessed baseline. See *Order* below; it could be closed by leaving every resource without DeweyIDs to
  the scan. In a resource without a path summary the vectorized executor still sees a later member of a repeated name; the costs
  are in [REPEATED_NAMES.md](../docs/REPEATED_NAMES.md#a-resource-without-a-path-summary).

The optimizer MAY answer a path expression over a stored document, or a filter over one, from a CAS, PATH
or NAME index. The answer MUST hold the items that the same query gives without the index, each as often,
in every revision that has the index, for every versioning type.

**Steps.** Such an expression is a chain of steps from `jn:doc` or `jn:open`: a member name, all elements
of an array (`[]`) or one position of it. The variable of a `let` stands for its chain. The variable of a
`for` does not: it is another item for each tuple. A step whose name or position is not a literal, and a
`let` variable behind a `group by`, end the attempt.

**Filters.** A CAS index serves `[?p op v]` and `[?p op v and p op w]`, where `p` is a chain of steps from
`$$` that ends in a name, `v` and `w` are literals and `op` is `eq`, `lt`, `le`, `gt`, `ge` or its general
form. With `and`, both sides MUST have the same `p`, the first a lower and the second an upper bound. Any
other comparison, `ne` and `!=` with it, MUST be left to the scan. So MUST an order comparison with a truth
value: the scan of this version takes `true` as the lower one, XQuery `false`. If `p` steps over all elements of an
array, one element can meet the first bound and another one the second; general comparisons with two
bounds are then left to the scan.

**The item of an indexed value.** A member and its value are one node, and so are an array and the place
it takes. Each step of a chain therefore is one move from a node to its parent, whatever the kinds of the
nodes are. An indexed value belongs to the item as many moves above it as `p` has steps.

**Errors.** Where the scan ends with an error because of an item that does not belong to the answer, for
instance a text compared with a number, the index MAY answer without it (XQuery 3.1, 2.3.4). It MUST NOT
answer with an item whose own test raises an error: it leaves the query to the scan. A negative position
outside of its array MUST raise an error. If two items cause an error, either MAY be reported.

**Null.** JSON null is lower than every other value (JSONiq 1.0, value comparisons), and no CAS index has it.
An index of numbers records that it lacks a value, and its filters are left to the scan. For texts, a filter
with an upper bound alone MUST be left to the scan unless the index has as many entries of
the path class as the path summary counts nodes.

**Order.** The items MUST come in document order if the resource stores DeweyIDs. If it does not, they
MUST come by ascending node key. This is document order unless a node was inserted in front of an older
one. A query that needs the order in such a document asks for it.

**Repeated names.** If an object has a name twice, the first member in the order of the document counts, on every
route. An item, a count, a sum, a filter and a group MUST NOT see a later one.

Nobody searches for a repetition when a query runs: the path class of a member says whether it may be repeated
([FMT-506](FMT-disk-format.md#fmt-506--the-flag-of-a-repeated-member-name)).

- A route that takes members by the class of their path, which are the CAS, PATH and NAME indexes, a projection
  index and every form of the vectorized executor, MUST read the flag of each class of an object member along each path
  that it uses, once for each query and revision. If one has the flag, the route MUST leave the query to the scan.
- If a route knows its members by their name alone, the classes are all those with this name.
- A CAS lookup that only chooses elements for a loop, whose condition the query still tests, need not read a flag: an
  element that was found by a later member fails that test.
- If no flag is set, the route MUST NOT look for a repetition in any other way.

**Small documents.** Every lookup, of a path and of a filter, MUST be left to the scan if the document has fewer
nodes below its document node than `org.sirix.xquery.optimize.min.node.number`. The default is 0, so that every
document uses its indexes.

**Work.** For each posting the route MUST NOT move the cursor more often than once for each step between
the indexed node and the first position that has to be checked, plus the moves that a position needs.

### QRY-941 — An index does not change an update

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [AbstractJsonPathWalker.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/optimizer/walker/json/AbstractJsonPathWalker.java):`isUpdatedPlace`; [IndexExpr.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/expression/IndexExpr.java)
- **Verified by:** [IndexUpdatesPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/IndexUpdatesPropertyTest.java); [IndexUpdatesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/IndexUpdatesTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Partial until its tests have passed in a default CI lane for an assessed baseline.

`insert json`, `append json`, `delete json`, `replace json value of` and `rename json` MUST have the same effect with
an index of any kind as without one, and MUST be refused in the same cases with the same error code.

The target of `delete`, `replace` and `rename` is a place: a record and a member, or an array and a position. If the
target ends in such a step, the optimizer MUST NOT replace the target as a whole, neither by a lookup nor by the empty
sequence. It MAY look up the record or the array. The target of `insert` and `append` is a value, and a lookup MAY
give it.

### QRY-942 — An index of moments and durations answers what the values answer

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [InstantKeyCodec.java](../bundles/sirix-core/src/main/java/io/sirix/index/InstantKeyCodec.java):`encode`, `decode`; [CASKeySerializer.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/CASKeySerializer.java):`hasOneKeyPerValue`; [CASIndex.java](../bundles/sirix-core/src/main/java/io/sirix/index/cas/CASIndex.java)
- **Verified by:** [CASMomentDifferentialTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/function/jn/index/CASMomentDifferentialTest.java); [CASKeySerializerEdgeCaseTest.java](../bundles/sirix-core/src/test/java/io/sirix/index/hot/CASKeySerializerEdgeCaseTest.java):`keysAgreeWithTheValues`
- **Evidence class:** code+test (local execution)
- **Gap/note:** Partial until its tests have passed in a default CI lane for an assessed baseline. An equality search of a part of a date, and a range of durations, read the whole index; keys that could be searched would change the format.

A CAS index whose type is a date, a time, a part of a date (`xs:gYear` and its relatives) or a duration MUST find
exactly the nodes whose values satisfy the comparison, for one path, for several and for the whole index.

1. Dates and times are compared as moments. A value without a timezone is one in UTC (XPath 3.1, implicit timezone, as
   this engine defines it). `2020` and `2020Z` are one value, and so are `2020-01-01T00:00:00` and
   `2019-12-31T23:00:00-01:00`.
2. Durations of one length are one value, whatever they are written like, and a duration of length zero has no sign.
3. Every value of the type can be stored in an indexed field, also one whose moment lies in another year in UTC than the
   type can hold.

### QRY-943 — The implicit timezone is UTC

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [SirixQueryContext.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java):`getDateTime`, `getImplicitTimezone`; [DateTimeToInstant.java](../bundles/sirix-query/src/main/java/io/sirix/query/function/DateTimeToInstant.java)
- **Verified by:** [SirixQueryContextTimeTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/SirixQueryContextTimeTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Partial until its tests have passed in a default CI lane for an assessed baseline.

The implicit timezone of every query is UTC, whatever the timezone of the machine is: `implicit-timezone()` is `PT0S`,
`current-dateTime()`, `current-date()` and `current-time()` are in UTC, and the functions that adjust a date or time to
the implicit timezone take UTC. Stored data is compared and indexed by the same rule
([QRY-942](#qry-942--an-index-of-moments-and-durations-answers-what-the-values-answer)), so an answer does not change
with the machine that gives it.

### QRY-944 — A route over columns gives what the interpreter gives

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [SirixVectorizedExecutor.java](../bundles/sirix-query/src/main/java/io/sirix/query/scan/SirixVectorizedExecutor.java); [SirixTranslator.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/translator/SirixTranslator.java):`functionCall`
- **Verified by:** [ValueRoutesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/ValueRoutesTest.java); [ValueRoutesPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/ValueRoutesPropertyTest.java) (random documents and queries, without an index, with indexes of values and with a projection); [LiveWriterArrayFieldRegressionTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/LiveWriterArrayFieldRegressionTest.java) (rule 1 on an open write transaction); [TypedGroupByDifferentialTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/scan/TypedGroupByDifferentialTest.java) (rule 2)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Partial until its tests have passed in a default CI lane for an assessed baseline.

A query that a scan of columns, an index or a projection answers MUST have the answer of the interpreter. A route that
cannot give it MUST leave the query to the interpreter and MUST NOT raise an error of its own. In particular:

1. a condition applies to every function over the selected records, `count(distinct-values(…))` included;
2. groups that depend on the order of the records, because one number is equal to two that are not equal to each other
   or because equal numbers have different texts, are those of the interpreter;
3. `-0.0` is equal to 0 in a condition, whether it is stored or written in the query;
4. `min` and `max` return the value that wins with its own type: of 5000000 and 1.0E0 the maximum is 5000000, not 5.0E6;
5. an integer and an `xs:double` are compared as doubles, also from 2^53 on, where several integers are equal to one
   double.

Which one of 0 and `-0.0` is the minimum or maximum is open, as the specification of `fn:min` and `fn:max` says.

## Requirements — updates of JSON documents

### QRY-950 — The updates of a query make one change

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [StoredItems.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/StoredItems.java):`writerOn`; [JsonDBObject.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBObject.java), [AbstractJsonDBArray.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/AbstractJsonDBArray.java), [JsonDBItem.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBItem.java); [SirixQueryContext.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java):`applyUpdates`
- **Verified by:** [JsonUpdatesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/json/JsonUpdatesTest.java); [JsonUpdatesModelTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/json/JsonUpdatesModelTest.java) (random updates against a model); [ObjectMemberPositionWorkBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/budget/ObjectMemberPositionWorkBudgetTest.java) (clause 7); [SirixQueryContextFailedApplyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/SirixQueryContextFailedApplyTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Partial until its tests have passed in a default CI lane for an assessed baseline. Before, one of two revisions won and the updates of the other one were lost without a word.

A query that updates a resource adds one revision to it. That revision is the one the updated items were read from,
changed by every update of the query, each applied once. An object is inserted into an object member by member, so an
object without members is no update, and a query without an update adds no revision.

1. If the query names an older revision for the items (QRY-814), the new revision builds on the older one. All updates
   of the query MUST be in it, not only the last. The older revision itself and those after it stay as they are.
2. With the commit strategy `EXPLICIT`, several queries MAY add to the revision that is not committed yet, if all of
   them update items of the revision it builds on, or items of the writer itself.
3. Updates that would have to build on two revisions of one resource MUST be refused. Which ones these are, and with
   which error, is stated in QRY-814.
4. If an update of the query removes or replaces an object or array, another update of the same query of what was in it
   MUST have no effect. It MUST NOT change anything else.
5. An inserted member whose value is the empty sequence is stored as null, which is what the same object prints.
6. A query that fails MUST change nothing: no revision is added, and the newest one has its content.
7. The work of an update of one member of an object of a committed revision MUST grow at most in proportion to the
   number of its members. The names and the values of such an object can therefore be read by position, one after the
   other, with a constant number of moves of the cursor for each.

### QRY-951 — A stored array or object is one item, whoever reads it

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [StoredItems.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/StoredItems.java):`sameState`; `equals` and `hashCode` of [AbstractJsonDBArray.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/AbstractJsonDBArray.java), [JsonDBArraySlice.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBArraySlice.java) and [JsonDBObject.java](../bundles/sirix-query/src/main/java/io/sirix/query/json/JsonDBObject.java)
- **Verified by:** [StoredItemIdentityTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/json/StoredItemIdentityTest.java); [JsonUpdatesTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/json/JsonUpdatesTest.java) (items of a writer); [StoredItemComparisonAllocationBudgetTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/budget/StoredItemComparisonAllocationBudgetTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Partial until its tests have passed in a default CI lane for an assessed baseline.

The engine gathers the pending updates of one array or object in a hash table. Two items MUST therefore be equal, and
have the same hash code, if they stand for the same array or object: the same node of the same revision of the same
resource of the same database, read by readers in both cases or by the writer in both. Two items MUST NOT be equal if
any of these differ, whatever their content is. The array of the names of an object and the array of its values are
items of their own, and so is each slice of an array, with its bounds.

A comparison or a hash code MUST NOT move a cursor, read a page or allocate. It MUST NOT fail for an item whose
transaction is closed; of two items of different transactions, one of which is closed, it MAY say that they differ.

An item of a reader MUST keep showing the revision it was read from. An update of the item changes the writer's state
only.

A program can also read an item through the writer itself. It shows what the writer holds. As content of an update it is
copied before the update, so it can be inserted into itself: the copy is what it was, and the insertion ends.

### QRY-952 — The names of an XML element count after all updates of a query

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [StoredXmlUpdate.java](../bundles/sirix-query/src/main/java/io/sirix/query/StoredXmlUpdate.java); [SirixQueryContext.java](../bundles/sirix-query/src/main/java/io/sirix/query/SirixQueryContext.java):`applyXmlUpdates`; [XmlDBNode.java](../bundles/sirix-query/src/main/java/io/sirix/query/node/XmlDBNode.java):`declarePrefix`
- **Verified by:** [StoredAttributeUpdateTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/StoredAttributeUpdateTest.java)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Partial until its tests have passed in a default CI lane for an assessed baseline.

A stored XML document takes the updates of a query as XQuery Update 1.0 §3.2.2 says, like a document in memory.

1. The names of an element, of its attributes and of its namespaces are checked against the state after all updates:
   two attributes may exchange their names, and an attribute may be deleted and inserted in one query.
2. If an element would have two attributes of one name the query fails with `XUDY0021`. A prefix that is bound to
   another namespace at the element gives `XUDY0023`, and two updates that bind one prefix to two namespaces give
   `XUDY0024`.
3. The state before the query is the one of the open writer, if there is one.
4. A query that fails adds no revision.
5. A new name with a prefix that is not in scope brings its namespace declaration.

### QRY-953 — A step does not ask where a node comes from

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [SirixTranslator.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/translator/SirixTranslator.java):`axis`
- **Verified by:** [ConstructedNodeStepsTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/ConstructedNodeStepsTest.java); [StoredXmlPathPropertyTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/StoredXmlPathPropertyTest.java) (random paths)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Partial until its tests have passed in a default CI lane for an assessed baseline.

A query can take a step on each axis from a node that it has constructed, as from one of a store, and one path can go
over both (XPath 3.1 §3.3.2). The answer MUST be the same as without a store: each node once and in document order, with
and without stored Dewey IDs.

### QRY-954 — The axes that go back give their nodes in document order

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [SirixTranslator.java](../bundles/sirix-query/src/main/java/io/sirix/query/compiler/translator/SirixTranslator.java):`AncestorOrSelf`, `Preceding`; [PrecedingInDocumentOrderAxis.java](../bundles/sirix-core/src/main/java/io/sirix/axis/PrecedingInDocumentOrderAxis.java); [ReversedNodeStream.java](../bundles/sirix-query/src/main/java/io/sirix/query/stream/node/ReversedNodeStream.java)
- **Verified by:** [PositionOnAReverseAxisTest.java](../bundles/sirix-query/src/test/java/io/sirix/query/node/PositionOnAReverseAxisTest.java); [XmlDocumentOrderAxesPropertyTest.java](../bundles/sirix-core/src/test/java/io/sirix/property/XmlDocumentOrderAxesPropertyTest.java) (`preceding` from every node of random documents); [PrecedingInDocumentOrderAxisTest.java](../bundles/sirix-core/src/test/java/io/sirix/axis/PrecedingInDocumentOrderAxisTest.java) (clause 3)
- **Evidence class:** code+test (local execution)
- **Gap/note:** Partial until its tests have passed in a default CI lane for an assessed baseline.

`ancestor`, `ancestor-or-self`, `preceding` and `preceding-sibling` are reverse axes (XPath 3.1 §3.3.2.1).

1. In a predicate the position of a node on such an axis counts back from the context node (XPath 3.1 §3.3.3):
   `ancestor::*[1]` MUST be the parent, `preceding::p[1]` the nearest `p` before the context node and `ancestor::*[last()]`
   the root element.
2. The result of the step MUST be in document order, each node once. The stream that SirixDB gives the query engine for one
   context node MUST therefore be in document order already; the engine turns it round to count, and need not sort it.
3. `preceding` MUST read each node before the context node at most once, and MUST NOT hold the nodes that it has given.

## Decisions (maintainer, 2026-11-28)

| # | Question | Decided | Why |
|---|---|---|---|
| D1 | How brackit represents a nested member path (QRY-102) | A new sealed subtype `ArrayContainsPath(List<String> path, String value)`, with `ArrayContains` kept for depth 1, landed in three steps: a sirix change that compiles against both brackit snapshots, then the brackit change, then the sirix route. Rejected: changing `ArrayContains` itself to carry a path | Additive: the existing depth-1 leaf and its tests stay untouched |
| D2 | Default of the route switch | Default and evidence gates are specified in QRY-601. Rejected: opt-in, like `arrayContainsColumnar` | The shape is exact or refused by construction, and a route kept opt-in is not used by the benchmark it was built for |
| D3 | A membership (set) column in projection indexes, so the indexed route can answer the same shape | A separate specification after this route lands, not part of this chapter | It is an index-format change (FMT/CONF) with its own build and maintenance cost |
| D4 | Whether the QRY-504 time target and the QRY-502 4 KiB tolerance are gates | The time target is informational and the CONV-302 verdict is the gate. The tolerance is fixed by the first measurement and is never widened after that. Rejected: hard gates now | A time figure from one rig is not a portable gate; the timed verdict already decides faster or slower |

## Deferred work

The projection-index membership column (D3) gets its own specification. Disjunctions that contain a membership leaf, membership over arrays of objects (`$r.a[].b`),
numeric and boolean literals in membership tests, nested `N` (`$r.user.score`), and group-by over
this filter keep their current route. Serving `avg`, `min` and `max` is a later extension.
None of them is claimed by QRY-101.

Bounding the XQuery temporal axes on XML nodes by QRY-801's resolver is deferred: brackit steps them
through the node, with no query context to carry the resolver, so they read the head. Until that is
closed, QRY-801 claims the JSON temporal functions only.

## Traceability

| Requirement | Verification | Status |
|---|---|---|
| QRY-101 | sirix `NestedArrayMembershipDetectionTest`; brackit-local counterpart | proposed |
| QRY-102 | sirix `PredicateNodeMemberPathTest`; brackit-local counterpart; sirix compile against both snapshots | proposed |
| QRY-103 | sirix `NestedArrayMembershipDetectionTest` negative table (enabled); brackit-local counterpart planned | proposed |
| QRY-201 | `RegionPredicatedAggregateDifferentialTest`; jqwik `RegionPredicatedAggregateProperty` | proposed |
| QRY-202 | `RegionPredicatedAggregateDifferentialTest` rows E1–E9 | proposed |
| QRY-203 | `RegionPredicatedAggregateDifferentialTest` rows T1–T8 | proposed |
| QRY-204 | `RegionPredicatedAggregateDifferentialTest` rows N1–N3 | proposed |
| QRY-206 | `GroupByManyValuesTest`; jqwik `GroupingAndMembershipPropertyTest`; `GroupTableTest`; `CompressedTextRoutesTest`; `CompressedFieldTextReadTest`; `GroupTableAllocationBudgetTest` | partial |
| QRY-207 | `MembershipBehindAggregatesTest`; jqwik `GroupingAndMembershipPropertyTest` | partial |
| QRY-208 | jqwik `WhereConditionPropertyTest`; `WhereConditionTest`; `WhereRulesTest`; `WhereOrderTest`; `TextComparisonExprTest`; `CheapFirstConjunctTest`; `WhereConditionWorkBudgetTest`; `ValueKindsAllocationBudgetTest`; `ValueKindsOnReadTest`; `SlotKindsOfAPageTest`; `ValueKindsOfNamesTest`; jqwik `SirixLZ77PrefixDecodeTest` | partial |
| QRY-209 | `PageSkipRegistryTest`; `WhereConditionTest`; jqwik `WhereConditionPropertyTest`; jqwik `PageSkipRevisionPropertyTest`; `VectorizedAnswersAfterTruncateTest` | partial |
| QRY-301 | `RegionPredicatedAggregateScopeTest` with mutation seams | proposed |
| QRY-302 | `RegionPredicatedAggregateAttributionTest`; QRY-501 fixture | proposed |
| QRY-303 | `RegionPredicatedAggregateSeamTest` | proposed |
| QRY-304 | `RegionPredicatedAggregateDifferentialTest` outcome column; mixed-page fixture | proposed |
| QRY-401 | `RegionPredicatedAggregateThreadsTest` | proposed |
| QRY-402 | `RegionPredicatedAggregateVersioningTest` | proposed |
| QRY-403 | `RegionPredicatedAggregateVersioningTest` interleaving; cache-key test | proposed |
| QRY-501 | `RegionPredicatedAggregateWorkBudgetTest` with positive and negative controls | proposed |
| QRY-502 | `RegionPredicatedAggregateAllocationBudgetTest` | proposed |
| QRY-503 | counter assertions in every test above | proposed |
| QRY-504 | `RegionPredicatedAggregateDifferentialTest.composedObjectServesAdminSum`; CONV-302 timed verdict on the Lemire 5M corpus | proposed |
| QRY-601 | `RegionPredicatedAggregateDifferentialTest` switch-off run; `RegionPredicatedAggregateStartupTest` fresh-JVM switches; default flip carries QRY-501 and QRY-504 evidence | proposed |
| QRY-701 | See [QRY-701 verification](#qry-701--sdbdescendant-count-answers-or-refuses). | partial |
| QRY-702 | See [QRY-702 verification](#qry-702--planner-estimates-never-depend-on-the-refusing-getter). | partial |
| QRY-801 | `ImplicitRevisionResolverTest`; REST-403's `QueryRevisionPagingTest` route table, `PinnedJsonCollectionTest` and `PinnedXmlCollectionTest` | partial |
| QRY-802 | `FailedQueryReaderReleaseTest`; `ReadTransactionScopeTest`; jqwik `ReadTransactionScopePropertyTest`; `ReadTransactionReleaseFailureTest` | partial |
| QRY-803 | `DiffReaderReleaseTest` | partial |
| QRY-804 | `ReaderOwnershipTest`; `RoutedReaderOwnershipTest`; `ReaderOwnershipFailureTest`; jqwik `ReaderOwnershipPropertyTest`; `TemporalAxisReaderOwnershipTest` | partial |
| QRY-805 | `XmlKeptDocumentTest`; jqwik `XmlKeptDocumentPropertyTest`; `XmlMoveSelectionHistoryTest`; `XmlKeptDocumentAllocationBudgetTest` | partial |
| QRY-806 | `StalledTaskReleaseTest`; `ReadTransactionScopeTest`; jqwik `ReadTransactionScopePropertyTest` | partial |
| QRY-807 | `ShellCommandLineTest` | partial |
| QRY-808 | `CreateIndexDeclaredFormsTest` | partial |
| QRY-809 | `DocumentNodeStepsTest` | partial |
| QRY-810 | `StepsFromAnAttributeTest`; `XPathAxisTest`; jqwik `XmlDocumentOrderAxesPropertyTest` | partial |
| QRY-811 | `JsonDocumentNodeOutputTest`; `ShellCommandLineTest`; `JsonDocumentNodeQueryTest` | partial |
| QRY-812 | `AutomaticCommitTest`; over the server jqwik `OverlappingUpdateProperty` | partial |
| QRY-813 | `UpdatingQueryEvaluationTest`; over the server `UpdatingQueryAnswerHttpTest` | partial |
| QRY-814 | `StaleUpdateTest`; `HeldWriterUpdateTest`; `RevisionOriginTest`; `ForwardedRevisionOriginTest`; `ChangeBasisTest`; `HistoryWalkOriginTest`; over the server `OverlappingUpdateHttpTest` and jqwik `OverlappingUpdateProperty` | partial |
| QRY-815 | `WriterOrderTest`; over the server `WriterOrderOfAttemptTest` | partial |
| QRY-816 | `FailedAutomaticCommitTest` | partial |
| QRY-901 | `XmlDiffScriptPropertyTest`; `XmlDiffScriptTest`; `DiffNamespaceReplayTest`; `XmlProcessingInstructionDiffTest` | partial |
| QRY-902 | `XmlDiffSessionTest`; `XmlDiffScriptPropertyTest` | partial |
| QRY-910 | See [QRY-910 verification](#qry-910--xml-temporal-functions). | partial |
| QRY-930 | `StoredItemPositionTest`; `XmlSequencePassesTest` | partial |
| QRY-931 | `StoredItemPathPropertyTest`; `JsonItemPathsTest`; `StoredItemPositionTest`; `GetPathTest`; `GetPathNodeStoreTest` | partial |
| QRY-940 | `IndexAnswersPropertyTest`; `IndexAnswersTest`; `RepeatedNamesPropertyTest`; `RepeatedNamesTest`; `IndexFormsTest`; `IndexKeysTest`; `IndexRouteWorkBudgetTest` | partial |
| QRY-941 | `IndexUpdatesPropertyTest`; `IndexUpdatesTest` | partial |
| QRY-942 | `CASMomentDifferentialTest`; `CASKeySerializerEdgeCaseTest.keysAgreeWithTheValues` | partial |
| QRY-950 | `JsonUpdatesTest`; `JsonUpdatesModelTest`; `ObjectMemberPositionWorkBudgetTest`; `SirixQueryContextFailedApplyTest` | partial |
| QRY-951 | `StoredItemIdentityTest`; `StoredItemComparisonAllocationBudgetTest`; `JsonUpdatesTest` | partial |
| QRY-953 | `ConstructedNodeStepsTest` | partial |
| QRY-954 | `PositionOnAReverseAxisTest`; `PrecedingInDocumentOrderAxisTest`; jqwik `XmlDocumentOrderAxesPropertyTest` | partial |

[VectorizedGroupByDetection.java]: https://github.com/sirixdb/brackit/blob/master/src/main/java/io/brackit/query/compiler/optimizer/walker/topdown/VectorizedGroupByDetection.java
[PredicateNode.java]: https://github.com/sirixdb/brackit/blob/master/src/main/java/io/brackit/query/compiler/optimizer/PredicateNode.java
