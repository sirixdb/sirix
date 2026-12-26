# HOT range scans could skip a key inside a sibling leaf

[Issue 1666](https://github.com/sirixdb/sirix/issues/1666) ·
[Bound contract, LB1–LB7](../HOT_INDEX_SPECIFICATION.md#431-contract) ·
[Previous repair](2026-11-hot-lower-bound-below-leaf.md)

## Symptom and trigger

On 8c95bedb4, 36 incremental puts of two-byte keys with 2,040-byte payloads build four
leaves. The last two contain `{6139, 76c4}` and `{787f}`. Seeking `6800` yields `787f`.
The cursor for `[6800, 7700]` consequently stops before returning anything. The correct
result is `76c4`. Both lower and upper bounds are wrong. The bytes are intact and the
repair needs no rebuild or format change.

## Root cause

PEXT chooses a child using selected bits. Those bits distinguish stored keys but can route
a missing key to either side of its sorted position. The November fix removed the shortcut
for insertion point zero. It then grouped sibling subtrees by comparing their minima at
the first bit where the probe and routed minimum differ. That reasoning came from a trie
with one key per leaf.

Here `6800` and `787f` differ at bit 3, counting from the most significant bit as zero.
The preceding minimum `6139` differs from `787f` at that same bit. The walk excluded the
preceding leaf even though its second key `76c4` agrees with `787f` there and is in range.
A sparse partial key also need not constrain every bit in its mask. Ordering and disjointness
do not imply uniformity at an arbitrary bit.

The mirror fails on main too. Give a BiNode on bit 4 the leaves `{60,61}` and `{68,78}`.
Probe `70` routes left and exceeds that leaf. The old walk grouped the right minimum `68`
with `60` above bit 3, skipped the whole right leaf and reported exhaustion. The answer
is `78`. This is a constructed ordered tree with correct point routes for all four stored
keys. We have no incremental stream demonstrating this direction.

## Why the repair works

The proof uses the ascending child minima and disjoint child ranges in §2.8 of the
[specification](../HOT_INDEX_SPECIFICATION.md) (I8 and I12 there). The invariant catalog
numbers its bit constraints separately. The proof needs no claim about which bits repeat.
Every subtree is a contiguous run in the global unsigned lexicographic order.

1. An empty root has no answer. A root leaf alone decides the insertion position. In any
   leaf an exact match is the lower bound and its successor is the upper bound. An interior
   gap is bracketed by consecutive global keys, so both answers are its right neighbour.
   With one entry there is no interior gap. Missing pages or children on the search path and
   an empty routed or probed non-root leaf signal structural corruption.
2. Below a leaf, its entire run starts above the probe. Climb while there is no earlier
   child starting at or below the probe. By induction the discarded node also starts above
   it. At the root this gives the global minimum. Otherwise the last qualifying child has
   a successor whose minimum exceeds the probe.
3. Above a leaf, every key through that leaf is too small. Pop exhausted ancestors. If the
   next child starts above the probe, its first entry wins. Otherwise find the last sibling
   whose minimum is at most the probe. No right sibling anywhere means exhaustion. The step
   to that next child keeps the cursor's sibling read-ahead window when the probe was
   already walking there: when it extends the routed leaf's minimum with zero bytes only,
   which has no differing bit and needs no ancestor to have been popped at all, or when some
   popped ancestor's most significant discriminative bit index is at most the index of the
   bit at which the probe leaves that minimum. When
   only the ancestors' routing bits placed it there, the seek re-positions and hints
   nothing. The window is advice; the answer is the same either way (specification §4.4.2).
4. In either direction, all children before the selected child end strictly below its
   minimum. All later ones start above the probe. Repeat that selection within an inner
   child, even a singleton. Search the final leaf, including its exact-match case. Past
   its end, take the next leaf when its first key is known to exceed the probe. That step
   positions, so it schedules no sibling read-ahead: a seek that merely passes a spent
   subtree would otherwise hint a window the cursor hints anyway on the first advance it
   really takes (`HOTBoundSeekReadAheadWorkBudgetTest`, specification §4.4.2). Otherwise
   the descent followed only last children. Resume step 3 above the exhausted subtree,
   with the same differing bit the walk started with: that is one walk continued, not a
   new seek, and the level it resumes at is spent too and discriminates no less
   significantly than anything the descent passed through, so a level that qualified below
   it qualifies there. Each such resumption discards a level of the original path.
   Replacing the child index and pushing the new descent leaves the stack at the answer for
   subsequent advances.
5. The comparison uses the logical length, including zero, proper prefixes and extensions
   by zero bytes. For an inclusive start use lower bound, for an exclusive start use upper
   bound. The first excluded position is upper bound for a closed end and lower bound for
   an open end. Coincident or crossed positions give an empty interval. The range cursor
   checks the end directly and walks forward. In reverse order the same cut identifies
   the predecessor, possibly at the previous leaf's last slot. There is no reverse HOT
   cursor here. Mapping floor takes the last match of a forward window.
6. Each proof applies to the selected revision's reconstructed leaves. The existing loader
   combines fragments and resolves transaction log references. A physical posting slot may
   remain after deletion, with logical iteration suppressing the empty value. Compare live
   minima in place on a writer, since an earlier seek may precede a change in the same
   transaction. Immutable readers may memoize validated minima and maxima. A failed lifetime stamp
   discards the read before publication and retries. The range cursor seeks through the same
   public bound methods.

### A snapshot can reuse the end of a subtree

Repeated gap probes exposed the cost of searching the same predecessor and then stepping back
to the same routed leaf. On the resident movie title index, 100,000 warm probes below their
routed leaves made 78,167 floor searches on the first ordered implementation. Some leaves cannot
pack their discriminative bits into a single PEXT mask. A repeated search there can allocate
scratch space again in `buildPextIndex`. Even with the page in memory this costs extra work.

A floor search that runs past the last slot has already established a useful fact. Copy the
maximum within that leaf's validated read batch. It is the maximum of the child just visited.
It is also the maximum one level higher if that child is the last one. I8 and I12 justify
repeating this argument up the right edge, stopping at the first other child or the top of
the descent. Publishing past a right sibling could hide a key in that sibling. No extra page
is read to learn a maximum.

Only a maximum **strictly below** the probe lets us skip a subtree. Equality could be the lower
bound itself. When the immediate left sibling of the routed leaf passes this test and the
probe precedes that leaf, slot zero of the validated leaf is already the answer. At a higher
level the routed subtree could start in an earlier leaf, so use the ordinary successor walk.
Above the routed leaf a spent final sibling proves the whole level spent. Resume the same
ascent with the original read-ahead decision. A writer must bypass both extrema even when the
parent object has not changed, since the transaction may have modified its child.

## What reached callers on main

| Surface | Comparison with traversal or an independent ordered reference |
| --- | --- |
| JSON and XML CAS | The public JSON range and explicit JSONiq and XQuery CAS scans lost `v` from `[h,w]`. Plain traversal returned it. Building before insertion matters. The usual index differential suite passed. |
| PATH | The physical PATH slot range missed `76c4`. The long-key API exposes lookup and iteration. Path filters resolve path class records, with no arbitrary numeric interval at the query surface. |
| NAME | Both document models lost `v` through `HOTIndexReader.range`. Query name filters request specified names or scan all names. Namespace controls passed. |
| Valid time | Physical endpoint scans lost posting 2 in both models. On JSON the direct interval index and `jn:valid-at` returned only 516. The unindexed answer was 2 and 516. There is no corresponding XML valid-at function. |
| Projection | Public descriptor collection missed slot `76c4` in both layouts on JSON and XML stores populated with sparse, out-of-order descriptor keys. Normal sorted query windows agreed. The constructed slot sequence does not demonstrate a failing document query. |
| Derived revisions | With out-of-order mapping writes in both stores, floor at `7700` with lag `0f00` returned null instead of the mapping at `76c4`. Ordinary ascending publication and the derived-lag query tests showed no discrepancy. |

The reader predates the valid-time index (890d566c1, first in beta3), descriptor range
collection (3bdd4a958, August 22) and derived mapping (2edd1776d, October 15). The latter
two entry points appeared after beta7. Mapping floor arrived on October 22 (10b6ee67e)
and its wide-window existence probes on October 28 (f205b3265). These are introduction dates for exposed paths.
The synthetic cases establish reachability through storage APIs only.

On the same 516-title documents on main, both `jn:scan-path-index` and
`jn:scan-name-index` and their XML `xn:` counterparts counted all 516 titles, matching
unoptimized traversal. Both explicit CAS range scans on those documents returned nothing.

## Why the tests missed it

The earlier oracle covered probes outside a routed leaf, including the two-leaf example
from #1427. Its incremental builds did not force a sibling spanning the deciding bit.
Ascending streams and small bulk builds masked that gap. The initial investigation found
failures in three of 36 random streams. Checking only stored keys would miss every one.

## Regression and lesson

Run `./gradlew :sirix-core:test --tests '*HOTTrieReaderStraddlingLeafBoundTest' --tests '*HOTTrieReaderBoundContractTest' --tests '*HOTVersionedBoundPropertyTest' :sirix-query:test --tests '*HOTAbsentBoundQueryTest'`.
The 36-put case failed before commit on main. The nested sibling and mirrored cases failed
with and without first-key memoization. With the repair, the 36-put case also passes after
commit. The larger oracle checks 40 streams, every two-byte probe, prefixes, extensions and
cursor suffixes; it is tagged `stress` and `heavy`, and the default lane keeps a four-stream
sweep of it. The jqwik TreeMap oracle checks all four versioning modes before commit
and after reopen in reverse revision order, including splits and deletes.

`./gradlew :sirix-core:test --tests '*HOTBoundSeekReadAheadWorkBudgetTest'` keeps the repaired
seek at the cost of the one it replaced: no advisory batch at all. Routing the step out of a
spent preceding subtree through the range cursor's `advanceToNextLeaf` instead handed the
backend one batch per seek, because that step hints a sibling window the seek never reads.
The same test holds the other sides of the contract: the first advance a scan really
takes from that position still hands over one batch, and it names the siblings past the leaf
that step delivers; and on hand-built tries whose last two children are durable and
unresident, every seek that continues the walk its probe was already on still hands over that
walk's window, while every seek that re-positions hands over nothing — the hints the pre-repair
trie scheduled, restored where it scheduled them. Three of those cases were missing after the
first attempts at this restoration, and each was reproduced against main before being fixed: a
probe equal to the routed minimum under zero padding, which the pre-repair trie hinted for even in
a flat trie where nothing is popped; a probe whose first differing bit falls between two popped
levels, where the deeper level does not decide its place but the one above it does; and the same
probe shifted one child to the left, so that its ascent first descends into the spent sibling leaf
beside the routed one and resumes above it. The third was lost because the resumption dropped the
walk's differing bit and answered as a bare re-position, which it is not. Each is pinned with both
bounds and with the probe's logical length read inside and across a stale serialization tail; the
step the window named is then taken, and hands over no second batch, because the per-level
watermark the seek set survives it. Its negative counterpart crosses a spent sibling the same way
with only a more significant level popped, hands over nothing, and has the advance that really
takes the step hand over the window it refused.

Those cases were each named after being reasoned about, so a family test now covers the geometries
between them: one right spine per six-bit mask (64 in all, from the flat root to a six-level spine),
probed with the buffer `{k, 00, 42}` for every `k` up to the successor's own key, at all three
logical lengths and on both bounds. A `TreeSet` answers all 26,496 probes, and the 14,016 answered
by the successor are held to the window a model of §4.4.2 written inside the test derives from the
fixture's own bit choices — the route from the mask's bits, the probe against the routed minimum
under zero padding, and the rule applied to the spine levels the ascent pops — never a table of
recorded windows. Run on 2026-12-25 against the reader of the round before this one, which did not
carry the walk's differing bit across a spent subtree, the family finds 2,100 dropped windows over
42 of the 64 shapes and no wrong bound answer; against a reader that hints on every step onto the
immediate successor it finds the over-hinted ones instead. Both polarities therefore fail before and
pass after.

`./gradlew :sirix-core:dictionaryReadViewAllocationTest --tests '*HOTBoundSeekAllocationBudgetTest'`
bounds the same step in bytes: 24 per call for a gap probe, equal to a bound the same routed leaf
decides alone. A batch counter cannot see an object allocated with no hint at all, so the two run
as a pair. It measures in that clean fork because an inline Mockito mock of `PageReference` in a
sibling suite adds two lookup keys per `getPage` in the shared core JVM — 96 bytes on the gap arm
and 48 on the control — while both read 24 in a JVM without one.

Its control must reach the gap probe's **own** leaf, and a cross-route control cost a round of
macOS failures. `SparsePartialKeys.searchBytes`, reached from `HOTIndirectPage.findChildIndex`
while routing, allocates its software 256-bit vector state once per visited node wherever C2
cannot scalar-replace it — 304 bytes, reproduced on Linux under
`-Xbatch -XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler -XX:MaxVectorSize=16`, which
forces that fallback everywhere. The earlier control routed over one such node and `5500` over
two, so the two arms read 328 and 632 bytes per call and the equality failed on the runners whose
JVM kept the vector state, while passing on every machine whose escape analysis removed it. The
probes are now paired inside one leaf — `6800` with `6932`, `5500` with `5503`, each absent with a
strictly interior insertion point and the routed leaf asserted identical by reference — and the
equality is exact at both vector widths: 24/24 on the ordinary fork JVM, 328/328 and 632/632
narrow, against 464/328 on the reader that scheduled the window (6fe423cd).

[Lesson](../LESSONS.md).
Derive shortcuts from validated writer invariants. Test missing keys against sorted order
and pin the leaf geometry that makes each shortcut unsafe.

## Released versions and trigger

The default HOT reader is affected in **1.0.0-alpha6 through alpha22 and 1.0.0-beta1 through beta7**. I checked the reader and range cursor source in each tag. The original bound implementation (41f8a6915) placed a probe by the first keys of whole subtrees. On May 6, 2026, ef977de78 introduced the early return for insertion point zero that shipped in all those releases. Their default lower-bound fallback accepts a result that is too large, because it only rechecks missing results and keys below the probe. This is a source audit of the releases. The following queries were run on main at 8c95bedb4.

The November 17 repair for #1427 (6ea5e7ede, after beta7) did change the affected queries. For leaves `{18,19}` and `{1a,1b}` on bit 6, `[12,19]` now returns both keys. But when the previous leaf spans the mismatch bit, its minimum alone cannot locate the result. Both the released early return and the November walk put `6800` at `787f` in the tree in this issue. No released version contains the November repair.

## Small JSONiq reproducer

Run the following separately in order in a fresh store, allowing the update to commit. The first array seeds the index. The appended array forces incremental splits. The example uses the smallest filler count I reproduced with this pattern (512 passed).

```xquery
jn:store('b','r','[["a","v"]]')
```

```xquery
let $d := jn:doc('b','r')
let $i := jn:create-cas-index($d,'xs:string','/[]/[]')
return sdb:commit($d)
```

```xquery
append json [for $i in 1 to 513 return concat(if ($i mod 2) then 'X' else 'P',$i), 'x']
into jn:doc('b','r')
```

```xquery
jn:scan-cas-index-range(jn:doc('b','r'),0,'h','w',true(),true(),'/[]/[]')
```

The indexed result on main is empty. Plain traversal returns `"v"`.

```xquery
for $a in jn:doc('b','r')[] for $s in $a[] where $s ge 'h' and $s le 'w' return $s
```

The same omission is observable with XML `xn:scan-cas-index-range`. A separate valid-time example loses id 2 in both the direct interval index and `jn:valid-at` (only 516 returned, versus 2 and 516 from the unindexed resource).

## CI follow-up: proof commit unavailable in checkout

- Symptom: Evidence manifest job 160607149054 rejected both proof entries because
  commit `159516467b72179d6ce58ba5b4773e5d394e73fe` was absent from its clone.
- Root cause: both entries retained a local proof commit outside the submitted head's
  ancestry. Local validation could resolve that object, hiding the CI failure.
  CONV-307 requires resolvable evidence bindings as well as unchanged executable content.
- Repair: reran both named proofs on submitted head
  `7af840fd58f618b7c9ce476c757b006efc0327ff` and base
  `28f9aae252c651ba7d300360d8b5afb39080459b`, then updated both commit fields.
  The core test passed once at head and failed once at base with `6800` returning
  `787f` instead of `76c4`; all three query tests passed at head and failed at base.
  Each task used `./gradlew --no-daemon --console=plain -Dorg.gradle.jvmargs=-Xmx2g
  -PtestHeapMin=512m -PtestHeapMax=2g <task> --rerun --tests <filter>` with the task
  and filter in the manifest. The base arm applied only the two named regression
  source files: overlaying every changed test also brought in an unrelated test
  requiring the new `cachedChildLastKey` API and produced no valid test result.
- Regression check: the existing
  `FailClosedTest.test_an_evidence_commit_missing_from_the_clone_exits_2` executes
  the validator against a fixture repository and checks CONV-307's rejection of
  an unavailable commit. All 123 evidence-manifest tests passed.
- Lesson: verify proof commits are available through the submitted history; local
  object availability alone does not establish that CI can resolve them. See
  [LESSONS.md](../LESSONS.md) and its lesson fragments.
