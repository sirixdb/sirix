# Bug: byte relief emptied the cache in use before the cold one

- Fix / issue: found by the MEM-203 comparison of memory pool step 2 before it was merged; fixed on
  the same branch by changing [MEM-202](../../spec/MEM-memory-pool.md#mem-202--proportional-eviction-up-to-the-shortfall).
- Symptom: an SH1 load of 250,000 contracts slowed down in its last quarter. The large commits of
  epochs 19 to 24 took 21% longer on the JVM (11.3 s to 13.6 s in sum) and 37% longer on the native
  image; the load took 1.8% and 2.1% longer. Earlier epochs, apply times and every query benchmark
  were unchanged. The comparison's one `regression` verdict, the median commit time on the JVM
  (+5.2%), was first read as this growth. It is not: see the last point.
- Trigger: a workload that fills the frame budget while a small cache is in use and a large one is
  not. Without caps (MEM-201) the record-fragment cache grew with every fragment the load read; 130 s
  into the load the caches held the whole frame limit: 4.9 GiB of record fragments, 0.4 GiB of HOT
  leaves, 2 MiB of combined record pages. From then on every refused frame request was relieved by
  2 MiB.
- Root cause: MEM-202 gave byte relief a strict priority, combined record pages, then HOT leaves,
  then fragments, and forbade evicting from a later tier while an earlier one held an unguarded
  entry. The order ranked the caches by kind and not by use. The two early caches were small and
  were what the writer was working on; the fragment cache held the cold bulk. Relief emptied the
  HOT-leaf cache within seconds and kept it empty: 3.7 GiB of HOT leaves evicted in 48 s, nine times
  what the cache held, against 2.5 GiB of fragments. Each commit then reloaded and merged its HOT
  leaves from fragments again. The implementation followed the rule exactly; the rule was the defect.
  Step 1's fixed shares had hidden it: its 3/16 cap made the fragment cache shed its own cold entries,
  so the budget never filled.
- Why tests missed it: the spec-derived tests asserted the order itself, so they could only confirm
  it. No test, work budget or benchmark filled the frame budget with caches of unequal size and use:
  the query legs of the comparison fit into the budget and never call relief. Only the load leg, added
  to the comparison as an extra, reached the condition. The judged median over the load's 75 commits
  cannot see it on either runtime: it is one of the small commits. The per-epoch commit lines of the
  loader showed it.
- Regression test: `PriorityEvictionTest.aSmallCacheInUseLosesOnlyItsShare` (16 HOT leaves beside 304
  record fragments, four shortfalls that ask for eight times what the small cache holds),
  `aShareBelowOneEntryIsCarriedAcrossCalls`, `aShortfallOfOneFrameTakesItsShareFromEveryCache`,
  `whatAGuardedCacheCannotGiveTheOthersGive` and `sharesFollowFrameBytesNotCacheWeight`;
  `./gradlew :sirix-core:test --tests 'io.sirix.cache.PriorityEvictionTest'`. On the strict order all
  five fail (the first with "HOT leaves after call 1 gave 1048576 bytes, its proportional share is
  104857.6"); with proportional relief they pass. On the load itself, untimed: late commits 13.7 s
  with the strict order, 11.6 s with proportional relief, 11.2 to 11.6 s on the merge base; HOT leaves
  evicted 3.7 GiB against 0.2 GiB.
- Lesson: [Lessons](../LESSONS.md) via [the fragment](../lessons.d/strict-eviction-priority.md):
  judge an eviction rule on a workload that fills the budget.
- What the diagnosis got wrong: it took the `regression` verdict for the symptom above without
  asking which commits a median of 75 is made of. The repeated comparison showed the growth gone
  (late commits +2.6% and +3.0%, load time +0.3% and +0.2%) and the verdict still there (+6.5%). The
  median is a 47 ms commit of the small `products` resource. With the frame caches uncapped its apply
  is 13 ms faster, so the commit starts earlier and its data-file sync runs into the sync of the
  background derived-index maintainer in 80% of those commits instead of 30 to 50%; a colliding sync
  takes 7 to 8 ms instead of 1 to 2 ms. The commit's own CPU time is equal, and a candidate whose
  commit was started 14 ms later had the baseline's commit times. The maintainer accepted that
  verdict as explained ([MEM-203](../../spec/MEM-memory-pool.md#mem-203--step-2-acceptance-or-fallback));
  the collision is removed in a change of its own
  ([issue 1568](https://github.com/sirixdb/sirix/issues/1568)). Lesson:
  [the fragment](../lessons.d/judged-median-composition.md).
