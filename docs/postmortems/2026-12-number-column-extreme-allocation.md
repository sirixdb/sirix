# Bug: number column aggregates allocate without AVX-512

- Fix / issue: no issue; found by the Windows jobs of the pull request that adds this file and fixed
  there.
- Symptom: a compiled aggregate over one number column allocated 128 bytes per call with AVX2, two
  boxed vectors. `NumberRegionFilteredAggregateAllocationTest` read 262,144 bytes for 1,024 pairs of
  calls instead of 0. The results were right. The existing `NumberRegionSimd.aggregateRange` allocated
  the same.
- Trigger: any number column aggregate whose vector loop runs on a processor with 256-bit vectors.
  `-XX:UseAVX=2` reproduces the figure on an AVX-512 machine in every run.
- Root cause: the kernels ended their vector loop with `reduceLanes(MIN)` and `reduceLanes(MAX)`.
  HotSpot compiles these over longs with AVX-512. With AVX2 it calls the library's fallback and boxes
  the vector to pass it. [QRY-905](../../spec/QRY-query-execution.md#qry-905--cost-switch-and-kernel-boundary)
  requires that the compiled kernel allocates nothing.
- Fix: `LaneExtremes` reads the lanes with constant indexes where there are at most four, and keeps
  the reduction for eight or more. Two other forms were tried and boxed as well: a loop over the lanes
  or over fold steps, and a helper method, because a vector passed to a method that is not inlined is
  boxed. With two lanes x86 compiles neither masks nor shuffles of longs, so the filtered kernel takes
  its scalar loop there.
- Why tests missed it: the budget ran only at the vector width of the machine it was written on, which
  has AVX-512. Of its four stored widths only one entered the vector loop: for 56 and 64 bits the
  values spread so far that the overflow guard chose the scalar loop, although the test said otherwise.
- Regression test: `NumberRegionFilteredAggregateAllocationTest`, now with inputs that enter the vector
  loop and with the unfiltered aggregate. `:sirix-core:numberColumnAvx2AllocationTest` runs it with
  AVX2: 6 of its 7 cases fail without the fix, none with it. `LaneExtremesTest` checks the result at
  every width.

  ```sh
  ./gradlew :sirix-core:numberColumnAvx2AllocationTest
  ```

- Siblings checked: every `reduceLanes(MIN)` and `reduceLanes(MAX)` over longs. There are three pairs in
  `NumberRegionSimd` and one in `NumberRegionDeltaSimd`; all are fixed. Not fixed: with 128-bit
  vectors on x86 the older kernels that unpack packed values or count under a mask allocate for every
  group. ARM also has 128-bit vectors, and was not measured.
- Lesson: run a vector kernel's allocation budget at every vector width that ships, with inputs that
  enter the vector loop. The permanent destination is [LESSONS.md](../LESSONS.md), added through
  [the lesson fragment](../lessons.d/number-column-extreme-allocation.md).

## The same symptom again, from the loop itself

- Symptom: after the HOT lookup suites had run in the same JVM, a compiled filtered minimum or maximum
  over 512 values allocated 17,600 bytes per call with AVX-512, a few vectors for every group. The
  results were right. The form of the kernel before it was replaced allocated the same for a filtered
  sum too, because it kept the extremes for every query.
- Trigger: `HOTLeafLookupAllocationTest` and `HOTNodeLookupAllocationTest`, in that order, before
  `NumberRegionFilteredAggregateAllocationTest` in one JVM. Each of the two alone does not cause it. The
  kernel's own suite alone passes.
- Root cause: the loop called the masked `lanewise(MIN, v, m)` and `lanewise(MAX, v, m)`. HotSpot
  inlined every operation in the good and in the bad JVM and still boxed the running extremes in the
  bad one. The same call for the sum, `lanewise(ADD, v, m)`, boxes as well, while `add(v, m)`, `min(v)`
  and `blend(v, m)` do not. Which state left by the other suites decides it is not established: neither
  a second vector width of longs nor compiled comparisons of other lane types reproduced it, and moving
  the final reduction or casting the vector to its class did not remove it.
- Fix: the loop no longer needs a mask. It takes the smallest distance from the lower and to the upper
  end of the interval; a value outside is farther from both than every match
  (`NumberRegionSimd.extremesOfGroups`).
- Why tests missed it: the budget had been run alone. Its lane runs it behind the HOT suites.
- Regression test: `NumberRegionFilteredAggregateAllocationTest` within its whole lane,
  `:sirix-core:topTierAllocationBudgetTest`. Run without Gradle, the lane failed in 3 of 3 JVMs before the
  fix and in none of 4 after it. `theWidestIntervalLeavesOutWhatIsNotCurrent` pins the one interval that
  has no value outside.
- Lesson: run an allocation budget within its whole lane, not alone; what a process compiled before
  decides whether HotSpot removes a vector.
