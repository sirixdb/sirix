# What the repairs cost

[count.sh](count.sh) runs the same operations on a base revision and on the working tree and counts what the methods
of `io.sirix` execute: every bytecode, volatile access, atomic call, monitor and allocation in every thread, the calls into
the file channels and the bytes they wrote ([Counter.java](Counter.java), [Operations.java](Operations.java)). It measures no time. The store
holds an array of 4,000 objects with two members each, `SLIDING_SNAPSHOT`, a path summary and the default hashes. Each number is the smallest of several runs after a
warm-up; `before → after` where they differ.

Before is `80103e384`, the code before the repairs of findings 1, 3, 4, 5, 7, 8 and 9. After is this branch.

| operation | bytecodes | volatile accesses | atomic calls | monitor enters | allocations | channel forces | channel writes | channel reads | bytes written | bytes allocated by the thread |
|---|---|---|---|---|---|---|---|---|---|---|
| FILE_CHANNEL commit of 1 records | 6,544,116 → 6,543,407 | 20,876 → 20,868 | 4,054 → 4,034 | 27 | 1,010 → 1,007 | 4 | 12 | 38 | 21,968 | 386,632 → 386,848 |
| FILE_CHANNEL commit of 200 records | 12,477,393 → 12,476,994 | 37,729 → 37,720 | 42,359 → 42,348 | 27 | 12,180 → 12,177 | 4 | 12 | 38 | 22,128 | 1,290,128 → 1,290,472 |
| FILE_CHANNEL open and close a storage reader | 3,218 → 3,171 | 67 → 68 | 11 → 10 | 4 | 31 → 30 | 0 | 0 | 0 | 0 | 2,016 |
| FILE_CHANNEL open and close a node reader | 5,405 → 5,273 | 88 → 86 | 26 → 24 | 5 | 40 → 39 | 0 | 0 | 0 | 0 | 2,816 |
| FILE_CHANNEL open a node reader, cold caches | 5,919,298 → 5,919,141 | 5,988 → 5,986 | 22,906 → 22,904 | 7 | 223 → 222 | 0 | 0 | 9 | 0 | 79,216 |
| FILE_CHANNEL 1000 point reads | 2,060,294 | 3,814 | 16,008 | 0 | 4,690 | 0 | 0 | 0 | 0 | 172,592 |
| FILE_CHANNEL scan of all nodes | 13,538,650 | 64,148 | 16,317 | 0 | 91 | 0 | 0 | 0 | 0 | 3,488 |
| FILE_CHANNEL 1000 steps to the right sibling | 558,258 | 4,019 | 1,051 | 0 | 15 | 0 | 0 | 0 | 0 | 552 |
| FILE_CHANNEL scan of all nodes, cold caches | 71,696,222 → 71,696,256 | 82,194 → 82,192 | 274,941 → 274,953 | 17 | 882 → 881 | 0 | 0 | 44 | 0 | 213,016 → 213,112 |
| MEMORY_MAPPED commit of 1 records | 6,522,637 → 6,522,134 | 20,812 → 20,805 | 3,568 → 3,557 | 25 | 993 → 990 | 4 | 8 | 18 | 18,896 | 382,528 → 382,504 |
| MEMORY_MAPPED commit of 200 records | 12,245,622 → 12,245,080 | 37,680 → 37,673 | 42,021 → 42,010 | 25 | 12,163 → 12,160 | 4 | 8 | 18 | 19,056 | 1,286,280 → 1,279,848 |
| MEMORY_MAPPED open and close a storage reader | 3,078 → 3,031 | 69 → 70 | 11 → 10 | 4 | 30 → 29 | 0 | 0 | 0 | 0 | 2,248 |
| MEMORY_MAPPED open and close a node reader | 5,265 → 5,133 | 90 → 88 | 26 → 24 | 5 | 39 → 38 | 0 | 0 | 0 | 0 | 3,048 |
| MEMORY_MAPPED open a node reader, cold caches | 5,915,690 → 5,915,447 | 5,973 → 5,971 | 22,805 → 22,799 | 7 | 214 → 213 | 0 | 0 | 2 | 0 | 78,864 |
| MEMORY_MAPPED 1000 point reads | 2,060,294 | 3,814 | 16,008 | 0 | 4,690 | 0 | 0 | 0 | 0 | 172,592 |
| MEMORY_MAPPED scan of all nodes | 13,538,650 | 64,148 | 16,317 | 0 | 91 | 0 | 0 | 0 | 0 | 3,488 |
| MEMORY_MAPPED 1000 steps to the right sibling | 558,258 | 4,019 | 1,051 | 0 | 15 | 0 | 0 | 0 | 0 | 552 |
| MEMORY_MAPPED scan of all nodes, cold caches | 71,676,177 → 71,675,960 | 82,109 → 82,107 | 274,410 | 17 | 843 → 842 | 0 | 0 | 2 | 0 | 210,576 |

- Point reads, scans and navigation execute the same bytecodes and allocate the same bytes.
- Opening a reader executes fewer bytecodes and one atomic call less. A storage reader makes one volatile read more: the comparison with
  which finding 1 is repaired.
- A commit makes the same forces, channel calls and written bytes. Its other numbers move by a few hundred between two
  runs of the same code, because pool threads take part; three allocations fewer are constant.
- The allocated bytes are those of the calling thread. `ReaderAdmissionAllocationBudgetTest` holds the admission of a
  reader at zero, and `ReaderOpenWorkBudgetTest` bounds the work of opening one.

A truncation and a recovery do cost more: a truncation sets a marker and, if the two beacons differ, writes and forces one of
them; a recovery with an unsettled frontier writes at most 16 records and forces them once.

```bash
./gradlew :sirix-core:compileTestJava
CP=<test runtime class path of sirix-core> docs/model-checking/cost/count.sh 80103e384   # about a minute
```
