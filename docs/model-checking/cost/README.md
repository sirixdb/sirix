# What the repairs cost

[count.sh](count.sh) runs the same operations on a base revision and on the working tree and counts what the methods
of `io.sirix` execute: every bytecode, volatile access, atomic call, monitor and allocation in every thread, the calls into
the file channels and the bytes they wrote ([Counter.java](Counter.java), [Operations.java](Operations.java)). It measures no time. The store
holds an array of 4,000 objects with two members each, `SLIDING_SNAPSHOT`, a path summary and the default hashes. Each number is the smallest of several runs after a
warm-up; `before → after` where they differ. `SCOPE=all` also counts the libraries and the parallel parts of the JDK.
A "page read" is a call that reads one page or a batch of pages from the storage.

The program also counts inserts, renames and commits of records with names, with and without hashes, in JSON and XML, a scan that asks for each hash, every axis,
and the first 100 commits of a resource. Their numbers are in [the joined repairs](../../JOINED_REPAIRS.md#the-second-round-against-38159d7d4).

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

## All repairs of the branch together

Before is the storage base `0e82d8041`, after is the branch with the repairs of all findings, of the background commit, of the waiting
writer and of the derived maintenance. Each number is the smallest of five runs.

| operation | bytecodes | atomic calls | allocations | bytes allocated by the thread | forces, writes, reads, bytes written |
|---|---|---|---|---|---|
| FILE_CHANNEL commit of 1 record | 6,543,861 → 6,543,951 | 3,994 → 4,030 | 1,006 → 1,007 | 387,328 → 386,904 | equal |
| FILE_CHANNEL commit of 200 records | 12,477,393 → 12,477,483 | 42,304 → 42,336 | 12,176 → 12,177 | 1,278,960 → 1,278,824 | equal |
| FILE_CHANNEL 1000 point reads | 2,060,294 | 16,008 | 4,690 | 172,592 | none |
| FILE_CHANNEL scan of all nodes | 13,538,650 | 16,317 | 91 | 3,488 | none |
| FILE_CHANNEL open and close a node reader | 5,445 → 5,313 | 26 → 24 | 40 → 39 | 2,832 | none |
| MEMORY_MAPPED commit of 1 record | 6,522,759 → 6,522,826 | 3,521 → 3,551 | 989 → 990 | 383,360 → 382,880 | equal |
| MEMORY_MAPPED commit of 200 records | 12,245,584 → 12,245,695 | 41,966 → 41,998 | 12,159 → 12,160 | 1,268,184 → 1,273,936 | equal |

- The first three columns count the code of `io.sirix` only. `BoundedParallelPass` replaces a parallel stream of the JDK, whose bytecodes and atomic calls the
  base spends uncounted. That is the difference of about 90 bytecodes, 30 atomic calls and one allocation in a commit, so these columns do not compare the two fairly. The next table does.
- The allocated bytes include the JDK. They depend on how many leaves the calling thread takes itself: for 200 records they range
  from 1,268,184 to 1,287,768 in five runs of the base and from 1,273,936 to 1,287,520 in five runs of the branch.
- No time was measured.

## Commits of 1, 200 and 20,000 records, and the derived maintenance

Before is the storage base `0e82d8041`, after is this branch, both with `SCOPE=all`: the counts include the libraries and the
streams, fork/join tasks and futures of the JDK, so that a pass that moved from a parallel stream into `BoundedParallelPass` is
counted on both sides. The derived part has 4,000 records, a projection over four paths and a valid-time aggregate with three measures.
Each number is the smallest of the runs after a warm-up, all threads together, except the bytes allocated by the calling thread.

| operation | bytecodes | change | atomic calls | allocations | bytes allocated by the thread | page reads | channel reads | bytes written |
|---|---|---|---|---|---|---|---|---|
| FILE_CHANNEL commit of 1 record | 6,742,490 → 6,734,247 | −0.12 % | 4,498 → 4,536 | 1,210 → 1,200 | 387,920 → 387,064 | 11 | 38 | 21,968 |
| FILE_CHANNEL commit of 200 records | 12,814,722 → 12,820,590 | +0.05 % | 42,825 → 42,885 | 12,796 → 12,787 | 1,291,304 → 1,291,136 | 11 | 38 | 22,128 |
| FILE_CHANNEL commit of 20,000 records | 810,613,813 → 810,769,838 | +0.02 % | 4,188,425 → 4,188,462 | 1,257,111 → 1,257,089 | 97,122,208 → 97,122,728 | 31 | 63 | 40,528 |
| MEMORY_MAPPED commit of 1 record | 6,708,989 → 6,708,182 | −0.01 % | 4,183 → 4,251 | 1,194 → 1,184 | 383,696 → 383,392 | 11 | 18 | 18,896 |
| MEMORY_MAPPED commit of 200 records | 12,593,364 → 12,585,378 | −0.06 % | 42,490 → 42,520 | 12,781 → 12,770 | 1,280,856 → 1,280,080 | 11 | 18 | 19,056 |
| MEMORY_MAPPED commit of 20,000 records | 810,582,730 → 810,727,590 | +0.02 % | 4,187,601 → 4,187,647 | 1,257,061 → 1,257,040 | 97,750,432 → 97,749,472 | 31 | 22 | 37,456 |

| operation | bytecodes | change | atomic calls | allocations | bytes allocated by the thread | page reads | channel reads | bytes written |
|---|---|---|---|---|---|---|---|---|
| FILE_CHANNEL commit of 200 changes, maintainer paused | 21,090,943 → 21,055,397 | −0.17 % | 27,394 → 27,196 | 10,264 → 10,186 | 1,272,544 → 1,285,768 | 22 → 21 | 69 → 70 | 44,794 |
| FILE_CHANNEL maintenance of that commit | 2,275,083 → 2,268,424 | −0.29 % | 10,296 → 10,398 | 6,309 → 6,284 | 554,976 → 556,296 | 30 → 31 | 81 → 83 | 24,614 |
| FILE_CHANNEL commit of 200 changes and its maintenance | 24,644,947 → 24,578,410 | −0.27 % | 40,329 → 40,261 | 17,339 → 17,224 | 1,247,600 → 1,253,360 | 57 | 160 | 72,704 |
| FILE_CHANNEL read through the aggregate | 213,209 → 213,097 | −0.05 % | 1,776 → 1,774 | 708 → 706 | 92,208 → 92,632 | 5 | 5 | 0 |
| FILE_CHANNEL read through the aggregate, cold caches | 413,078 → 404,603 | −2.05 % | 3,928 → 3,907 | 1,193 → 1,190 | 132,488 → 132,880 | 20 | 36 | 0 |
| MEMORY_MAPPED commit of 200 changes, maintainer paused | 21,080,733 → 21,041,238 | −0.19 % | 27,208 → 27,088 | 10,265 → 10,168 | 1,161,672 → 1,196,600 | 22 → 21 | 52 → 58 | 41,722 |
| MEMORY_MAPPED maintenance of that commit | 2,265,755 → 2,273,287 | +0.33 % | 10,157 → 10,295 | 6,260 → 6,280 | 528,656 → 531,840 | 30 → 31 | 76 | 24,614 |
| MEMORY_MAPPED commit of 200 changes and its maintenance | 24,614,917 → 24,578,536 | −0.15 % | 40,002 → 39,945 | 17,320 → 17,202 | 1,242,544 → 1,242,328 | 60 → 59 | 140 → 138 | 69,184 → 69,632 |
| MEMORY_MAPPED read through the aggregate | 211,851 → 211,739 | −0.05 % | 1,738 → 1,736 | 705 → 703 | 81,208 → 81,712 | 5 | 3 | 0 |
| MEMORY_MAPPED read through the aggregate, cold caches | 396,327 → 394,657 | −0.42 % | 3,852 → 3,827 | 1,188 → 1,185 | 119,608 → 122,032 | 22 | 30 | 0 |

- No operation executes 1 % more bytecodes. The largest increase is 0.33 %, in the maintenance on `MEMORY_MAPPED`, which moves by as much between two
  runs of one side: 2,265,755 and 2,287,623 for the base.
- The atomic calls of a commit of 1 record differ by 68 on `MEMORY_MAPPED`, 1.6 %. Two counts of the base alone gave 4,183 and 4,248: the number
  depends on how many pool threads arrive in time to take a leaf.
- The maintenance makes 100 to 160 atomic calls more (1.0 to 1.6 %), the commit before it 120 to 230 fewer; commit and maintenance together
  make fewer.
- The bytes of a cold read through the aggregate on `MEMORY_MAPPED` differ by 2 % here, and by −1.6 % in the first count.
- **Page reads of the maintenance, 30 → 31.** With the base, the notification after a commit opened a reader, also when nobody but the
  maintainer listened. That reader loaded the revision root before the maintainer asked for it. Now the maintainer is only woken and loads the page
  itself. The commit reads one page less, the maintenance one more.
- **`MEMORY_MAPPED` commit with the maintainer paused, channel reads 52 → 58, bytes of the calling thread +3.0 %.** Two pages that the reader of the
  notification loaded through the map while the commit ended are now loaded by the writer, through its channel, when it
  returns to its position. The counter sees one such read as two calls and a read through the map as none. The commit
  reads no page more (22 → 21). With the maintainer running the calls and bytes do not grow.
- A reader opened with cold caches on `MEMORY_MAPPED` differs by 0.1 %; in the first count of the same code it was 5,094,012 → 5,093,364.
- No time was measured.

## The sort of an index that a commit builds in bulk

Before is `IntArrays.parallelQuickSort`, after is `BoundedParallelSort`, both on the common pool with four processors. The comparisons are the
mean of twenty random orders (three for 8,000,000), the bytes the smallest of sixty sorts (nine), all threads together.

| entries | comparisons | change | bytes allocated |
|---|---|---|---|
| 8,000 | 121,544 | 0 | 0 |
| 12,288 | 195,319 | 0 | 120 → 0 |
| 20,000 | 332,967 → 332,489 | −0.14 % | 224 → 200 |
| 60,000 | 1,103,929 → 1,100,004 | −0.36 % | 968 → 704 |
| 200,000 | 4,065,664 → 4,056,096 | −0.24 % | 2,752 → 976 |
| 1,000,000 | 22,739,555 → 22,848,767 | +0.48 % | 15,288 → 976 |
| 8,000,000 | 209,854,409 → 209,296,759 | −0.27 % | 122,904 → 976 |

`BoundedParallelSortTest` holds the comparisons to those of one quicksort plus 1 %, for random, ascending, descending and three other orders.
Up to 12,288 entries one thread sorts alone, where the base forks from 8,192 on.

## A bulk load larger than the heap

A JSON array of 13,604,349 records (6,000 MiB) is loaded and committed: 5,704,646,656 bytes in the data file. The heap is 512 MiB, the frame budget of the
allocator 1 GiB. Before is the storage base `0e82d8041`. "Heap" is the largest use after a collection. No run used direct buffers; the pages are in
the frames.

| loader, storage | state, automatic commit | heap MiB | frames MiB | resident MiB | bytes written |
|---|---|---|---|---|---|
| parallel, FILE_CHANNEL | `KEEP_OPEN`, none | 60 → 61 | 836 → 834 | 1,102 → 1,126 | 16,979,771,390 → 16,979,771,313 |
| parallel, FILE_CHANNEL | `KEEP_OPEN`, 5 s | 60 → 61 | 836 → 834 | 1,125 → 1,159 | 16,979,862,482 → 16,979,781,403 |
| parallel, FILE_CHANNEL | `KEEP_OPEN`, 500,000 nodes | fails → 62 | 836 | 1,150 | 16,979,771,390 |
| parallel, FILE_CHANNEL | `KEEP_OPEN_ASYNC_FLUSH`, 500,000 nodes | 45 → 47 | 73 → 69 | 452 → 423 | 11,403,251,343 → 11,403,250,968 |
| parallel, FILE_CHANNEL | `KEEP_OPEN_ASYNC_COMMIT`, none | out of frames → 55 | 835 | 1,078 | 11,402,151,043 |
| parallel, FILE_CHANNEL | `KEEP_OPEN_ASYNC_COMMIT`, 500,000 nodes | fails → 55 | 835 | 1,089 | 11,402,151,042 |
| sequential, FILE_CHANNEL | `KEEP_OPEN`, none | 58 → 60 | 772 → 771 | 1,179 → 1,233 | 17,095,649,148 |
| sequential, FILE_CHANNEL | `KEEP_OPEN`, 5 s | not run → 61 | 772 | 1,209 | 17,095,658,695 |
| sequential, FILE_CHANNEL | `KEEP_OPEN_ASYNC_COMMIT`, 500,000 nodes | fails → 53 | 772 | 1,145 | 11,402,151,511 |
| parallel, MEMORY_MAPPED | `KEEP_OPEN`, none | 60 → 61 | 836 | 1,107 → 1,119 | 11,275,068,182 |

- "Fails" is the first automatic commit of the base: a `NullPointerException` after 36 MiB (sequential) or 76 MiB (parallel) of
  input, which leaves a revision with an empty document. With the timer, the automatic commit of the base fails with an
  `IndexOutOfBoundsException` and the load goes on.
- For `KEEP_OPEN_ASYNC_COMMIT` at 300 MiB, where the base still completes, the bytes written are 579,677,141 → 579,748,740
  (+0.012 %): the base held every page until the end, and now a page that a later part of the load changes is written twice.
- Wherever both sides complete, their data files have the same size.
- Each row is one run.

## A writer that finds a place for its flush

Before is the merge of `aa29328a9` (`4a43868d`), after is the repair of TXN-708 for a writer without a place. Each number is the smallest of the runs after a warm-up.

| operation | bytecodes | volatile accesses | atomic calls | allocations | channel forces | channel writes | channel reads | bytes written | bytes allocated by the thread |
|---|---|---|---|---|---|---|---|---|---|
| FILE_CHANNEL commit of 1 records | 6,544,002 → 6,543,827 | 20,869 | 4,032 → 4,024 | 1,007 | 4 | 12 | 38 | 21,968 | 386,872 → 387,144 |
| FILE_CHANNEL commit of 200 records | 12,479,086 → 12,478,930 | 37,722 → 37,720 | 42,340 → 42,328 | 12,177 | 4 | 12 | 38 | 22,128 | 1,290,256 → 1,290,416 |
| FILE_CHANNEL commit of 20000 records | 796,064,430 → 796,064,691 | 2,487,076 | 4,187,865 → 4,187,871 | 1,216,674 | 4 | 12 | 63 | 40,528 | 97,116,192 → 96,637,968 |
| FILE_CHANNEL commit of 1000 records with background flushes, times 1 | 45,191,941 → 45,191,943 | 137,745 | 207,000 → 207,004 | 60,023 | 4 | 12 | 45 | 30,528 | 5,014,752 → 4,990,880 |
| FILE_CHANNEL commit of 1000 records with background flushes, times 5 | 203,603,782 → 203,475,526 | 628,369 | 1,042,696 → 1,042,708 | 302,160 | 4 | 20 | 49 | 36,576 | 24,621,872 → 24,501,936 |
| MEMORY_MAPPED commit of 1 records | 6,522,867 → 6,522,796 | 20,805 | 3,557 → 3,555 | 990 | 4 | 8 | 18 | 18,896 | 382,648 → 382,768 |
| MEMORY_MAPPED commit of 200 records | 12,246,812 → 12,246,831 | 37,656 → 37,658 | 41,982 → 41,989 | 12,160 | 4 | 8 | 18 | 19,056 | 1,279,712 → 1,274,760 |
| MEMORY_MAPPED commit of 20000 records | 796,769,482 → 796,769,220 | 2,486,901 | 4,187,083 → 4,187,072 | 1,216,638 | 4 | 8 | 22 | 37,456 | 97,747,576 → 97,267,792 |
| MEMORY_MAPPED commit of 1000 records with background flushes, times 1 | 45,169,811 → 45,169,768 | 137,679 | 206,621 → 206,620 | 60,005 | 4 | 8 | 22 | 27,456 | 5,042,760 → 5,018,824 |
| MEMORY_MAPPED commit of 1000 records with background flushes, times 5 | 203,187,703 → 203,187,737 | 628,275 → 628,274 | 1,042,298 → 1,042,310 | 302,138 | 4 | 16 | 22 | 33,504 | 24,782,904 → 24,662,568 |
| 1000 times take a free place in the queue of the flushes | 43,000 → 32,000 | 0 | 2,000 | 0 | 0 | 0 | 0 | 0 | 0 |

- Taking a free place reads the clock once instead of twice and executes 32 bytecodes instead of 43, with the same two atomic calls and no
  allocation. The calls inside the semaphore of the JDK are not counted in either scope; it is asked once, as before. With `SCOPE=all` the
  allocations are equal in every row too.
- Allocations, forces, channel calls and written bytes are equal. Bytecodes, atomic calls and the bytes of the calling thread differ by what two
  runs of one code differ by, because threads of the pools take part.
- Only a writer that finds no place within 50 milliseconds pays: while lost flushes of idle writers hold them all, about 100 milliseconds for each
  flush, which it then writes on its own thread.

A truncation and a recovery do cost more: a truncation sets a marker and, if the two beacons differ, writes and forces one of
them; a recovery with an unsettled frontier writes at most 16 records and forces them once.

```bash
./gradlew :sirix-core:compileTestJava
CP=<test runtime class path of sirix-core> docs/model-checking/cost/count.sh 80103e384   # about a minute
```
