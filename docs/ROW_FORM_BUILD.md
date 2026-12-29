# The row form of document pages: what is built

The row form stores the records of a document page as rows with a common shape. The specification is
[FMT-260 to FMT-273](../spec/FMT-disk-format.md#fmt-260--row-page). This document is for whoever builds
the writer and the scans: what exists, how to call it, what was decided on the way and what the other
choice would have cost.

**Stores can be read with row pages, and no writer makes one.** Every page is still written in the slotted
form. Row pages exist only in stores that a test wrote with the switch described under
[The switch of the tests](#the-switch-of-the-tests).

## What is built

| Block | Code | Requirements |
|---|---|---|
| Times as numbers, table of months | `page/row/TimestampText`, `MonthTable`, `ValueClass` | FMT-263 |
| Shape table: page kind 23, slot 14 of the revision root | `page/ShapeTablePage`, `page/row/Shape*`, `access/trx/page/ResourceShapes` | FMT-266, FMT-267, FMT-270, FMT-271 |
| Encoder | `page/row/RowPageEncoder` and the classes it uses | FMT-260 to FMT-265 |
| Decoder and checks | `page/row/RowPageDecoder`, `RowPageDirectory`, `page/RowPageCheck` | FMT-268 |
| Envelope of the page, choice of the form | `page/RowPageImage`, `page/RowFormChoice` | FMT-260, FMT-265 |
| Page kind 22: read a page, open it with its table | `page/PageKind.ROW_PAGE`, `page/row/RowPageOpener` | FMT-268, FMT-272 |
| Page in memory, lookup of a record in place | `page/row/RowPage`, `RowRecord` | FMT-272 |
| Row form inside the page class, merge of fragments, slotted form on demand | `page/RowLeaf`, `page/KeyValueLeafPage` | FMT-272 |
| Cursor and node views | `AbstractNodeReadOnlyTrx`, `NodeStorageEngineReader`, `bindRow` of the 13 JSON node classes | FMT-272 |

Not built: the choice at flush, scans that read rows, the second layer (zstd), hashes, DeweyIDs and XML.

## Interfaces

### For the writer

```java
String reason = RowFormChoice.write(sink, config, page, salt, writer.shapeAppender(), slottedBytes);
if (reason != null) {
  // The sink and the shape table are as before: write the slotted form.
}
```

- **Ask before texts are compressed with FSST.** A compressed text keeps the page in the slotted form.
- **`slottedBytes` is the image of the slotted form before the codec of the page frame**, so the slotted
  image has to be made first. That is one more encoding for each page that is stored as rows. An
  estimate from the slotted heap would save it. Its error has to be known first, because the rule of
  90 % is part of the format's promise and not only a matter of speed.
- **Ask only for JSON resources.** `ResourceConfiguration` does not say whether a resource is JSON or
  XML. The kinds of XML records are declined one by one, but a page that has only removed markers has none.
- `shapeAppender()` may be used by several threads. `commitShapeTable` writes the new shapes behind the
  last page and in front of the revision root. Rollback, revert and truncation need no call.
- The numbers of new shapes follow the order in which pages ask for them. With parallel encoders this
  order, and with it the bytes of the pages, can differ from run to run. A store that has to be the
  same byte for byte needs the calls of `addShapes` in page order.
- An overflow value without its reference throws `IllegalStateException`: the commit has to fail.
- A page is encoded in the memory of its thread: 0.9 MB for each thread that encodes, 0.4 MB for each that decodes.

### For whoever reads pages

- `KeyValueLeafPage` stays one final class with two forms inside. `holdsRows()` asks for the form,
  `rows()` gives the rows to a reader that can use them, and `slottedPageIfPresent()` gives the slotted
  frame without making one. Every other method answers as on the slotted form; if it has to, the page makes that
  form **once** and keeps it. `RowLeafConformanceTest` holds every public method to that and fails for a new
  method that nobody sorted into one of its lists.
- A row page is read in two steps. `PageKind.ROW_PAGE` reads the envelope and leaves `needsShapes()`; the
  reader calls `openRows(shapes)` before a cache or another thread sees the page.
- `RowRecord.moveTo(rows, slot)` is the lookup: a bit in the bitmap of row starts, a population count, the
  shape of the row and its entry. A record of the same row as the last one skips all of that.
- `slottedRest()` has the records of a merged page that came from fragments in the slotted form.
- A removed marker is a record of its own and says that the record is gone. A slot without a row can still have a
  record: when a page names an overflow page for such a slot, the whole record is there (FMT-260).
- `StorageEngineReader.shapes()` gives the shape table of the revision. It is read on the first call.
  Afterwards the call takes no lock and allocates nothing.

### For tools

`RowPageCheck.check(image, table)` decodes every record, encodes it again and compares the images. It
takes the table of any revision that is not older than the page.

## What each piece of code does with a row page

There are three answers. **In place:** it reads the rows. **Slotted:** it asks the page, which makes the
slotted form of its records once and keeps it; the answer is right and costs that work. **Refused:** it is told by
name that a row page has none of what it asks for, and takes its other way. Nothing answers wrongly in silence:
the class of the page is the only way to its memory, and `RowLeafConformanceTest` compares every public method.

| Code | Lines | With a row page |
|---|---|---|
| **Reader and cursor** (`sirix-core`) | | |
| `NodeStorageEngineReader`: record by key | 682, 732, 3298 | in place; a value in an overflow page is read from there |
| the same: slot for a cursor on another page | 1608, 1712 | in place; `SlotLocation.data()` is `null` for rows and the cursor binds the row |
| the same: open a page, all fragments of a chain | 1867, 3126, 3703 | opens the rows with the shape table of the revision, merges them in place |
| the same: is the cached page alive | 2214, 2242, 2248, 3361 | asks for a form of any kind |
| the same: columns without the page | 2445, 2612 | refused: `null` when a page or a fragment is of rows, so the caller reads the page (FMT-272, rule 12); at once, without a read, when the page is in the cache |
| the same: columns of a page in memory | 2484, 2513 | a row page has none, and says so; its lanes take their place (`RowLanes`, FMT-274) |
| the same: symbol tables, texts that are numbers in a dictionary | 1124, 1238, 2157, 3266 | a row page has neither, and says so |
| `AbstractNodeReadOnlyTrx`: move | 800, 949, 1081 | in place |
| the same: move of a writer | 1338 | slotted, for its pages are changed |
| node views of `node/json` | `bindRow` | in place |
| `XmlNodeFactoryImpl`, XML node views | all | an XML store has no row page |
| **Writer** (`sirix-core`) | | |
| `NodeStorageEngineWriter`: record to change, slot to copy | 1410, 1439, 1456, 1506, 1527 | slotted: the first change makes that form of the whole page |
| the same: page to write | 3950, 3972, 4041, 5241 | slotted, the only form a writer has today |
| the same: samples for a symbol table | 4766 | slotted |
| `VersioningType`: copy of the last pages for a change | 76, 177, 198, 281, 398, 492, 642, 749, 932, 1094 | slotted |
| the same: merge beside rows | 1110 | in place for the fragments of rows |
| `PageKind`: write a page | 1855, 1877, 2048, 2140, 2200 | slotted |
| `NodeHistoryEncoder`, `GlobalValueDictionaryWriter`, `ElisionDeriver` | writer only | slotted |
| `JsonNodeFactoryImpl`, `WorkerPageBuilder`, `ParallelBulkJsonImporter` | new records | see only pages that they made, or slotted through the methods above |
| `FileChannelWriter` | 1455 to 1459 | takes the image that is there and does not look inside |
| **Whole pages** (`sirix-core`) | | |
| `RowLanes`, `LaneKernels` (columns of a row page) | all | their purpose: a lane for each field of the rows of a shape |
| `RowSlots` (kind, name, path, links and value of a slot) | all | in place, for whoever goes from slot to slot |
| `PageScanIterator`, `ColumnarPageExtractor` | 132; 102, 244 | slotted. No query reaches them: `VectorizedRoutingStage` is not among the stages of `SirixOptimizer` |
| `DiffReadPageCandidates` (difference of two revisions) | 136 to 192 | in place: `RowComparison` compares a row with a row, or with the slotted record where one revision has the page in the slotted form |
| `JsonReplayPageWalk` (replay of changes) | 151 to 168 | in place: slots, kind and parent |
| `DocumentLongColumn`, `PreparedLongReader`, `PreparedScalarReader` | their pages | refused through the reads of columns above; no caller outside the tests |
| **Tools and copies** | | |
| export (`JsonSerializer`, `JsonRecordSerializer`) and every axis | | the cursor, in place |
| building of name, path, value, valid-time and projection indexes | | the cursor, in place |
| difference by hash or by structure, update of hashes | | the cursor, in place |
| `BackupManager` | 338, 345, 614 | copies files; the format check comes first |
| `RowPageCheck` (verification) | all | its purpose |
| `PageSectionDiag` | all | counts only the parts of slotted pages, and is off by default |
| `StorageProfiler` (benchmarks) | 45 | knows the kind by name now; it had counted it as unrecognized |
| `CursorGuardCostBenchmark`, `PageRangeScanProbeMain` (benchmarks) | 254; 162 | make their own stores, without row pages |
| **Queries** (`sirix-query`) | | |
| `SirixVectorizedExecutor`: columns without the page | `getRecordPageRegionsOnly` | not asked when the revision has a shape table (`hasRowPages`); else refused, then the page |
| the same: filters with count, sum, min, max, avg and group by | `parallelGenericPredicateCount`, `…Aggregate`, `…GroupByCount`, `typedGroupKeyCounts` | in place: `RowPredicate` over lanes, then the matching rows |
| the same: count, count of distinct values, sum, min, max, avg, group by of a field | `parallelCountPresentField`, `parallelCountDistinct`, `parallelAggregateMixed`, `parallelAggregate`, `parallelGroupByCount` | in place: `RowFieldScan` over lanes |
| the same: other scans over pages (several keys, sorted, below a path, `array contains`) | all other `getRecordPage` | in place, record by record: `RowSlots` and the cursor |
| `ArrayPageRangeSequence` | 162 to 202 | in place: slots, kind and parent |
| `DirectPageScanner`, `ColumnarScanAxis` | 74, 80, 125; 156 | slotted; no caller in the main code |
| `PrefetchingDescendantAxis` (`sirix-kotlin-api`) | 326 | loads the page and does not look inside |

How this was checked: the whole test suite of `sirix-query` and of `sirix-core` ran once with every document page
that can be one as a row page (see [Proof that nothing is lost](#proof-that-nothing-is-lost)), and
`RowPageQueryConformanceTest` compares 31 queries over three revisions with a store in the slotted form. After the scans
could read rows, all tests of `sirix-query` ran like this again ([Scans](#scans)).

A slotted form that is made on demand is counted in the memory of the page. The cache weighs a page when it
comes in, so it learns of the frame only when the page comes in again. Today's columns that are made on
demand behave in the same way.

## Sizes

Document pages in MB, shapes included, before a second layer.

| Data | Slotted form | Prototype | Built |
|---|---:|---:|---:|
| SH1, 100,000 contracts | 124.66 | 26.36 | **25.60** |
| ClickBench, the first 200,000 rows of the public JSON file, plain texts | 88.90 | 57.7 of 84.9 | **60.83** |
| JSONBench, the first million, plain texts | 244.45 | 242.3 | 242.50 if every page were rows; **stays slotted**, 244.42 |

- ClickBench: the prototype read other rows, or the same in another form. Both save 32 %. 147 of 20,725 pages keep the
  slotted form, most of them before the first long shapes were paid for (see the choice of the form below).
- JSONBench: rows save 0.8 %, and the rule asks for 10 %. Its texts are nearly all of it, so it needs the
  second layer. The 0.2 MB more than the prototype are 11 bytes for each page. They do not come from the
  limit of 64 for links: with the prototype's limit the sum is the same. The cause was not looked for further.
- Every record of every page of the SH1, ClickBench and JSONBench stores came back byte for byte: 15.4, 21.2 and 16.0 million.

Pages with awkward content, per page (`RowPageAwkwardStoreTest` holds them to these bounds):

| Page | Prototype | Built, at most |
|---|---:|---:|
| one record, or two | 55 B | 55 B |
| object with 5,000 fields | 8.7 kB, 94 kB with shapes | 8.7 kB, stays slotted |
| 1,000 plain values | 3.3 kB | 3.3 kB |
| many deletes and updates | 2.6 kB | 2.6 kB |
| times with milliseconds | 1,942 B | 1,942 B |
| no repeated shape | larger than the slotted form | stays slotted |

## Allocation

Absolute numbers per operation, after the first use of a thread. The test holds each to 0.

| Operation | Bytes allocated | Test |
|---|---:|---|
| time as text to number and back, each form | 0 | `TimestampTextAllocationTest` |
| shape table of a loaded revision, and a read of a shape | 0 | `ShapeTableAllocationBudgetTest` |
| lookup of the known shapes of a page | 0 | `ShapeTableAllocationBudgetTest` |
| decline a page because of its shapes | 0 | `ShapeTableAllocationBudgetTest` |
| encode, choose and write a page of 1,024 records | 0 | `RowPageAllocationBudgetTest` |
| open a page and give back its 1,024 records | 0 | `RowPageAllocationBudgetTest` |
| commit without a new shape: page writes, bytes, page reads | none more | `ShapeTableUnusedWorkBudgetTest` |

A resource session takes 24 bytes more, once when it is opened. The first shape that a process adds to a
table takes room for 512 records, 18 kB, and the table doubles from there.

Reading, after the first use of a thread:

| Operation | Slotted, before | Slotted, now | Rows | Test |
|---|---:|---:|---:|---|
| cursor that stays on its page: move, links, name, path, revisions | 0 | 0 | 0 | `RowReadAllocationBudgetTest` |
| the same, and a text of the record | 100.8 | 100.8 | 81.6 | counted |
| the same, and a time as text | 115.2 | 115.2 | 96.0 | counted |
| the same, and a number as an object | 28.9 | 28.9 | 7.3 | counted |
| a copy of a record (`getRecord`) | 167.0 | 167.0 | 176.3 | counted |
| cursor that goes to another page that is in the cache | 180.5 | 180.5 | 141.3 | counted |
| open a page with 4 to 512 records, or with 1,024 | | | 784, 936 | `RowReadAllocationBudgetTest` |
| open a page of the store, with all that a transaction adds | 4,469.9 | 4,472.2 | 2,159.3 | counted |

*Counted* is exact: the program below with the interpreter, which removes no allocation. The 2 bytes in the last line
belong to a transaction and not to a page.

## Counts

`RowReadCounts` in the tests runs one operation on 2,048 records again and again under `callgrind`, on a store of about
40 pages in the cache, `SLIDING_SNAPSHOT` with three fragments. Instructions for each operation, one process at a time.
*Before* is `daf6a9c6`, the last commit without a reader. Nothing here is a time.

| Operation | Random key: before, now, rows | 64 keys: before, now, rows | Whole page in order: before, now, rows |
|---|---:|---:|---:|
| move | 1,397 · 1,398 · **1,330** | 340 · 338 · **508** | 226 · 225 · **279** |
| move, then parent and siblings | 2,229 · 2,242 · **2,145** | 1,183 · 1,171 · **1,322** | 781 · 780 · **820** |
| move, then the name | 1,814 · 1,816 · **1,707** | 611 · 612 · **749** | 462 · 463 · **605** |
| a text | 2,007 · 2,004 · **1,852** | 757 · 758 · **891** | 586 · 592 · **702** |
| a time as text | 2,017 · 2,020 · **1,835** | 773 · 774 · **884** | 602 · 599 · **696** |
| a number | 1,721 · 1,726 · **1,510** | 552 · 557 · **638** | 396 · 396 · **435** |
| an object and all its fields | 5,157 · 5,148 · **5,311** | 4,098 · 4,084 · **4,489** | 2,721 · 2,718 · **3,014** |
| a copy of a record | 1,040 · 1,039 · **1,394** | 588 · 590 · **1,057** | 391 · 391 · **636** |

| | Before | Now | Rows |
|---|---:|---:|---:|
| Open a page of the store: instructions | 4,070,656 | 4,096,213 | **303,436** |
| the same: lines missed in the first level cache | 14,745 | 14,704 | **3,833** |
| the same: lines that are in no cache | 959 | 922 | **190** |
| Random move: lines missed in the first level cache | 9.0 | 9.2 | **5.6** |
| Random move: lines that are in no cache | 2.80 | 2.78 | **1.87** |

The simulation takes the caches of the machine, and its last one has 512 MB. The whole store fits in there, so the lines
that are in no cache are mostly new memory (180 bytes for a move are 2.8 lines). On a machine with a smaller cache
they would be more.

Move by kind of record, 64 keys on a page (before, now, rows): object 195 · 191 · **668**; array field 250 · 247 · **439**;
object field 241 · 239 · **415**; string field 412 · 413 · **437**; number field 372 · 375 · **453**; boolean, null and
values of arrays 249 to 282 · 247 to 280 · **414 to 421**.

- **Rows against today.** A random read is cheaper, because fewer cache lines are touched. Reading on a page that the cursor
  already holds costs more instructions, because the shape stands between the slot and the record: 5 to 50 % for most
  operations, 60 to 80 % for a copy of a record, and 3.4 times as many for a move to an object, which reads its
  five links. That is a slowdown in instructions; whether it can be measured in time is not known. Opening costs a
  fourteenth. Read once from the store, a page of 1,024
  records takes 0.59 million instructions with a move to each, and 4.33 million in the slotted form.
- **Today's pages before and after.** All operations lie between −1.0 and +1.0 % (`FULL`: a move −5 %). Two runs of the
  same build differ by as much: a number at a random key took 1,661 and 1,721 instructions before the change, depending
  on how long the compiler had warmed up, and a recount of 64 keys on the final code gave −0.4 to +1.4 %. A number of
  one run alone means nothing below that. With the compiler stopped at its first level, which leaves less to
  chance, a random key takes 0.1 to 0.7 % fewer instructions than before for every operation, and opening a page 0.09 %
  more (21,606,194 and 21,626,382).
- **Page reads** are the same in both forms (`RowReadWorkBudgetTest`). A reader of rows also reads the segments of the
  shape table, once for each opened resource: two or three pages in the test.

`FULL`, random key (before, now, rows): move 1,476 · 1,397 · **1,412**; name 1,813 · 1,815 · **1,720**; text 2,000 · 2,003 ·
**1,941**; time 2,017 · 2,022 · **1,934**; number 1,659 · 1,665 · **1,564**; links 2,227 · 2,229 · **2,255**; fields 5,159 · 5,148 ·
**5,006**; copy 1,039 · 1,038 · **1,560**.

### Scans

What scans must do with rows is FMT-274. `RowLanes` is the view of the columns of a page: for each field that is asked for
and each shape that has it, a *lane*, that is a first bit, a stride, a width, a base and a divisor. It is one final
class for numbers, texts and times, so no call per value goes through an interface. `LaneKernels` reads the
codes of a lane, four at a time where the machine has vectors of 32 bytes, and one by one else. `RowFieldScan` counts, sums and groups one
field, `RowPredicate` evaluates a filter into a bitmap for each shape. Today's regions keep their own code: both forms meet in the
executor, which asks a page once whether it has rows. No scan that a query reaches makes the slotted form of a row page.

**Allocation.** `RowScanAllocationBudgetTest` holds each of these to 0 bytes for a page, in code of the top compiler
(`:sirix-query:topTierAllocationBudgetTest`, CONV-306):

| Operation on a page of rows | Bytes allocated |
|---|---:|
| filter on whole numbers, on decimals, on a text of a dictionary, on texts of their own, on a time | 0 |
| filter with `and`, `or` and `not` over five fields | 0 |
| sum, smallest and largest of a field | 0 |
| groups of a text, by its dictionary | 0 |

**Counts of whole queries.** `RowScanCounts` in the tests runs the queries of the three workloads on two stores of the same
data, one of today's pages and one of row pages. *Cold* starts with empty caches, *warm* is a run after others.
All answers are the same, and **no query expands a row page**.

| Workload | Bytes allocated, rows to slotted | Page reads, slotted and rows |
|---|---|---|
| SH1, 100,000 contracts, 12 queries, cold | 0.87 to 1.10, all together 0.98 | 7,126 and 7,176 |
| the same, warm | 1.00 each | 2,030 and 2,028 |
| ClickBench, 200,000 rows, Q1 to Q42, cold | 0.24 to 0.99 | 21,260 and 21,262 each; Q2 and Q6 41,963 and 21,262 |
| the same, warm | 0.06 to 1.02 | 2 and 2 each; Q2 41,408 and 2, Q3 20,705 and 2 |
| JSONBench, 300,000 posts, 5 queries, cold | 1.61 to 4.48 | 494 and 504 together |
| the same, warm | 1.00 each | 29 and 29 together |

Where rows allocate more:

| Query | Slotted | Rows | Why |
|---|---:|---:|---|
| ClickBench Q0, cold | 0.75 MB | 4.10 MB | the shape table of the resource, read once when it is opened |
| JSONBench, 300,000 posts, all five, cold | 1.0 to 5.9 MB | +3.5 to +3.6 MB | the same. With the rule of FMT-265 the pages of this store stay slotted and there is no table; the store was forced |
| SH1 Q7, Q11, cold | 1.41, 4.25 MB | 1.55, 4.48 MB | the same |
| ClickBench Q1, Q5, warm | 2.39, 2.11 MB | 2.43, 2.14 MB | 37 kB for each run, not for each page: the view and its arrays, once for each thread |

Q2, Q3 and Q6 read pages twice in the slotted form because a page that was read for its number columns only is not kept.
A row page is read whole, once, and stays in the cache.

**Instructions and cache lines.** `RowScanCounts callgrind` under valgrind, one processor, warm: the median of six runs after
20 to 40 others. Threads are counted apart and those of the compiler of the JVM left out; with them the numbers say nothing,
for they are up to 99 % of a run of SH1. First-level data cache of the machine, last level of 16 MB. Two runs of one
query differ by up to 15 %, a ratio of two medians by about 3 %. The stores are smaller than above where valgrind needs it: ClickBench
with 20,000 rows, JSONBench with 60,000 posts. ClickBench Q2, Q3 and all cold queries were counted without AVX for both
forms, for valgrind stops at an instruction of theirs with it. This can make the slotted form look dearer than it is where it has vector code. A cold query is the median of the runs that ended in 15
minutes, two to six, each with empty caches but compiled code. Queries that the table does
not have were not counted in instructions; their allocations and page reads are in the table above.

| Query, warm where nothing else is said | Million instructions, slotted | Rows | Rows to slotted | First-level misses | Last-level misses |
|---|---:|---:|---:|---:|---:|
| SH1 Q1 | 25.5 | 26.1 | 1.02 | 1.01 | 1.02 |
| SH1 Q2 | 22.6 | 23.1 | 1.02 | 1.03 | 0.98 |
| SH1 Q3 | 24.5 | 26.1 | 1.07 | 1.02 | 1.02 |
| SH1 Q6 | 31.9 | 32.4 | 1.02 | 0.99 | 1.00 |
| SH1 Q7 | 20.8 | 22.1 | 1.06 | 1.01 | 1.02 |
| SH1 Q9 | 150.2 | 150.9 | 1.00 | 1.01 | 1.00 |
| SH1 Q11 | 31.5 | 31.7 | 1.01 | 0.98 | 0.99 |
| ClickBench Q0 | 7.42 | 7.61 | 1.03 | 1.02 | 1.00 |
| ClickBench Q1 | 20.3 | 17.9 | 0.88 | 0.81 | 0.57 |
| ClickBench Q2 | 378.1 | 24.7 | 0.07 | 0.27 | 0.12 |
| ClickBench Q3 | 196.3 | 16.9 | 0.09 | 0.34 | 0.18 |
| ClickBench Q4 | 178.1 | 179.4 | 1.01 | 0.98 | 0.77 |
| ClickBench Q5 | 12.7 | 17.0 | 1.34 | 0.99 | 0.84 |
| ClickBench Q6 | 2701.2 | 2498.8 | 0.93 | 0.27 | 0.10 |
| ClickBench Q7 | 700.8 | 666.4 | 0.95 | 0.52 | 0.30 |
| ClickBench Q8 | 419.7 | 409.7 | 0.98 | 0.89 | 0.56 |
| ClickBench Q12 | 692.4 | 659.2 | 0.95 | 0.55 | 0.34 |
| ClickBench Q20 | 1272.1 | 27.6 | 0.02 | 0.19 | 0.08 |
| ClickBench Q24 | 710.6 | 677.4 | 0.95 | 0.57 | 0.34 |
| ClickBench Q29 | 2662.2 | 2657.9 | 1.00 | 1.00 | 0.98 |
| JSONBench Q1 | 610.0 | 670.9 | 1.10 | 0.76 | 0.69 |
| JSONBench Q2 | 1117.3 | 1213.2 | 1.09 | 0.87 | 0.81 |
| JSONBench Q3 | 1014.1 | 1076.0 | 1.06 | 0.80 | 0.76 |
| JSONBench Q4 | 613.2 | 677.5 | 1.10 | 0.78 | 0.70 |
| JSONBench Q5 | 622.5 | 684.9 | 1.10 | 0.79 | 0.70 |
| SH1 Q1, cold | 62.7 | 51.4 | 0.82 | 0.97 | 1.03 |
| ClickBench Q1, cold | 8893.0 | 311.7 | 0.04 | 0.26 | 0.24 |
| ClickBench Q3, cold | 214.0 | 308.0 | 1.44 | 3.15 | 1.11 |
| ClickBench Q5, cold | 8849.6 | 309.3 | 0.03 | 0.27 | 0.23 |
| ClickBench Q20, cold | 10114.8 | 319.6 | 0.03 | 0.24 | 0.24 |
| JSONBench Q1, cold | 4446.3 | 839.0 | 0.19 | 0.41 | 0.60 |

A warm query of SH1 is answered by indexes. It spends less than 2 % of its time with records, by samples of Q3, so its
1.00 to 1.07 are not the work of rows but how the compiler of the JVM took the rest.

Three kinds of query need more instructions on rows:

- **JSONBench, all five: 1.06 to 1.10**, with 13 to 24 % fewer misses of the first level and 19 to 31 % fewer of the last. No scan runs here,
  neither on rows nor on slots. Each post is walked with a cursor (`JsonDBObject.get`), and the difference is
  `AbstractNodeReadOnlyTrx.bindRow`, which takes 27 % of the time. This is the reader's; the work on reads of a held page is what
  repairs it. By the rule of FMT-265 a writer keeps the pages of this store slotted, so it pays only where the form is forced.
- **ClickBench Q3 cold: 1.44**, the average of one number column, with 3.15 times the first-level misses and 1.11 times those of
  the last level. The slotted form loads only the number columns of a page for it. A row page is opened whole, and
  opening makes the places of all its values: about 45,000 instructions more for each page of ClickBench. Another query that
  needs nothing but number columns, and each of them once, will pay the same. A cold query that touches a text costs 0.03 to 0.04 of
  the slotted form, and a second query on the same pages finds them open (Q3 warm: 0.09). The scans cannot repair it, for
  opening belongs to the reader; [the last chapter](#what-the-next-session-must-know) says what it would take.
- **ClickBench Q5: 1.34**, count of the different search phrases, with as many first-level misses and 16 % fewer of the last level. A slotted page
  has one dictionary for all texts of a path, and the scan looks up each entry once. The rows of a page have a lane
  for each shape, with a dictionary of its own or without one, so a text that several shapes have is
  hashed once for each. A cheaper `RowLanes.open` was worth 4 % of the scan. The rest needs another format: one dictionary of a page
  for each path, which all its shapes use. Its price is a place for each path in the head of the page, and that a shape with
  texts that never repeat needs an exception.

**Today's pages before and after.** The same queries on the slotted stores, with the classes of `2e59ba5c` and with those of
this branch: the same answers and the same page reads; bytes allocated 0.99 to 1.02 on ClickBench
(20,000 rows, 43 queries), 0.99 to 1.00 on SH1 and 1.00 on JSONBench.
A scan of rows makes its room at the first page that has rows, so a store without one pays nothing for it
(`aStoreWithoutRowPagesPaysForNoRoom`).

**The other tests on row stores.** The tests of `sirix-query` (443 classes) and of `sirix-core` (1,285 classes, 22,400
tests) ran once each with the switch on for every store. No test got another answer. What failed asserts something of the slotted form
itself (its regions, its header, its frames in the file, an empty shape table), turns the switch on
itself, or needs a JVM of its own and fails here also without row pages; each of the 93 classes with a failure ran again
with the switch off and on to tell these apart. One failure was a fault of the scans: where the two revisions of a difference
had a page in different forms, each record of the page was read. `RowComparison` now compares across the forms.


### Memory of an open page

`RowPageMemoryConformanceTest` holds each number and that all of it comes back when the page is closed.

| Part | Bytes |
|---|---:|
| each body, as it is stored | its length, rounded up to 64 |
| blocks | 1,024 with at most 64 rows, else 2,048 |
| lanes of each body | 128 |
| each shape that the page uses, and one more | 16 |
| each value of these shapes | 16 |
| each row in a block in which more than five start, and one more for the block | 8 |

A body is read to a place with room for half as much again and 1,152 bytes. If the table does not fit in there, the page
moves to a larger place. A page of 1,024 records without a common shape is an example; the writer declines such a page.
The bodies of a merged page have at most 32 MB together. If there are more, the page is made in the slotted form.

## Differences from the prototype

- **Links and counts that lead further than 64 node keys are listed on the page and are not part of the
  shape.** The prototype took up to 30,000 keys and counts to 1,024. A list to which every commit appends
  then gives the table a shape with every commit, and the table never shrinks. With limits of 16, 64 and
  256 the SH1 pages have the same size; with 0 they take 28.3 MB and not 25.6 MB.
- **A row ends where the parent is neither in the row nor the parent of its root.** A row is then a
  part of one subtree, and a shape cannot join two that only happened to stand side by side.
- **No column numbers for the whole resource.** A column of a page is a path and a value class. The
  shapes say both, so there is nothing to keep in step.
- **Class 13, a number in an overflow page.** The prototype had only the text.
- **No strings with a symbol table and no positional form.** Bit 0 of a text descriptor is reserved.
- **The writer takes the shortest form of each lane, and the rules say which among equals.** A set of
  records has one body for given shape numbers, so a check can compare whole images.
- **The checks are complete.** The prototype trusted its input. What opening a page costs with them is counted
  under [Counts](#counts).

What I would do differently from the start: give the shapes no name keys but only path node keys. A path
node already stands for its name. The shape would be shorter, and renaming a path would change the path
summary and not the shapes. It was left as it is because a record stores both today, and a record has to
come back byte for byte even where the two disagree.

## Choices, with the price of the other one

The recommendations of the design were taken, with an addition to question 3. Numbers 1, 10, 11 and 13 belong to
later parts.

**When a page falls back (question 3).** The design says: when page and new shapes together are not 10 % smaller.
Taken page by page this rule shuts out its own benefit. A ClickBench page holds ten rows. Its shapes
take 1.7 kB when they are new, and the page saves 0.9 kB. So the first page is declined, its shapes are
not stored, and the next page meets the same shapes as new. **18 of 20,725 pages** got the row form, although together
they save 32 %. The writer now remembers in memory what declined pages would have saved, and a shape is stored
once that has paid for it (FMT-265). 20,578 pages get the row form. A shape that no other page has is still never
stored. The price: 64 kB for each resource that declined a page for its shapes, some slotted pages after each opening of
a resource, and a choice that depends on the pages before. The other way is to store every new shape of a page that
is small without them: simpler, but a store without repeated shapes then grows with every page.

These were open or came up on the way:

| Choice | Other choice and its price |
|---|---|
| The table is in the data file | A file of its own needs a second sync in each commit with a new shape, and its own rules for recovery, truncation, backup and checksums |
| A commit writes one table page and takes over small segments | One page per commit without taking over: reading the table costs a page for each commit that added a shape |
| Shape numbers take 3 bytes | 2 bytes hold today's limit of 65,536 exactly and leave no room. It would save 1 byte for each shape of a page |
| The header is one 64-bit word | Separate fields: more loads when a page is opened, no smaller page |
| Widths 57 to 63 become 64 | A value of up to 63 bits that is not on a byte limit needs nine bytes and a second load |
| No divisor for times with milliseconds | A divisor would keep some columns smaller, and each read would need a multiplication to find the day |
| Texts with FSST are declined | Taking them needs the symbol table on the page or in the resource, and a second way to read each text |
| The eight bytes behind the body are not stored | Storing them costs 0.3 MB for SH1 100k and saves a copy when a page is read into memory of its exact size |
| A record that is not exactly what the writer gives keeps its page slotted | Bringing it into the usual form would change stored bytes without an order to do so |
| Working memory for the largest body is taken at once | Growing in steps needs a check in front of each field. The price is about 180 kB for each thread that encodes |

### Choices of the reader

| Choice | Other choice and its price |
|---|---|
| One page class with two forms inside; a row page is asked for only where the slotted frame is absent | A second class: every call on a page gets a second receiver, so today's reads would pay for a form that they do not use |
| The view of the cursor has its links when the cursor arrives, and reads names, counts, revisions and values when asked | *Everything at the move*, as first built: a move inside 64 keys took 746 instructions and not 508. *Links on demand as well*: about 100 less for a move that asks for no link, up to 350 for an object, but each getter of a link would test once more on nodes that are not on a page, which writers use, and a damaged link would fail where it is asked for and not at the move |
| One `RowRecord` for each cursor, which the views share; a view that is asked after the cursor went on finds its record again, or fails if the page was left | One for each view: no such case, but the place of the row would be read again for each kind |
| `getRecord` gives a copy that is free of the page | A view would save the copy and would have to hold the page |
| A merge keeps the bodies of older fragments and only cuts their rows | Building one body: one copy of all rows for each merged page, and new shapes for cut rows |
| A merged page takes the shape table of its reader | The largest table of its fragments, as first built: no argument, but after a truncation a cached fragment can bring a table of the old history, and the newest rows would be read with wrong shapes |
| Whoever needs slots gets them of the whole page, once | Single records on demand: less work for one record, but a second state for each slot, and each method on slots would have to know it |
| Columns of a row page are refused where the page need not be read, and made from the slotted form where it is in memory | Making them always: a scan would then expand pages that it never asked for |
| Structure is checked when a page is opened, values when they are read | All values at opening: each opened page would cost what reading it costs |
| The month table is built into a native image | Filling 960 kB at the first time that a process reads or stores as text |

### Choices of the scans

| Choice | Other choice and its price |
|---|---|
| A view of lanes beside today's regions, and one question for each page | One interface over both: a call with two receivers for each value or each block, in the path of today's pages too |
| Rows are read as columns of each shape | Making today's column regions from the rows when a page is loaded: 0.1 to 0.3 million instructions and some kB for each page, also for queries that need one field |
| A filter over several fields takes an object from the lanes if the object and the fields are in one row, and reads any other by itself | Joining lanes of different rows: a table from object to row for each page. After many changes of single fields a store has more such objects; how many a store of a user has is not known |
| An object with an array in a compared field, other than the first, is read by itself | Lanes of elements: a list for each row. No query of the three workloads needs it |
| `array contains` is evaluated record by record | The same lists |
| A text without a dictionary on its page is hashed or compared for each row | A dictionary made by the reader, for each page and query. ClickBench Q5 pays for this, see [Scans](#scans) |
| A store with a shape table is not asked for columns without the page | Asking: a read of the page for nothing, for each page |
| No columns of a row page are read without the page | A read of single parts of a row page would need their places in the reference. A cold scan of one field over a slotted store loads less of each page |
| The difference of two revisions compares two records field by field, also a row with a slotted record; only compressed texts and overflow values are read | Comparing images of records, as before: a page of rows would make its slotted form for it |

### After a restart

What declined pages would have saved is kept in memory only. After a restart, and for each new
opening of a resource, these accounts are empty. Then the first pages with new shapes are declined again until the shapes
have paid, so some pages are stored in the slotted form that would have been rows in one
long session. Shapes that are in the table stay known, and pages that use only those are rows at once.
**The choice of a form never changes an answer:** both forms give back the same records, and any mixture
of them in a tree and in a chain of fragments reads the same (FMT-272, rules 1 and 6). The histories run
with a random choice for each page (`MIXED`) for this reason. A store written twice can therefore differ in
bytes but not in content.

### Where the lean page lookup meets this

The branch `claude/lean-page-lookup-cursors-4qmunu` (its document is `docs/CURSOR_PAGE_LOOKUP.md`; read at `1b088b90`, not merged) replaces the page
lookup of a cursor. Both fit together. These places will conflict, all in the cursor and the reader:

- **`AbstractNodeReadOnlyTrx.bindRecord`** takes the place of `moveToSingleton`, `moveToSingletonFromPage` and
  `bindWritePageSlot`. It begins with `page.getSlottedPage()`. On a row page that call answers correctly but
  **expands the page**. It has to become `slottedPageIfPresent()`, and its branch for `null` has to call
  `bindRow` first. The outcomes are the same three: `ROW_BOUND`, `ROW_REMOVED` and `ROW_ELSEWHERE` are its
  `RECORD_BOUND`, `RECORD_ABSENT` and `RECORD_NOT_INLINE`. A write cursor keeps `getSlottedPage()`.
- **`NodeStorageEngineReader.acquireDocumentPage`** gives the page and not a slot. The row branch in
  `lookupSlotWithGuard`, where `SlotLocation.data()` is `null`, is then not needed.
- **`moveToOtherPage`** holds the new page before it gives the old one back. `bindRow` takes a guard as an
  argument for the same reason; there it needs none.
- **After a failed move** both bind the old record again: the branch in its own way, and `stayAfterDamage` through
  `moveToSingleton`, which the branch replaces.
- **The bind by a switch over the kind** saves the call through `FlyweightNode`. `bindRow` has that call today and
  can take the same switch.
- `RowCursorConformanceTest` counts expanded pages. It fails if the first point is forgotten.

## Proof that nothing is lost

FMT-273 asks for random histories against a model outside the store. `ModelHistoryConformanceTest` runs
them; each stored page of every history also goes through the encoder and back.

- After every commit, every revision is read completely with empty caches: through the cursor and
  through the name index, the path index and two value indexes. Settings: the four versioning types with 1, 2, 3
  and 8 revisions to restore.
- The same after a power loss at every write and every sync of a commit, with the writes in flight lost
  and with them applied.
- The default suite runs one history for each setting. `-Dsirix.rowform.histories=N` runs N, and
  `-Dsirix.rowform.firstSeed` says where to begin. The first difference prints seed, revision and node.

| Run | Seeds | Histories | Revisions | Crashes | Complete reads of a revision | Time |
|---|---|---:|---:|---:|---:|---:|
| default suite then | 1 | 36 | 305 | 128 | 4,170 | 15 s |
| long run, two processes side by side | 2 to 76 and 102 to 176 | 5,400 | 48,265 | 87,510 | 888,317 | 23 min |

No difference was found. An earlier long run had stopped at pages that hold no record and only name an overflow
page. The encoder declines such a page, as it has to, and the check of the test wanted a row form for it. The
case is now a test of its own (`aFragmentThatOnlyNamesAnOverflowPage`), and the numbers are those of the run after that.

The histories clear the caches after a truncation: what a process keeps in memory about revisions that a truncation
touched has a task of its own. They also leave out one length of text. `FULL` versioning misreads a text of 1,009 to 1,014 bytes on this base; main has the
repair (#1682). Example: store `["x",["y",<text of 1,009 bytes>]]`, commit, reopen, remove the inner array:
`NegativeArraySizeException`.

The same with row pages in the store, which the reader reads. Each setting runs twice: once in the slotted form, and once with
every page as rows that can be (1 and 3 revisions to restore) or with a random choice for each page (2 and 8).

| Run | Seeds | Histories | Revisions | Crashes | Complete reads of a revision | Row pages, slotted pages | Time |
|---|---|---:|---:|---:|---:|---:|---:|
| default suite | 1 | 76 | 653 | 384 | 9,548 | 487, 500 | 75 s |
| long runs | 2 to 51 | 3,800 | 33,875 | 87,626 | 746,993 | 18,826, 32,605 | 41 min |
| again, after the last change of the reader | 201 to 212 | 912 | 7,890 | 21,024 | 178,506 | 5,081, 6,512 | 6.7 min |

No difference was found. The log of a long run has errors of `JsonDiffSidecar`: a power loss can leave half of a file of update
diffs, and a truncation says so and goes on. Such a file is a cache next to the store, and its reader refuses it. In addition, the tests of `sirix-core` and `sirix-query` ran once with a storage that writes every page as rows
that can be one: about 20,000 tests, of which about 100 failed and none with a wrong answer. Those that failed ask for bytes of the slotted form, or
that a scan is served from columns, or need options of the build. The 89 classes of `io.sirix.index.hot` did not run in this way.

Scans have histories of their own (`RowScanValuesConformanceTest`): 900 objects with ten fields that hold every class of value,
several classes in one field, overflow values and gaps; then four revisions that change, remove and append. 1,280
queries, which are filters, aggregates, groups and sorted scans, have to give the answers of the store in the slotted form, and may expand no page.
The suite runs one history for each versioning type, and `-Dsirix.rowform.scanHistories=N` runs N. A run of 25 each, on stores
with rows everywhere and with a mixture of both forms, found no difference.

### The switch of the tests

No writer makes a row page yet, so the histories need one that does. `NodeStorageEngineWriter.STORAGE_OF_TESTS` is a
package-private field of a test-only purpose: a test puts a function there that wraps the storage of each new
writer. `RowPagesInStores` replaces the image of a page that is about to be written by its row form. No property,
no option and no public method reaches the field, and it is `null` outside tests. **It goes before the format is
frozen**: the writer takes its place, and the histories then run with the writer's own choice.

## Mutation testing

PIT over the classes of the row form made about 2,425 mutants. All but 18 are found by a test.
17 of these change nothing that can be observed; each has an entry with its reason in
[`.github/mutation-dispositions.toml`](../.github/mutation-dispositions.toml). The entries were checked against
a local report, and only the lane of a pull request can confirm them.

The reader adds `RowPage`, `RowPageOpener`, `RowRecord` and `RowLeaf` (764 mutants, 758 found) and, in the classes that were there
before, its own methods: engine, cursor, page class and node views (99 mutants, 98 found with the allocation test in its
lane and a chain of three fragments; the one without coverage is the merge of node histories, which is older than the reader and has
its own tests). `RowRecords` was measured again (295, 292 found). Four of the reader's survivors have an entry.

The scans add `RowLanes`, `LaneKernels`, `RowPredicate`, `RowFieldScan`, `RowComparison`, `RowSlots` and `TimeBounds` with
1,159 mutants. Eight live in the last reports. Five of them change nothing that can be observed. The other three only cost
objects, and are found by a test in a process of its own: `RowScanAllocationBudgetTest` in the lane of the top compiler, and
`aPlanBringsEveryCodeToTheFrontOfItsLane` in a new JVM. All eight have an entry; those of the three carry the runs with the
mutant in place. In `RowLeaf`, whose methods for scans are new, and in the new lines of `DiffReadPageCandidates` no mutant
lives. The last four of these were killed by hand, one at a time, and not by a further run of PIT: a decimal of a slot without a
record, a record that did not change but its page's form did (both directions), and a page that is
read in chunks. The older lines of the two classes have survivors that this work did not touch. The changed lines of `SirixVectorizedExecutor` and of `KeyValueLeafPage` were
not measured here: a mutant of theirs needs the query tests, and only the lane of a pull request has the time for that.

Four mutants of the encoder and the reader are open, because their answers are the same but not their work, and that is not equivalent. No test counts it,
and the lane will ask for a decision:

- `RowRecord.moveTo`, two bounds: `<=` for `<` enters a row again when the record is the first or the last of the row at
  which the reader stands.
- `RowRecord.key`: `>` for `>=` calls the check of a key for the document root, which passes.
- `RowLaneEncoder.choose`: `<=` for `<` compares one more width of a lane before it stops, or a few in a page with less
  than eight rows. The bytes are the same.

## What the next session must know

- The reader is ready for whatever mixture of forms the writer makes (FMT-272). The first change of a row page in a
  transaction makes its slotted form in memory, once; the writer decides again when it writes the page.
- Make the row form from the records **before** texts are compressed or replaced by numbers of the global
  dictionary: a page with either stays slotted. The switch of the tests replaces finished images and therefore
  cannot make rows of such pages, nor of encrypted resources.
- When the writer chooses the form itself, take `STORAGE_OF_TESTS` and `RowPagesInStores` out and run the histories of FMT-273
  with the writer's choice.
- The page that a commit leaves in the cache is slotted. The next reader gets the row page only from the
  store. Whether a writer should hand over the row form is open; it would save memory.
- Take the exception for `FULL` out of `ModelHistory` once the base has main's repair.
- Scans read rows ([Scans](#scans)). `DirectPageScanner`, `ColumnarScanAxis`, `PageScanIterator`, `ColumnarPageExtractor`
  and `DocumentLongColumn` still make or ask for the slotted form; no query reaches them. Whoever wires one of them has to
  give it lanes first, or `expandedPages` in `RowScanWorkBudgetTest` will tell.
- Two costs of a cold read belong to the reader and not to the scans. Opening a row page makes the places of all
  its values, whichever a query wants: about two thirds of the processor time of a cold ClickBench Q3, which needs 1.44 times the instructions of the slotted form. The places could be
  made at the first move of a cursor to the page, and the places of the columns of a shape kept with the shape table. And the shape
  table of a resource is read whole when the resource is opened (3.4 MB of objects for ClickBench); its segments could be read
  when a page names a shape of them.
- A cursor on a page of rows that also has a slotted fragment reads a record of that fragment through `getRecord`, with an
  object for each and a second count in `lifecycle.documentVisits`. The answers are right. The accounting of
  `CoreDiffReadFixture` sees it as soon as stores mix both forms.
- `RecordPagePrefetcher` can ask a transaction that its session has just closed. With assertions on, its thread ends
  with "Transaction is already closed!"; without them the page is only not fetched ahead. It is older than row pages.
- Tests that look for the frames of record pages in a file (`OwnedRecordPageChecksumConformanceTest`) look for the kind of the
  slotted form only. They have to learn kind 22 when the writer makes rows.
- `ShapeReader` accepts a link over 0 node keys, which FMT-261 excludes and no writer makes. The scans read such a
  record by itself and do not go round in circles.
- `RowPageEncoder.encodeAgain` throws when a decoded record cannot be read back from its own image. No page reaches
  this today, because the decoder refuses such a record before.
- `:sirix-core:test` in one process stopped with `OutOfMemoryError` in a container with 15 GB: in
  `PartialGroupAggregationTest`, `GroupTableSpillPassPlanTest` (aggregation grant) and `JacksonJsonShredderTest.testLarge`
  (page slots). The base branch stops there in the same way. Gradle then skips the classes that are left, so look at
  which classes ran and not only at the failures. With a heap of 3 GB in a process of their own they pass. With the scans the suite stopped once
  more, killed for lack of memory beside a run of valgrind; the 548 classes without a result ran afterwards in four parts, without a
  failure. `ResourceReplacementTest#recoveryPreservesWhitespaceInResourceNames` needs a file system encoding of UTF-8
  (`LC_ALL=C.UTF-8`), which this container does not have by itself.
- Nothing here has been timed. The counts are above; the paired timing needs a quiet machine. Time three operations on a held page
  first, because they count the most above the slotted form: a move to an object (3.4 times the instructions), a copy of a
  record (up to 1.8 times) and any move (1.5 times). The writer should not become the default before that.
