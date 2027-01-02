# The row form of document pages: what is built

The row form stores the records of a document page as rows with a common shape. The specification is
[FMT-260 to FMT-273](../spec/FMT-disk-format.md#fmt-260--row-page), [FMT-278](../spec/FMT-disk-format.md#fmt-278--packed-text-columns) and [FMT-279](../spec/FMT-disk-format.md#fmt-279--scans-read-rows). This document is for whoever builds
on it: what exists, how to call it, what was decided on the way and what the other
choice would have cost. [ROW_FORM_EXPLAINED.md](ROW_FORM_EXPLAINED.md) explains the form to a reader who knows no database.

**The writer chooses the form of each document page by the rule of FMT-265, and stores contain row pages.** There
is one format and no switch. What the writer does, what it costs and what it saves is in
[The writer](#the-writer).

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
| Choice at the place where a page is encoded | `page/DocumentPageForms`, `page/RowFormChoice`, `page/row/RowSizeBound`, `PageKind`, `NodeStorageEngineWriter` | FMT-265, FMT-271 |
| Packed columns: numbers and letters in text columns | `page/row/PackedColumnEncoder`, `PackedLetters`, `WholeNumberText`, `DecimalBytes`, `PackedTexts`, and `PackedLane` for scans | FMT-278 |
| Memory of row pages, for every thread | `page/row/RowFrames` | FMT-272 |
| Cursor and node views | `AbstractNodeReadOnlyTrx`, `NodeStorageEngineReader`, `bindRow` of the 13 JSON node classes | FMT-272 |

Not built: the second layer (zstd). XML, hashes and DeweyIDs: [ROW_FORM_XML.md](ROW_FORM_XML.md).

## Interfaces

### For whoever writes pages

- A writer gives a `KeyValueLeafPage` its `DocumentPageForms` (`setDocumentPageForms`) before the page is encoded.
  `PageKind` then asks for the form. A page without it stays slotted, so a page of another index or of an XML resource
  has none.
- `DocumentPageForms` has a supplier of the `ShapeAppender`: a transaction whose pages are not asked never opens the table.
  Before pages are encoded on other threads, `NodeStorageEngineWriter` opens it on its own.
- `RowFormChoice.write` is the plain way: it takes the size of the slotted form and encodes. The writer uses the object behind
  `RowFormChoice.begin`, which gives the same answer with less work; `RowFormWriterPropertyTest` compares both.
- `shapeAppender()` may be used by several threads. `commitShapeTable` writes the new shapes behind the
  last page and in front of the revision root. Rollback, revert and truncation need no call.
- `KeyValueLeafPage.copyRows` puts rows as slots into a page that is changed, without a slotted form of the page that was
  read.
- A page is encoded in the memory of its thread: 0.9 MB for each thread that encodes, 0.4 MB for each that decodes.

### For whoever reads pages

- `KeyValueLeafPage` stays one final class with two forms inside. `holdsRows()` asks for the form,
  `rows()` gives the rows to a reader that can use them, and `slottedPageIfPresent()` gives the slotted
  frame without making one. Every other method answers as on the slotted form; if it has to, the page makes that
  form **once** and keeps it. `RowLeafConformanceTest` holds every public method to that and fails for a new
  method that nobody sorted into one of its lists.
- A row page is read in two steps. `PageKind.ROW_PAGE` reads the envelope and leaves `needsShapes()`; the
  reader calls `openRows(shapes)` before a cache or another thread sees the page.
- `RowRecord` is where a reader stands. `moveToKey(rows, key)` goes to any record. A cursor that holds the page calls the
  parts itself, because small methods are compiled into the caller: `isInRow` and `moveInRow` for the row on which it stands, `isInNextRow` and
  `moveInNextRow` for the next one, `moveToRow` for all others. Only the last one reads the page: a bit in the bitmap of row
  starts, a population count, the run of the row, its shape. `moveTo(rows, slot)` is the same with a slot.
- The bits 60 to 62 of a run in an **opened** page say how many runs behind it (at most 7) are the same but for their place.
  The opener writes them; no stored byte has them.
- **A copy of a record (`getRecord`) in a read transaction reads the page when it is asked.** It has its key and kind, and keeps the page and
  the place of its row (`FlyweightNode.referToRow`, made by `FlyweightNodeFactory.createForRow`). It is bound (`isBound()`) until `unbind()`,
  a change, a snapshot or its serialization takes everything out of the page. It does not hold the page. When the page was given back, each
  question fails with `IllegalStateException` ("Page N was given back …"): **whoever keeps a copy longer than the page has to unbind it
  first**, as with a slot. A write transaction still gets copies that have everything (`createFromRow`), because it unbinds each one anyway.
- `RowPage` answers a single question about a record from its key and run (`…OfCopy`), or gives the places of a row once for a caller
  that wants all of it (`entryAt`, `lanesAt`, `headAt`, …). `RowRecord.run()` gives the run.
- `slottedRest()` has the records of a merged page that came from fragments in the slotted form.
  A row gives a record of its own, but a record from there is a view of the page. Who releases the page first takes a
  copy (`NodeStorageEngineReader.withoutPage`).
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
| `NodeStorageEngineReader`: record by key | 678, 699, 782, 832, 3394 | in place; a value in an overflow page is read from there |
| the same: page for a cursor on another page | `acquireDocumentPage` | in place; the cursor asks the page for its rows and binds the row |
| the same: open a page, all fragments of a chain | 1963, 3222, 3799 | opens the rows with the shape table of the revision, merges them in place |
| the same: is the cached page alive | 2310, 2338, 2344, 3457 | asks for a form of any kind |
| the same: columns without the page | `getRecordPageRegionsOnly` | refused with `null` when the page is of rows. The image that was read for the question is kept, and the page is opened from it, so nothing is read twice |
| the same: columns of the fragments of a page | `getRecordPageFragmentRegions` | a caller that can read rows gets each fragment in its own form (`RegionsOnlyPage.rows()`); any other gets `null`, and the page is put together from the fragments that were read |
| the same: columns of a page in memory | 2580, 2609 | a row page has none, and says so; its lanes take their place (`RowLanes`, FMT-279) |
| the same: symbol tables, texts that are numbers in a dictionary | 1220, 1334, 2253, 3362 | a row page has neither, and says so |
| `AbstractNodeReadOnlyTrx`: move | 817, 827, 973, 1100, 1259 | in place |
| the same: move of a writer | 1431 | slotted, for its pages are changed |
| node views of `node/json` | `bindRow` | in place |
| `XmlNodeFactoryImpl`, XML node views | all | an XML store has no row page |
| **Writer** (`sirix-core`) | | |
| `NodeStorageEngineWriter`: record to change, slot to copy | 1410, 1439, 1456, 1506, 1527 | reads the page of the transaction, which is slotted |
| the same: page to write | 3950, 3972, 4041, 5241 | slotted in memory; `PageKind` chooses the form on storage |
| the same: samples for a symbol table | 4766 | slotted |
| `VersioningType`: copy of the last pages for a change | `slotsToTakeAsRuns`, `takeRuns`, `copyAllSlots` | the rows go as slots straight into the page of the transaction; the page that was read stays as it is |
| the same: merge of slotted fragments for a reader | `combineRecordPages` | not reached with rows: `mergeRows` takes them |
| the same: merge beside rows | 1110 | in place for the fragments of rows |
| `PageKind`: write a page | `serializeKeyValueLeafPage` | writes either form |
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
| `SirixVectorizedExecutor`: columns without the page | `getRecordPageRegionsOnly` | asked for each page, as a store may have pages of both forms; a page of rows is refused, and then taken as it was read |
| the same: a filter on one field over a page of several fragments | `countFragmentedPageFromRegions` | in place, fragment by fragment, newest first: columns of a slotted one, lanes of one of rows, without putting the page together |
| the same: filters with count, sum, min, max, avg and group by | `parallelGenericPredicateCount`, `…Aggregate`, `…GroupByCount`, `typedGroupKeyCounts` | in place: `RowPredicate` over lanes, then the matching rows |
| the same: count, count of distinct values, sum, min, max, avg, group by of a field | `parallelCountDistinct`, `parallelAggregateMixed`, `parallelGroupByCount` | in place: `RowFieldScan` over lanes |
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

## The writer

### How a page gets its form

- **Where.** The choice is made in the encoder of a record page, `PageKind.KEYVALUELEAFPAGE`, which every way of writing goes through:
  a commit, a flush within a transaction, an asynchronous commit, the parallel import, a spilled epoch, a revert. FMT-265 lists
  when each makes its images. `RowFormWritersConformanceTest` runs all of them and fails if one leaves a page unasked.
- **Before FSST and numbers.** The row form always has the plain texts. The slotted form it is compared with is the one that
  would be stored, so with compressed texts or numbers of a dictionary. See [FSST and rows](#fsst-and-rows).
- **One form first.** `DocumentPageForms.Guess` remembers for pages of a similar number of records which form won last, and that
  form is made first. If rows come first, a lower bound of the slotted form can already be enough. If the slotted form comes first, a lower bound
  of the rows can.
- **The bound.** `RowSizeBound` adds what the columns of the row form need at least. It is fed by the regions of the slotted form, which have
  each text and number of a path anyway: bytes and number of the texts, whether a dictionary or the rows would keep them, the range and
  the divisor of numbers and of times. It reads no record again.
- **An early stop.** A page that the bound does not tell is encoded as rows, but the encoder stops as soon as its size is certain to be over
  the limit: after the links and before the texts, and again before the words of the values.
- **The answer is that of the rule.** `RowFormWriterPropertyTest` runs the writer and the plain way, which makes both images of every page, over the same
  sequences of pages and compares the forms, bytes, shapes and accounts. 46,080 pages on the last run, no difference;
  2,201 of them within 3 % of the limit, 3,191 that needed the credit of other pages, 13,914 with compressed texts.

### When a row page is changed

The first change of a page in a transaction takes its rows straight into the page that is written
(`KeyValueLeafPage.copyRows`). The page that was read stays as it is: no slotted form of it is made, neither in the cache
nor beside it. A page of several fragments does the same with each of them. A page that the transaction flushed and
changes again is read as every other; its records replace the older ones.
`RowFormWriterWorkBudgetTest` counts this: 30 row pages with one change each, five times, and no page is expanded, in any
versioning type.

### Pages that are spilled

A large plain transaction writes pages into a spill file and takes back what it changes again (a storage epoch). A shape cannot be taken
out of the table once a later page may have a higher number. So a spilled page has no part in the table:

- `DocumentPageForms.ofSpilledPages` gives the transaction a second set of numbers (`SpilledShapes`) that begins with those of the table. A
  page gets the row form if it is no larger than the slotted form, whatever its shapes cost.
- A reader inside the transaction takes the table by the key of the page: spill keys belong to the second set, all others to the table.
- The commit copies the image and puts the numbers of the table into it (`RowPageImage.renumber`). All have three bytes, so nothing
  moves, and the checksum is made anew. If the table lacks one of the shapes, the page is read and asked again. So the shapes of images that
  nobody stores cost nothing, and `StorageEpochStoreIdentityTest` finds the same bytes with and without epochs.
- Behind a byte pipeline the numbers cannot be reached: such a row page is read and encoded again. A page that found no room among the
  numbers of the second set is asked again too.

A load of 6,000 objects whose transaction may keep 32 pages in memory, for each page, against the base. Counted as the
[table below](#what-a-commit-costs):

| Data | Instructions, million | L1 data misses, thousand | Allocated bytes | Stored bytes |
|---|---:|---:|---:|---:|
| SH1 events | 142.1 → 74.7 (−47.4 %) | 191.2 → 166.0 | 223,876 → 204,080 | 2,300 → 1,005 |
| Generated contracts | 135.0 → 115.4 (−14.5 %) | 180.5 → 197.5 | 215,029 → 208,890 | 5,384 → 4,981 |
| JSONBench posts | 161.6 → 162.9 (+0.8 %) | 248.1 → 246.8 | 258,930 → 260,314 | 15,605 → 15,603 |

The posts stay slotted; their +0.8 % and the 1,384 bytes are the pages near the limit and the accounts of the shapes, the same reasons as in
the table below. What the data misses of the generated contracts come from was not isolated; see there how far such counts carry.

An earlier state of this branch added the shapes when the page was spilled
([post-mortem](postmortems/spilled-page-shapes.md)). A flush into the data file (`KEEP_OPEN_ASYNC_FLUSH`, the parallel import) still does:
its images are stored where they are, so their numbers are final, and a shape of an image that is replaced later stays in the table.

### What a commit costs

Counts and not times. *Base* is `2e59ba5c`, where every page is slotted.

| Data and work, per | Instructions, million | L1 data misses, thousand | Allocated bytes | Stored bytes |
|---|---:|---:|---:|---:|
| SH1 events: rows. One record per commit, a commit | 53.6 → 29.4 (−45.1 %) | 62.3 → 51.7 | 539,422 → 395,026 | 4,245 → 3,485 |
| One record on each page, a page | 68.8 → 20.1 (−70.8 %) | 49.7 → 25.9 | 218,813 → 54,664 | 1,104 → 460 |
| Every tenth object, a page of the store | 69.7 → 24.6 (−64.6 %) | 57.6 → 33.7 | 314,811 → 95,696 | 1,335 → 795 |
| Load, a page | 58.6 → 55.2 (−5.8 %) | 142.9 → 135.9 | 181,768 → 181,441 | 2,484 → 1,206 |
| Generated contracts: near the limit. One record per commit, a commit | 44.1 → 30.3 (−31.3 %) | 62.6 → 55.4 | 469,514 → 377,154 | 4,192 → 3,674 |
| One record on each page, a page | 69.0 → 65.5 (−5.2 %) | 53.6 → 44.0 | 171,517 → 67,791 | 2,339 → 2,174 |
| Every tenth object, a page of the store | 68.5 → 64.2 (−6.2 %) | 63.4 → 50.9 | 271,199 → 129,894 | 2,114 → 1,821 |
| Load, a page | 61.4 → 55.4 (−9.7 %), see below | 186.4 → 157.3 | 185,231 → 188,386 | 5,582 → 5,282 |
| JSONBench posts: full pages stay slotted. One record per commit, a commit | 42.9 → 43.9 (+2.3 %) | 68.8 → 60.7 | 523,951 → 440,702 | 6,672 → 6,430 |
| One record on each page, a page | 69.4 → 65.9 (−5.1 %) | 68.3 → 57.6 | 183,912 → 85,330 | 6,618 → 6,470 |
| Every tenth object, a page of the store | 65.4 → 64.7 (−1.0 %) | 70.4 → 57.6 | 241,892 → 114,664 | 4,726 → 4,364 |
| Load, a page | 65.0 → 62.3 (−4.2 %), see below | 164.8 → 164.1 | 231,676 → 231,749 | 16,972 → 16,961 |

Callgrind counted the native code of the first compiler, which gives the same code in both builds. The optimising compiler moves the shares by a few points.

Instructions repeat to 0.1 %. Cache misses do not, because the place of the memory changes from run to run: three runs of one build gave
147 to 174 thousand instruction misses for a page of *every tenth object* of the generated contracts, and those of the new code 164 to 190. So this row,
which is above the base in the mean, shows no difference that is certain. Instruction misses are fewer for small commits and for one record
on each page (7 to 34 %), and within 1.2 % for the loads.

The column of the data misses is one run in a cache with 12 ways, and it does not repeat for the loads: three runs of the base gave 115 to 143 thousand for
a page of the SH1 load, and three of the new code 136 to 179. Read there *not known* and take these counts, made with 64 ways, so that two addresses
seldom compete for a place. Two runs each, on the final code; they agree within 2 %:

| Work, for each page | L1 data misses, thousand | Misses of the last level, data |
|---|---:|---:|
| SH1, load | 421 → 445 (+5.6 %) | 4,476 → 4,512 (+0.8 %) |
| Generated contracts, every tenth object | 77.3 → 62.3 (−19 %) | 6,498 → 3,787 (−42 %) |
| SH1, the encoder alone | 5.6 → 4.9 (−12 %) | 181 → 128 |

The +5.6 % of the SH1 load is above the base. An earlier text here called the place of the objects on the heap the likely reason and said that the encoder has no part
in it. A profile by method showed that both were wrong. The load was counted again, main `6257a6bf` against the joined branch, in four positions of the heap
(young generation of 380, 390, 400 and 410 MB) for each size of cache; 72 pages, 4,215 → 3,668 million instructions (−13.0 %):

| First cache for data | L1 data misses in the four positions, million | Mean |
|---|---|---:|
| 32 kB, 64 ways | 29.7, 31.4, 29.6, 28.9 → 30.9, 32.0, 31.0, 30.7 | 29.9 → 31.2 (+4.2 %) |
| 48 kB, 12 ways, as in the fast cores of the laptop | 8.6, 8.0, 10.1, 9.4 → 9.8, 8.4, 9.4, 9.7 | 9.05 → 9.32 (+3.0 %) |
| 64 kB, 64 ways | 2.54, 2.42, 2.32, 2.47 → 2.43, 2.46, 2.39, 2.56 | 2.44 → 2.46 (+1.0 %) |

- **At 32 kB it repeats:** it is above main in each position. At 48 kB one position is 7 % below main and one 14 % above it, and main itself differs by 27 % between
  two positions, so nothing smaller than that is certain. At 64 kB there is no difference.
- **The choice and the encoder of rows** have 0.41 to 0.43 million misses, in each size the same (`RowRecords.reset` 0.10, `RowColumnEncoder.collect` and
  `RowSplitter.link` 0.04 each). They read a page into arrays of their own, which do not stay in 32 kB. The encoder of the slotted form, which they stand for, had 0.15 (48 kB) to 0.27
  million (32 kB) more than now. What is left, about 0.15 to 0.25 million, belongs to the row form.
- **The rest is code that does the same work as before.** Methods with exactly the same number of instructions have 0.2 to 0.3 million more, and others go up in one position
  and down in the next. That they find less of their data after a page was encoded
  would explain it and is not proven. No single method carries it.
- **Smaller arrays did not help.** A trial with revisions as `int` and without child links for records that have no children took 0.03 to 0.05 million misses from the encoder
  and gave none in the sum (48 kB: 9.4 → 9.9 million). It is not in the code.
- Misses of the last level are equal within 1 % (321 to 326 thousand for the whole load), and misses for instructions go from 101.9 to 103.7 million (+1.8 %).

So the load saves 550 million instructions and pays with 0.3 to 1.1 million lines that come from the second level. Whether that costs time is for the measurement on the quiet machine;
the counts do not say that it does.

The table was made when a page had to become a tenth smaller. Its other rows were not made again, for [What an update costs](#what-an-update-costs) counts the same work on the code of today.

**The two loads near the limit are below main.** They had +12.8 % (generated contracts, 92 of 100 pages near the limit) and +3.9 % (JSONBench) because those pages were made in both forms. [No tenth has to be saved](#why-no-tenth-has-to-be-saved)
any more, so a page is made once unless the two sizes really lie together. Counted again on 2 January, main `622ca4405` against this branch, loads of 3,400 records in the first compiler tier, a page: 61.36 → 55.39 million instructions for the contracts and 65.03 → 62.28 million for JSONBench.
Nothing has to be decided from the first pages of a load and remembered, so the rule for the form and the stored bytes stay as they are.

What was above the base then, and why:

- **Pages near the limit were made in both forms.** That was most of the +2.3 % of small commits of JSONBench too.
- **The accounts of the shapes.** A resource that declines a page because of its shapes takes 64 kB for them, once for each session
  (FMT-265). The load of generated contracts makes 24 pages for each new resource, so the table shows +3,155 bytes for each. It is 69 kB for each
  load, with a warm process too. A load of 100,000 objects allocates 0.1 % more for JSONBench posts and less for the other data.
- **References to overflow pages.** The choice walks over them: 112 bytes for a page that has any, 312 if it is made in both forms
  (table under [Allocation](#allocation)).

Pages that stay slotted and are clear cost no instruction that can be counted: with the slotted form forced, 470 JSONBench pages take
8,855.0 million instructions, and the base takes 8,855.5. With the choice the encoder takes 71 per mille more for these pages (39 of a whole load), and for 200 pages of
GitHub events 14. This is not the "per mille" that was asked for, and it is all in the pages near the limit. A closer bound would also have to
know the shapes and links, which means reading every record: that costs all pages what it saves on some, and 6 % of the JSONBench pages
would still be made twice.

A load of 100,000 objects, for each page, in an ordinary process:

| Data | Allocated bytes | Stored bytes |
|---|---:|---:|
| SH1 | 178,020 → 177,492 | 2,126 → 813 |
| ClickBench | 219,253 → 218,713 | 4,378 → 3,034 |
| JSONBench | 214,332 → 214,595 | 15,698 → 15,697 |

Encoding alone, instructions for each page, made by the optimising compiler: SH1 1,234,795 → 1,125,356, ClickBench 4,864,296 → 4,268,703.
The tables were made before the joined format branch (`143e8279e`) was merged in. Counted again as that branch without and with the writer,
the twelve rows kept their sign and size. Instructions, in the order of the table: −45.2, −70.8, −64.6 and −5.6 %; −31.4, −5.1, −6.2 and
+13.1 % (now −9.7); +2.6, −5.0, −0.8 and +4.3 % (now −4.2). The stored bytes were the same as in the table.

A commit that adds a shape writes one page more, the table page. Any other writes and reads the same number of pages as before
(`ShapeTableUnusedWorkBudgetTest`).

### What an update costs

[FMT-280](../spec/FMT-disk-format.md#fmt-280--what-a-change-costs) asks that a change costs no more stored bytes than in the slotted form. `RowUpdateCounts` counts one commit of 1, 200 and 5,000 changed
records on five stores of 6,000 records (ClickBench 5,000), each in the four versioning types with 3 revisions to restore; main is `622ca4405`, and each form works on a store of its own with the same document. Under 5,000 a commit takes all records that a case leaves, where these are fewer.

**Stored bytes of the commit as a percentage of main,** for 1 · 200 · 5,000 records: data pages, the page of the shape table and all pages above them. The same in bytes stands in
[ROW_FORM_COUNTS.md](ROW_FORM_COUNTS.md#stored-bytes-of-an-update).

| Data | Versioning | number | text | other size | other type | record at the end | record in the middle | record deleted | field renamed | field added |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| contracts | FULL | 81 · 88 · 90 | 80 · 88 · 90 | 77 · 82 · 90 | 49 · 33 · 50 | 84 · 83 · 85 | 86 · 90 · 95 | 35 · 32 · 33 | 83 · 87 · 90 | 90 · 93 · 98 |
| contracts | INCREMENTAL | 51 · 76 · 80 | 51 · 76 · 82 | 51 · 72 · 83 | 78 · 34 · 62 | 81 · 75 · 84 | 79 · 83 · 88 | 43 · 32 · 41 | 65 · 76 · 79 | 84 · 87 · 98 |
| contracts | DIFFERENTIAL | 68 · 76 · 83 | 68 · 75 · 85 | 66 · 71 · 86 | 51 · 33 · 63 | 74 · 77 · 85 | 76 · 83 · 89 | 40 · 32 · 41 | 73 · 75 · 82 | 81 · 86 · 97 |
| contracts | SLIDING | 51 · 73 · 87 | 51 · 73 · 89 | 51 · 69 · 90 | 67 · 33 · 86 | 74 · 75 · 84 | 72 · 83 · 88 | 72 · 32 · 41 | 62 · 73 · 85 | 76 · 82 · 97 |
| events | FULL | 50 · 40 · 67 | 50 · 40 · 68 | 50 · 39 · 75 | 29 · 11 · 31 | 54 · 46 · 35 | 52 · 43 · 60 | 21 · 11 · 22 | 59 · 39 · 66 | 56 · 47 · 96 |
| events | INCREMENTAL | 53 · 37 · 60 | 53 · 36 · 61 | 53 · 36 · 75 | 59 · 15 · 47 | 57 · 45 · 35 | 56 · 42 · 50 | 38 · 15 · 38 | 65 · 36 · 58 | 61 · 49 · 97 |
| events | DIFFERENTIAL | 52 · 34 · 59 | 52 · 34 · 59 | 52 · 34 · 74 | 40 · 14 · 48 | 57 · 46 · 35 | 55 · 41 · 53 | 33 · 13 · 39 | 61 · 34 · 57 | 58 · 46 · 96 |
| events | SLIDING | 53 · 34 · 61 | 53 · 35 · 62 | 53 · 34 · 73 | 57 · 15 · 78 | 58 · 45 · 35 | 56 · 41 · 50 | 61 · 14 · 38 | 62 · 35 · 58 | 59 · 43 · 95 |
| orders | FULL | 51 · 47 · 49 | 52 · 47 · 49 | 51 · 46 · 51 | 41 · 26 · 35 | 52 · 49 · 47 | 51 · 49 · 57 | 32 · 26 · 25 | 56 · 47 · 49 | 54 · 50 · 67 |
| orders | INCREMENTAL | 55 · 44 · 48 | 55 · 44 · 51 | 55 · 43 · 52 | 58 · 27 · 46 | 54 · 49 · 47 | 54 · 49 · 55 | 43 · 27 · 39 | 64 · 44 · 47 | 58 · 49 · 76 |
| orders | DIFFERENTIAL | 53 · 44 · 47 | 53 · 44 · 51 | 53 · 43 · 51 | 46 · 26 · 46 | 55 · 49 · 47 | 53 · 48 · 56 | 40 · 26 · 39 | 59 · 44 · 46 | 56 · 48 · 75 |
| orders | SLIDING | 55 · 44 · 47 | 55 · 43 · 50 | 55 · 43 · 51 | 58 · 26 · 62 | 55 · 48 · 47 | 55 · 48 · 54 | 59 · 26 · 39 | 62 · 44 · 46 | 57 · 47 · 73 |
| ClickBench | FULL | 62 · 65 · 69 | 63 · 70 · 69 | 62 · 65 · 69 | 54 · 21 · 23 | 66 · 77 · 64 | 66 · 70 · 69 | 47 · 23 · 18 | 70 · 65 · 69 | 68 · 70 · 76 |
| ClickBench | INCREMENTAL | 60 · 28 · 61 | 60 · 45 · 73 | 60 · 28 · 60 | 68 · 36 · 29 | 67 · 77 · 64 | 66 · 65 · 66 | 60 · 37 · 22 | 69 · 30 · 61 | 68 · 40 · 78 |
| ClickBench | DIFFERENTIAL | 61 · 57 · 60 | 61 · 64 · 72 | 61 · 57 · 59 | 58 · 23 · 29 | 66 · 77 · 64 | 65 · 69 · 67 | 55 · 24 · 22 | 66 · 57 · 60 | 66 · 66 · 77 |
| ClickBench | SLIDING | 60 · 27 · 61 | 60 · 44 · 73 | 60 · 28 · 60 | 64 · 35 · 75 | 65 · 77 · 64 | 64 · 65 · 66 | 68 · 37 · 22 | 65 · 29 · 61 | 64 · 38 · 76 |
| JSONBench | FULL | 55 · 55 · 58 | 55 · 55 · 58 | 56 · 56 · 59 | 41 · 26 · 31 | 59 · 57 · 55 | 58 · 56 · 58 | 32 · 26 · 29 | 66 · 55 · 58 | 60 · 57 · 67 |
| JSONBench | INCREMENTAL | 56 · 53 · 57 | 56 · 53 · 56 | 56 · 54 · 59 | 66 · 26 · 35 | 62 · 58 · 55 | 61 · 56 · 57 | 45 · 26 · 41 | 80 · 53 · 56 | 63 · 56 · 73 |
| JSONBench | DIFFERENTIAL | 56 · 53 · 57 | 56 · 53 · 56 | 56 · 54 · 58 | 45 · 26 · 36 | 61 · 58 · 55 | 60 · 56 · 57 | 37 · 26 · 42 | 66 · 53 · 56 | 60 · 56 · 72 |
| JSONBench | SLIDING | 56 · 53 · 56 | 56 · 53 · 56 | 56 · 54 · 58 | 63 · 26 · 55 | 61 · 57 · 55 | 60 · 55 · 57 | 64 · 26 · 41 | 71 · 53 · 56 | 61 · 55 · 71 |

None of the 540 cases is above main. What a change does to the form:

- **Same type and size, another size:** the row keeps its shape. Only the changed record goes into the fragment, as a row of its own.
- **Another type, a new name, a new field:** the row needs another shape. If no record had it yet, the commit writes a page of the shape table, 3 to 690 bytes for the shapes of one record here (ClickBench has 105 fields), once. All later records of that shape use it.
- **A commit that adds a shape writes one page more** than main, in 310 of the 540 cases; the others write exactly as many. It reads as many pages as main (374 cases), one or two fewer (72) or one more (94), which is the newest page of the shape table.
- **Allocation:** no commit with its changes allocates more than main. The change by itself, before the commit, allocates up to 5 % more in 81 cases and 8 % more when 200 rows of ClickBench are appended; the commit gives back more than that.
- **The first read after the commit** allocates 0.13 to 0.98 of main, and 1.006 in one case. It reads as many pages in every case.

**Instructions as a part of main,** for code of the first compiler: the change with its commit · the commit alone. Each cell is one count of 266; "–" was not counted, and its bytes stand above.

| Data | Versioning | Records | number | text | other size | other type | record at the end | record in the middle | record deleted | field renamed | field added |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| contracts | SLIDING | 1 | 0.13 · 0.14 | 0.20 · 0.30 | 0.13 · 0.14 | 0.22 · 0.37 | 0.31 · 0.33 | 0.27 · 0.31 | 0.21 · 0.21 | 0.16 · 0.19 | 0.28 · 0.32 |
| contracts | SLIDING | 200 | 0.12 · 0.06 | 0.12 · 0.07 | 0.12 · 0.06 | 0.14 · 0.16 | 0.21 · 0.53 | 0.20 · 0.18 | 0.15 · 0.11 | 0.12 · 0.07 | 0.17 · 0.15 |
| contracts | SLIDING | 5,000 | 0.24 · 0.31 | – | – | 0.40 · 0.81 | – | 0.61 · 0.69 | 0.41 · 0.43 | – | 0.47 · 0.82 |
| contracts | FULL | 1 | 0.31 · 0.39 | – | – | 0.46 · 0.87 | – | 0.41 · 0.46 | 0.50 · 0.70 | – | 0.45 · 0.52 |
| contracts | FULL | 200 | 0.33 · 0.38 | – | – | 0.54 · 1.37 | – | 0.52 · 0.62 | 0.51 · 0.79 | – | 0.55 · 0.68 |
| contracts | FULL | 5,000 | 0.60 · 0.78 | – | – | – | – | – | – | 0.60 · 0.78 | – |
| contracts | INCREMENTAL | 1 | 0.13 · 0.14 | – | – | 0.28 · 0.48 | – | 0.32 · 0.38 | 0.23 · 0.28 | – | 0.35 · 0.44 |
| contracts | INCREMENTAL | 200 | 0.12 · 0.08 | – | – | 0.14 · 0.18 | – | 0.21 · 0.20 | 0.15 · 0.12 | – | 0.18 · 0.16 |
| contracts | DIFFERENTIAL | 1 | 0.22 · 0.31 | – | – | 0.31 · 0.64 | – | 0.32 · 0.41 | 0.32 · 0.45 | – | 0.33 · 0.45 |
| contracts | DIFFERENTIAL | 200 | 0.30 · 0.39 | – | – | 0.33 · 0.85 | – | 0.40 · 0.58 | 0.32 · 0.54 | – | 0.39 · 0.58 |
| events | SLIDING | 1 | 0.14 · 0.15 | 0.15 · 0.16 | 0.13 · 0.12 | 0.19 · 0.25 | 0.30 · 0.28 | 0.23 · 0.20 | 0.18 · 0.14 | 0.16 · 0.17 | 0.22 · 0.19 |
| events | SLIDING | 200 | 0.10 · 0.04 | 0.10 · 0.04 | 0.10 · 0.05 | 0.12 · 0.10 | 0.21 · 0.49 | 0.18 · 0.11 | 0.14 · 0.09 | 0.11 · 0.05 | 0.14 · 0.08 |
| events | SLIDING | 5,000 | 0.19 · 0.23 | – | – | 0.35 · 0.63 | – | 0.54 · 0.49 | 0.43 · 0.43 | – | 0.39 · 0.65 |
| events | FULL | 1 | 0.26 · 0.31 | – | – | 0.37 · 0.72 | – | 0.33 · 0.35 | 0.45 · 0.59 | – | 0.32 · 0.34 |
| events | FULL | 200 | 0.27 · 0.30 | – | – | 0.46 · 1.18 | – | 0.38 · 0.42 | 0.46 · 0.72 | – | 0.36 · 0.42 |
| events | FULL | 5,000 | 0.33 · 0.40 | – | – | 0.54 · 1.20 | – | – | – | – | – |
| events | INCREMENTAL | 1 | 0.14 · 0.15 | – | – | 0.20 · 0.29 | – | 0.25 · 0.26 | 0.21 · 0.21 | – | 0.25 · 0.25 |
| events | INCREMENTAL | 200 | 0.11 · 0.05 | – | – | 0.12 · 0.11 | – | 0.18 · 0.11 | 0.14 · 0.10 | – | 0.15 · 0.09 |
| events | DIFFERENTIAL | 1 | 0.22 · 0.30 | – | – | 0.27 · 0.49 | – | 0.27 · 0.30 | 0.29 · 0.35 | – | 0.26 · 0.30 |
| events | DIFFERENTIAL | 200 | 0.24 · 0.28 | – | – | 0.29 · 0.66 | – | 0.30 · 0.37 | 0.29 · 0.46 | – | 0.28 · 0.36 |
| orders | SLIDING | 1 | 0.15 · 0.13 | 0.16 · 0.16 | 0.14 · 0.12 | 0.22 · 0.26 | 0.39 · 0.42 | 0.25 · 0.21 | 0.21 · 0.17 | 0.17 · 0.18 | 0.26 · 0.23 |
| orders | SLIDING | 200 | 0.14 · 0.07 | 0.14 · 0.07 | 0.14 · 0.07 | 0.15 · 0.13 | 0.22 · 0.57 | 0.22 · 0.15 | 0.17 · 0.11 | 0.14 · 0.07 | 0.18 · 0.11 |
| orders | SLIDING | 5,000 | 0.19 · 0.22 | – | – | 0.31 · 0.63 | – | 0.58 · 0.56 | 0.42 · 0.41 | – | 0.35 · 0.61 |
| orders | FULL | 1 | 0.29 · 0.33 | – | – | 0.41 · 0.61 | – | 0.37 · 0.38 | 0.48 · 0.59 | – | 0.38 · 0.40 |
| orders | FULL | 200 | 0.32 · 0.36 | – | – | 0.54 · 1.30 | – | 0.45 · 0.50 | 0.54 · 0.82 | – | 0.44 · 0.50 |
| orders | FULL | 5,000 | 0.36 · 0.43 | – | – | 0.54 · 1.26 | – | – | – | – | – |
| orders | INCREMENTAL | 1 | 0.14 · 0.13 | – | – | 0.26 · 0.33 | – | 0.26 · 0.25 | 0.24 · 0.24 | – | 0.30 · 0.32 |
| orders | INCREMENTAL | 200 | 0.14 · 0.07 | – | – | 0.15 · 0.14 | – | 0.22 · 0.15 | 0.17 · 0.11 | – | 0.19 · 0.11 |
| orders | DIFFERENTIAL | 1 | 0.23 · 0.29 | – | – | 0.30 · 0.46 | – | 0.31 · 0.34 | 0.32 · 0.38 | – | 0.31 · 0.35 |
| orders | DIFFERENTIAL | 200 | 0.28 · 0.33 | – | – | 0.34 · 0.79 | – | 0.36 · 0.45 | 0.34 · 0.53 | – | 0.34 · 0.45 |
| ClickBench | SLIDING | 1 | 0.34 · 0.37 | 0.34 · 0.37 | 0.34 · 0.37 | 0.36 · 0.39 | 0.48 · 0.47 | 0.39 · 0.38 | 0.39 · 0.39 | 0.36 · 0.38 | 0.37 · 0.38 |
| ClickBench | SLIDING | 200 | 0.11 · 0.07 | 0.11 · 0.07 | 0.11 · 0.07 | 0.11 · 0.08 | 0.31 · 0.53 | 0.19 · 0.12 | 0.16 · 0.10 | 0.11 · 0.07 | 0.12 · 0.07 |
| ClickBench | FULL | 1 | 0.39 · 0.41 | – | – | 0.45 · 0.48 | – | 0.43 · 0.43 | 0.48 · 0.48 | – | 0.42 · 0.43 |
| ClickBench | FULL | 200 | 0.27 · 0.28 | – | – | 0.37 · 0.63 | – | 0.37 · 0.37 | 0.39 · 0.46 | – | 0.34 · 0.36 |
| ClickBench | INCREMENTAL | 1 | 0.34 · 0.37 | – | – | 0.37 · 0.40 | – | 0.40 · 0.40 | 0.38 · 0.39 | – | 0.38 · 0.39 |
| ClickBench | INCREMENTAL | 200 | 0.11 · 0.07 | – | – | 0.11 · 0.08 | – | 0.19 · 0.12 | 0.16 · 0.10 | – | 0.12 · 0.07 |
| ClickBench | DIFFERENTIAL | 1 | 0.37 · 0.39 | – | – | 0.39 · 0.44 | – | 0.40 · 0.41 | 0.41 · 0.42 | – | 0.39 · 0.41 |
| ClickBench | DIFFERENTIAL | 200 | 0.22 · 0.24 | – | – | 0.25 · 0.42 | – | 0.29 · 0.31 | 0.27 · 0.33 | – | 0.25 · 0.30 |
| JSONBench | SLIDING | 1 | 0.19 · 0.23 | 0.20 · 0.24 | 0.19 · 0.22 | 0.28 · 0.37 | 0.44 · 0.48 | 0.34 · 0.34 | 0.28 · 0.26 | 0.26 · 0.28 | 0.33 · 0.33 |
| JSONBench | SLIDING | 200 | 0.15 · 0.11 | 0.15 · 0.11 | 0.15 · 0.11 | 0.16 · 0.19 | 0.23 · 0.60 | 0.23 · 0.21 | 0.18 · 0.13 | 0.15 · 0.11 | 0.19 · 0.17 |
| JSONBench | SLIDING | 5,000 | 0.20 · 0.26 | – | – | 0.31 · 0.75 | – | 0.56 · 0.58 | 0.40 · 0.39 | – | 0.34 · 0.68 |
| JSONBench | FULL | 1 | 0.33 · 0.38 | – | – | 0.46 · 0.67 | – | 0.43 · 0.45 | 0.55 · 0.65 | – | 0.43 · 0.45 |
| JSONBench | FULL | 200 | 0.34 · 0.39 | – | – | 0.57 · 1.28 | – | 0.48 · 0.54 | 0.56 · 0.83 | – | 0.47 · 0.54 |
| JSONBench | INCREMENTAL | 1 | 0.19 · 0.23 | – | – | 0.31 · 0.41 | – | 0.37 · 0.40 | 0.32 · 0.34 | – | 0.36 · 0.40 |
| JSONBench | INCREMENTAL | 200 | 0.15 · 0.11 | – | – | 0.16 · 0.21 | – | 0.23 · 0.22 | 0.18 · 0.14 | – | 0.20 · 0.17 |
| JSONBench | DIFFERENTIAL | 1 | 0.27 · 0.35 | – | – | 0.35 · 0.55 | – | 0.37 · 0.43 | 0.39 · 0.47 | – | 0.36 · 0.42 |
| JSONBench | DIFFERENTIAL | 200 | 0.30 · 0.38 | – | – | 0.36 · 0.87 | – | 0.37 · 0.50 | 0.36 · 0.57 | – | 0.35 · 0.50 |

- **Each of the 266 cases needs fewer instructions than main,** 0.10 to 0.61 of them for the change and its commit together. With one record the change is the first one of its page in the transaction, so the copy of the page that the transaction works on is part of it.
- **One step is above main:** with `FULL` and many records that get a value of another type, the commit alone takes 1.37 (contracts), 1.18 (events), 1.30 (orders), 1.28 (JSONBench) with 200 records and 1.20 (events), 1.26 (orders) with 5,000 of main. Main does most of this work in the change before it, which takes 0.15 to 0.26 with rows, so that the whole case is at 0.46 to 0.57.
- **The first read after the commit,** of all fields of one changed record with a new reader, takes 0.54 of main in sum and 0.88 in the median. 43 of the 266 counts are above main, up to 1.44.
  Three were repeated. Two of them, contracts with 200 records and the sliding snapshot, are a little above main: an inserted record by 0.5 to 15 % in seven pairs of runs, the middle one 4.6 %, and a changed number by -0.3 to 29 %, the middle one 3.2 %; the 29 % was the first read of its process. The code of SirixDB itself takes half of main there (12,800 and 25,600 instructions of 225,000 and 215,000).
  What is added is the JVM: a compiled method that runs for the first time since the last collection is checked once (9 methods, and 5 on main), and a call that runs for the first time is linked once, for about 16,000 instructions. Both are paid once and not for each read.
  The highest one, orders with `FULL` and 5,000 records of another type, had 1.16 when it was repeated, for the same reason: 22,600 instructions of SirixDB and 32,600 on main, 157,800 and 97,900 of the JVM, with 15 and 7 methods checked.
- **After warming up none of the worst five is above main.** `RowUpdateCounts READS` counts the same read after each of many commits to one store, without a collection in between, so that each method has been checked and each call linked. The values are the middle of the later half of
  the commits, on the joined state `97aaf66fd`:

  | Case | Commits | Ratio of the first count | Main, warm | Rows, warm | Ratio |
  |---|---:|---:|---:|---:|---:|
  | orders, `FULL`, 5,000 records of another type | 8 | 1.44 | 165,636 | 154,812 | 0.93 |
  | contracts, sliding, 200 numbers | 12 | 1.29 | 285,696 | 253,517 | 0.89 |
  | contracts, `INCREMENTAL`, 200 numbers | 12 | 1.29 | 288,740 | 250,944 | 0.87 |
  | contracts, sliding, 5,000 records inserted | 24 | 1.29 | 233,618 | 230,096 | 0.98 |
  | orders, sliding, one number | 60 | 1.28 | 111,104 | 97,029 | 0.87 |

  So the excess is the first run of methods in the JVM. No cause in the code of SirixDB was found, and nothing was changed for it. The first count of these runs, after one commit only, is 0.66 to 1.31 of main; single counts of both arms still jump by up to a factor of four when the JVM does something
  else in between, hence the middle.

**One case is above main, in a store smaller than these:** all 600 records of a store get another field name in one commit, `FULL`. Four such commits store 94,240 bytes and main 94,152 (+88, 0.09 %). It is the page that holds the new shape, paid once for a name that no record had. FMT-280 names this
price and bounds it by 96 bytes for a commit.

**200 commits in a row,** each of one record, always the same one (*one*) or each time another one of the same page (*page*). Bytes are those of all 200 commits:

| Data | Versioning | Data pages, one | All pages, one | Data pages, page | All pages, page | Written whole | Fragments a reader joins |
|---|---|---:|---:|---:|---:|---:|---:|
| contracts | FULL | 1,009,712 → 920,592 | 1,484,712 → 1,189,344 | 1,097,984 → 1,086,688 | 1,665,240 → 1,441,640 | every commit | 1 |
| contracts | INCREMENTAL | 530,528 → 464,032 | 1,016,056 → 742,208 | 574,520 → 546,928 | 1,105,016 → 867,776 | every second commit | 3 |
| contracts | DIFFERENTIAL | 378,680 → 316,240 | 853,904 → 589,464 | 409,904 → 372,320 | 916,208 → 674,320 | every third commit | 2 |
| contracts | SLIDING | 373,952 → 313,816 | 856,512 → 591,904 | 450,696 → 370,424 | 960,640 → 686,256 | every third commit | 3 |
| orders | FULL | 1,396,080 → 685,384 | 2,213,480 → 1,165,152 | 1,491,552 → 823,688 | 2,462,440 → 1,363,344 | every commit | 1 |
| orders | INCREMENTAL | 721,736 → 348,112 | 1,546,480 → 834,128 | 769,712 → 417,008 | 1,670,328 → 932,872 | every second commit | 3 |
| orders | DIFFERENTIAL | 508,128 → 238,120 | 1,324,680 → 720,880 | 542,312 → 284,616 | 1,410,896 → 787,568 | every third commit | 2 |
| orders | SLIDING | 501,424 → 236,872 | 1,323,200 → 722,848 | 564,512 → 279,864 | 1,422,424 → 791,200 | every third commit | 3 |
| events | FULL | 421,704 → 167,488 | 1,072,712 → 543,064 | 495,368 → 350,400 | 1,232,808 → 798,880 | every commit | 1 |
| events | INCREMENTAL | 239,608 → 91,792 | 897,960 → 475,256 | 276,184 → 182,160 | 976,680 → 601,912 | every second commit | 3 |
| events | DIFFERENTIAL | 181,712 → 63,936 | 831,872 → 444,144 | 207,624 → 125,480 | 887,064 → 530,296 | every third commit | 2 |
| events | SLIDING | 179,896 → 65,288 | 835,280 → 448,712 | 233,160 → 124,944 | 917,384 → 539,016 | every third commit | 3 |
| JSONBench | FULL | 3,058,072 → 1,872,000 | 3,875,584 → 2,360,080 | 3,114,472 → 2,002,552 | 4,070,912 → 2,545,560 | every commit | 1 |
| JSONBench | INCREMENTAL | 1,545,240 → 936,072 | 2,370,096 → 1,422,800 | 1,573,504 → 1,000,656 | 2,467,112 → 1,516,240 | every second commit | 3 |
| JSONBench | DIFFERENTIAL | 1,065,960 → 636,016 | 1,882,624 → 1,119,056 | 1,086,560 → 680,040 | 1,950,736 → 1,183,584 | every third commit | 2 |
| JSONBench | SLIDING | 1,050,952 → 629,040 | 1,872,840 → 1,115,288 | 1,107,000 → 668,560 | 1,964,304 → 1,179,336 | every third commit | 3 |
| ClickBench | FULL | 864,104 → 574,984 | 4,753,824 → 3,034,816 | 869,224 → 613,360 | 4,784,000 → 3,089,256 | every commit | 1 |
| ClickBench | INCREMENTAL | 459,816 → 293,760 | 4,360,064 → 2,750,912 | 462,376 → 312,888 | 4,374,920 → 2,778,392 | every second commit | 3 |
| ClickBench | DIFFERENTIAL | 331,712 → 201,520 | 4,221,680 → 2,649,232 | 336,408 → 215,752 | 4,235,848 → 2,669,600 | every third commit | 2 |
| ClickBench | SLIDING | 327,712 → 200,832 | 4,225,040 → 2,653,528 | 351,048 → 213,784 | 4,259,008 → 2,672,992 | every third commit | 3 |

The chains are the same as on main in all 40 series: the same commits write the page whole, and a reader joins the same number of fragments. The first cold read after a series reads one page fewer than main and allocates 0.19 to 0.91 of it.

**How the page grows.** A change of one number stores a fragment of 56 to 88 bytes, 304 to 312 on main. A record whose field was changed in another revision than its neighbours has two rows, so a page of rows gets larger until every record was changed once, and then
stays. With a different record each time the whole page of contracts goes from 4,632 to 5,768 bytes (main 5,040 to 5,768), and that of JSONBench from 9,400 to 10,168 (main 15,320 to 15,600). It cannot go on without end: a page that would be larger than its slotted form is stored in that one
([FMT-265](../spec/FMT-disk-format.md#fmt-265--choice-of-the-form-and-limits)). A single commit stored at most 24 bytes more for the page itself than main (contracts, `INCREMENTAL`), and about 1,000 fewer for the pages above it.

### Order and equal bytes

Encoders on several threads give a new shape its number in the order in which they come to it. The same input can therefore
give other shape numbers, and near the limit other forms. The bytes were not the same before either: each page has a random salt, and
which codec the slotted form tries first depends on the pages that the same thread wrote before. FMT-267 says so. The records
are the same always. A writer on one thread gives the same shape numbers each time.

### Why no tenth has to be saved

Until 31 December a page had to become a tenth smaller. Two loads paid for that rule and got nothing:

- **Generated contracts.** Rows make these pages 10.7 % smaller, so each lies at the limit. To know on which side, the writer made nearly every page in both forms: 134 of
  156 pages in a load of 20,000 objects. An earlier version of this document said that shapes and columns save nothing there because all texts differ. That was wrong. The choice itself was
  the cost.
- **Objects with fields of their own.** The row form was made in full, its shapes did not pay, and the slotted form was made after it: 15 % more than on main. No count had such data before.

The rule is now (FMT-265): rows if the page and its new shapes take no more than the slotted form. The slotted form counts for at least what is known before its
body is made, and a quarter of a byte for each record. The body is about half of the work, so a page that is smaller than that needs one form only. And the row form
stops after 64 of the 1,024 records if none of the rows there has a known shape, and after 256 if fewer than one in eight has one. Both follow from the records and the shapes that were met before, never from time.

Instructions of a load for each page of 1,024 nodes, millions. With the first compiler all threads are counted, with the top compiler only what Java does, for its own work would hide the
rest. Bytes for each page are those of the file:

| Data | First compiler: main | now | | Top compiler: main | now | | Bytes a page: main | with the tenth | now |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Supply History 1 | 58.99 | 51.40 | -12.9 % | 14.06 | 12.48 | -11.2 % | 2,208.6 | 903.9 | 903.9 |
| generated contracts | 61.00 | 59.05 | **-3.2 %** (+6.8 %) | 14.90 | 14.01 | **-6.0 %** (+12 %) | 5,164.1 | 4,697.5 | 4,631.0 |
| ClickBench | 67.24 | 67.10 | -0.2 % | 15.70 | 15.01 | -4.4 % | 4,399.1 | 3,010.5 | 2,992.0 |
| JSONBench | 63.19 | 60.08 | -4.9 % | 16.71 | 15.94 | -4.6 % | 15,544.1 | 8,932.5 | 8,932.5 |
| GitHub events | 72.25 | 72.92 | +0.9 % | 18.69 | 18.91 | +1.2 % | 19,964.5 | 19,950.9 | 19,950.9 |
| hexadecimal texts | 67.60 | 63.56 | -6.0 % | - | - | | 24,714.2 | 15,182.8 | 15,182.8 |
| UUIDs | 69.19 | 69.39 | +0.3 % | - | - | | 20,611.8 | 12,790.2 | 12,790.2 |
| long texts of words | 76.16 | 73.85 | -3.0 % | 18.32 | 18.23 | -0.5 % | 69,619.5 | 69,613.6 | 67,809.9 |
| lines of a log | 71.27 | 71.11 | -0.2 % | - | - | | 9,146.5 | 9,140.3 | 9,140.3 |
| short values | 63.95 | 55.93 | -12.5 % | 15.50 | 14.29 | -7.8 % | 7,016.1 | 5,045.2 | 5,045.2 |
| fields of their own | 66.08 | 64.03 | **-3.1 %** (+15 %) | 16.83 | 17.01 | **+1.1 %** (+10 %) | 21,978.7 | 21,974.3 | 21,974.3 |

In brackets: with the tenth. Loads of 100 to 1,500 objects a commit, so that the counts end; ClickBench with the top compiler has 1,500 rows and GitHub 600 events. No store has grown. Of the
generated pages 1 of 157 is made in both forms now, of ClickBench 39 of 415 (83 before). The page that is left twice comes first after a start, when no page has shown what fits.

What is above main: GitHub events 1.2 % and fields of their own 1.1 %, 2.0 % in a second set of such records. There the writer looks at the first 256 records of a page, or makes the first page of the load twice, and then stores the slotted form. In a load of 120 GitHub
events, seven pages, two of them are made twice, and that is 5 % with the top compiler (21.98 and 20.91) and 0.9 % with the first; it does not come back in the pages after them.

Where the instructions of the generated contracts went with the tenth, thousands for each page:

| Step | First compiler | Top compiler |
|---|---:|---:|
| Taking the records apart | 4,541 | 1,832 |
| Rows and shapes | 255 | 102 |
| Columns, dictionaries, times | 579 | 111 |
| Choosing the form | 776 | 433 |
| The rest of the row form | 339 | 19 |

The slotted form of the same page came on top of all of them. Dictionaries and shapes were the small part.

**Fields of their own, looked at again on 1 January.** With 150 loads before the count, all in the top compiler, a page takes 15.94 million instructions on main (`aa29328a9`), 16.64 with a look at 256 records (+4.4 %) and 16.22 with a look at
64 first (+1.8 %). The first compiler has 62.21, 61.40 and 60.64. What is left is the look itself: whether a record shares its shape with another one can only be known from its fields, and main never asks.

The price of the choice, for the maintainer to confirm:

| Choice | Other choice and its price |
|---|---|
| No tenth has to be saved | With the tenth, pages keep the slotted form that all changes in memory have, where rows save 0 to 10 %: ClickBench 0.6 %, generated contracts 1.4 % and long texts 2.6 % larger, and pages near the limit are made twice |
| The body counts for a quarter of a byte for each record | Without it the generated pages miss by 71 bytes and are made twice. A page can become up to 256 bytes larger than its slotted form if that body is smaller; no page of the eleven data sets has one (least 0.42) |
| Eight rows and one in eight, asked after 64 and after 256 records | A lower share makes fewer pages of rows look twice; a higher one declines pages that could pay later. No page of the real data sets is declined by it |

### FSST and rows

A page has texts with a symbol table or it has rows. The writer takes rows when they are no larger than **the slotted form with its
compressed texts**. Data files in MB, the same load four times, measured while a tenth had to be saved:

| Data | Slotted, plain | Rows allowed, plain | Slotted, FSST | Rows allowed, FSST |
|---|---:|---:|---:|---:|
| SH1, 234,884 contract records as objects | 6.90 | **2.49** | 6.90 | **2.49** |
| ClickBench, 200,000 rows | 90.60 | **62.69** | 85.68 | **62.79** |
| JSONBench, 1,000,000 posts | 245.85 | 245.82 | **227.84** | **227.84** |
| GitHub, 30,000 events | **37.93** | **37.93** | 38.51 | 38.51 |

The other order, FSST where the resource asks for it and rows only without, would keep ClickBench at the third column: a third
more than now. Where texts are nearly everything FSST wins by itself, and the rule sees it. The price of
asking rows first: symbol tables are built for pages that then do not use them, and a row page has its texts plain until a
second layer exists.

### Choices of the writer

| Choice | Other choice and its price |
|---|---|
| A guess per size of page says which form is made first | Always the slotted form first: each row page is encoded twice. Always rows first: each page that stays slotted pays for a row form |
| A lower bound from numbers that the regions have | An exact size without encoding needs the rows and shapes, and finding these is most of the work. The bound leaves 11 % of the JSONBench pages open. With the exact number of shapes, starts and links added it would still leave 6 % |
| Rows are compared with the slotted form as it would be stored | With a fixed state of the codec choice the answer would not depend on the pages before, but it would compare with bytes that are never written |
| Numbers of a global dictionary are given out before the page is asked | Asking first saves the numbers of texts that only row pages have. They cost a dictionary entry each, once, and only in a resource with a projection index. The other order needs the whole slotted form twice |
| The page that a commit leaves in memory is slotted | Handing over the rows saves memory, but the next change of the page would copy them back |
| A changed page is asked like a new one | Remembering that it was a row page would save the guess, but a fragment of three records is another page |
| Spilled pages have shape numbers of their own, exchanged at the commit | Adding shapes when a page is spilled leaves shapes for ever that no page has, and gives other bytes. Spilling every page slotted and asking at the commit reads and encodes each row page a second time |
| No setting | A switch would be a second format in practice |

### Packed text columns

A text column whose texts are whole numbers, or decimals, has their numbers (bit 1 of its descriptor); one whose texts have one length and few
letters has the letters in 1 to 6 bits each (bit 6). FMT-278 gives the layout and the choice: the fewest bits, for each column of each page.
The measurement that led to these forms, with the ones that were not built, is `ENCODING_GAP.md` on the branch `claude/sirixdb-encoding-measurement-7iynk3`.

- **Encoder.** `PackedColumnEncoder.choose` is asked by `RowColumnEncoder` for every column of texts and answers in bits. `RowSizeBound` asks the same method, so
  the bound follows the forms by itself.
- **Reader.** The texts of class 3 are packed on disk only. Each different text of a packed column is written behind the body with the places of the values, all of a column at one distance, and
  a read copies from there. The body stays as it was stored. Decimals (class 9) stay packed and are decoded in place, which is cheaper than what main does.
- **Two longs of a value record** say how to read a packed column; `PackedTexts` has their bits. Bit 63 of the second one says that the column is packed. **Whoever reads these longs directly
  has to ask that bit first.**
- **`PackedLane`** is the view for scans, reused from column to column: `find` codes a constant once and says whether to compare codes or bytes, `selectText` does both,
  `textOfRow` gives place and length without decoding, `numbers` and `decimals` give numbers without a text in between. Nothing uses it at the moment: the
  scans read packed columns through `RowLanes`, which compares codes where there is a dictionary and the written texts elsewhere. It stays for a scan that wants numbers from a text
  column without a text, and goes if the scans are finished without that.
- **Tests of the scans on packed columns.** `RowLanesConformanceTest.aFieldOfAPageWithPackedColumns` reads 1,000 random pages with every packed form through `RowLanes`, alone and merged with others, against the model.
  The pages of its other tests have hardly any packed column.

**For whoever puts the row form together.** The writer's branch has the repair of `RowRecords.readNumber` since `3cb4327c`. Every state before it stores a decimal, a float or a whole number of more than
64 bits with foreign bytes when its page has a symbol table of FSST, and such a page cannot be read afterwards
([post-mortem](postmortems/row-page-number-among-compressed-texts.md)).

**The scans know packed columns** since the merge at `f0b0736f4`: [what it did](#the-scans-on-packed-columns).

**What the merges with the reader did.** The writer's branch and this one merged the same states apart from each other, `3cb4327c` and `9abf1923`. The result is the writer's version of the page and the cursor, with one
difference: `RowRecord.findText` looks at the second long of a value first, and texts that the page has written out for each row need no more. Without that a text of 59 letters takes 1,085 instructions one record after the
other, above the 1,082 of main. A version that kept the place from row to row took 35 less in order; it made plain texts dearer by 41 to 43 and is not used. `RowFormDiagnostics` counts the loads of packed columns like all others.

**The frozen corpus** has the packed columns since the merge of the writer's head `2c854b21`: `json-packed-texts` holds numbers, letters and decimals, each with and without a
dictionary, and a divisor (`row-text:*` in the [inventory](../spec/FMT-corpus-inventory.md)). The scanner reads the descriptors of the bytes and not the names of constants, so the bits are called
`TEXT_NUMBERS`, `TEXT_LETTERS` and `TEXT_PACKED_DICTIONARY` as their neighbours are.

| Choice | Other choice and its price |
|---|---|
| Texts are written out when the first value of the page, or of the column for a scan, is asked for | Decoding at each read: the best kernel without vectors takes about 37 instructions for eight letters, main copies them with one or two. The page would be smaller in memory and every read of such a text dearer than on main |
| Decimals stay packed on a held page | Writing them out too: as long in memory as today, and a read would not get cheaper |
| A constant part in the middle of the texts | Leaving it out: `subject/uri` of JSONBench is then 16.7 and not about 9 MB. It costs nothing at reading |
| Letters only for texts of one length, 8 to 128 | Several lengths need an offset for each text or a length in front of it. Not measured further |
| A scan compares a constant in a column of letters as bytes | Coding the constant: it saves nothing, because the texts are written out and at one distance |
| A held page is read through a view with the scope that all frames share | Reading the frame itself: its scope is an object of its own, and a read of another page misses one line more. The view is 40 bytes for each opened page |

*Whole reads on a held page*, instructions / lines missed in the first cache, both sides with the same harness of about 400 instructions; main at `b04b5164`, the build at `ef473eb8`:

| Text | One record after the other, main | now | Random order, main | now |
|---|---|---|---|---|
| 8 letters | 1,042 / 4.09 | 849 / 2.07 | 2,038 / 16.42 | 1,497 / 12.97 |
| 24 letters | 1,056 / 4.60 | 956 / 2.53 | 2,052 / 16.81 | 1,604 / 13.84 |
| 59 letters | 1,082 / 5.76 | 909 / 3.69 | 2,078 / 17.85 | 1,557 / 14.84 |
| 128 letters | 1,076 / 7.89 | 890 / 5.78 | 2,072 / 20.39 | 1,538 / 16.59 |
| a whole number | 1,060 / 4.53 | 966 / 2.52 | 2,056 / 16.84 | 1,614 / 13.57 |
| a plain text of 40 to 79 letters | 1,087 / 5.78 | 999 / 3.81 | 2,083 / 17.89 | 1,649 / 15.66 |

Each number is the mean of three runs, with a first cache of 32 kB and 64 ways, so that the addresses of a run count less. Every form takes fewer instructions and fewer lines than main in
both orders: 8 % to 19 % fewer instructions in order and 21 % to 27 % in random order, 2.0 to 3.8 fewer lines. With the first reader of rows the random order was a tie.

At `1356e807` a **plain** text of the last line cost 58 instructions more than on main, one record after the other. The method that finds a text was too large for the compiler to put it where it is
called, it made three loads where [FMT-264](../spec/FMT-disk-format.md) allows one, and a text of 25 to 64 bytes was copied by loads of eight bytes, which is dearer than the copy of the platform. With
these three repaired, and without a look at the kind of the record when it has a text, no read of a text is above main. The table above was made after that, as this one, which has a cache of 32 kB and
64 ways and one kind of read for each move, so that its numbers are smaller:

| Instructions / lines | In order, main | now | Random order, main | now |
|---|---|---|---|---|
| plain text of 40 to 79 letters, bytes | 574 / 5.73 | 547 / 3.78 | 1,464 / 17.97 | 1,097 / 15.24 |
| the same, string | 727 / 7.35 | 707 / 4.14 | 1,619 / 19.86 | 1,267 / 15.57 |
| the same, compared | 619 / 5.74 | 400 / 1.60 | 1,512 / 18.16 | 954 / 12.27 |
| packed text of 59 letters, bytes | 580 / 5.69 | 493 / 3.65 | 1,473 / 18.16 | 1,041 / 14.11 |
| the same, string | 725 / 7.32 | 648 / 4.03 | 1,618 / 19.87 | 1,208 / 14.54 |

The strings and comparisons of the other packed forms were below main before as well.

Nothing in it uses vectors, so a machine without them has the same counts. `GapTextReads` makes these numbers.

*A column by `PackedLane`*, for each row, in columns of nine rows on average, with opening the column (39 instructions of the 45 to 118): length 45 to 49; comparison with a text 84, of a number
118; the number of a text 76; a decimal with its scale 78. Nothing is allocated. `GapLaneReads` makes them.

*A cold opening*, up to the first value and with all fragments, instructions / lines. This is where the texts are written out. The last two columns are
the state with the reader of `de4fd803`, which also checks the links of the first rows at opening, and the one with the scans merged (`ef473eb8`), which reads no more shapes than the page names; *Rows* is the writer's branch with the reader before both:

| Set | Page | Main | Rows | Rows with packed columns | With the scans merged |
|---|---|---|---|---|---|
| JSONBench | load | 4,362,381 / 7,095 | 220,353 / 2,065 | 332,623 / 2,418 | 326,344 / 1,672 |
| JSONBench | merge of three | 4,442,727 / 13,839 | 465,473 / 4,435 | 664,035 / 5,017 | 569,607 / 3,631 |
| JSONBench | small commit | 188,416 / 3,359 | 81,816 / 3,128 | 69,595 / 2,528 | 66,481 / 2,239 |
| ClickBench | load | 4,195,042 / 4,670 | 150,121 / 1,083 | 507,910 / 1,455 | 492,079 / 996 |
| ClickBench | merge of three | 6,235,977 / 12,283 | 368,840 / 2,173 | 1,148,568 / 2,953 | 1,018,119 / 2,204 |
| ClickBench | small commit | 541,242 / 1,647 | 84,382 / 1,492 | 89,308 / 1,280 | 85,671 / 1,163 |

*Encoding a page in a commit*, instructions / lines, without building the page. Allocation is as before (0 of its own). Packed columns at `ef473eb8`:

| Set | Page | Main | Rows | Rows with packed columns |
|---|---|---|---|---|
| JSONBench | load | 6,104,158 / 27,660 | 2,752,416 / 9,916 | 3,104,561 / 9,408 |
| JSONBench | small commit | 235,632 / 3,468 | 88,964 / 1,146 | 105,103 / 1,183 |
| ClickBench | load | 5,590,095 / 13,676 | 2,194,014 / 5,990 | 2,292,076 / 5,964 |
| ClickBench | small commit | 795,974 / 3,483 | 303,827 / 938 | 335,029 / 939 |

The encoder looks at every text of a column, which costs 5 % to 18 % more instructions than plain rows. Of JSONBench the writer made slotted pages before, so its commits get cheaper as well as smaller.

### Shapes that differ only in a value class

Asked for before the format is frozen: numbers only, nothing was built for it. *Pages declined for shapes* would be rows if their
shapes cost nothing. The last columns say how many shapes are left if a number may be whole or a fraction, a time with or without
milliseconds and a value inline or in an overflow page; if in addition `null` fits every value; and if all value classes are one.

| Store (100,000 contracts; 200,000 rows; 1,000,000 posts; 30,000 events) | Document pages | Row pages | Declined for shapes only | Declined for size | Shapes in the table at the end | … numbers and times one | … and `null` fits | … all classes one |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| SH1 | 40,550 | 40,550 | 0 | 0 | 45 | 45 | 45 | 45 |
| ClickBench | 20,706 | 20,536 | 68 | 102 | 167 | 108 | 108 | 108 |
| JSONBench | 15,671 | 22 | 126 | 15,523 | 104 | 104 | 104 | 102 |
| GitHub events | 1,967 | 1 | 0 | 1,966 | 1 | 1 | 1 | 1 |

Shapes of all pages, as if each were stored as rows: SH1 45 · 45 · 45 · 45; ClickBench 173 · 109 · 109 · 109; JSONBench 2,646 · 2,550 ·
2,550 · 2,462, of which 1,089 stand on one page only; GitHub events 3,626 · 3,473 · 2,715 · 2,706.

A shape with varying types would save 59 shapes of ClickBench and could at most turn its 68 pages of 20,706 into rows. Irregular
data does not get rows by it: GitHub events and JSONBench posts have thousands of shapes because their fields differ, not their types, and
their pages are declined because texts are nearly all of them.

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

Whole stores as the writer leaves them, in bytes, plain texts. A data file grows in steps of up to 8 MiB, so the sum of all files can
flatter or hide a saving. The last columns end at the last byte that is written.

| Data | All files, before | All files, after | Data written, before | Data written, after | |
|---|---:|---:|---:|---:|---:|
| SH1, 100,000 contracts, six resources | 255,984,730 | 149,832,795 | 243,237,762 | **144,377,724** | −41 % |
| ClickBench, the first 200,000 rows | 92,734,364 | 59,179,932 | 85,999,684 | **58,966,543** | −31 % |
| JSONBench, one million posts | 252,117,914 | 252,117,915 | 246,778,182 | 246,752,505 | 0 |

**Path summaries.** An import with asynchronous flushes stores records of the path summary again at each flush, each on an overflow page of its own
(another session repairs that on main). **The share of these pages in the stores above is 0**: plain transactions loaded them, which write each
page once, and no page of a path summary names an overflow page there. All overflow pages together are 0.09 MB of the ClickBench store and
0.10 MB of the JSONBench store, all of document pages, and 39.9 MB of SH1, of which 28.2 MB are projections and the rest belongs to indexes. They are the
same before and after. The writer of rows makes no overflow page and stores none twice.

What rows and FSST do together: [FSST and rows](#fsst-and-rows). ClickBench is larger there before and after, because it is
another loader.

**With packed columns.** Used bytes of the data file by the real writers. GSOD has a value index and a column, the others have none. The stores of this table are not those above.

| Data | Main | Rows | Rows with packed columns | Against main |
|---|---:|---:|---:|---:|
| GSOD (decimals), 90,000 rows | 27,782,043 | 13,848,531 | **9,424,555** | −66 % |
| ClickBench, 100,000 rows | 91,868,387 | 63,048,698 | **59,072,474** | −36 % |
| JSONBench, 500,000 posts | 203,770,147 | 195,033,674 | **116,423,746** | −43 % |
| GitHub, 60,000 events | 167,886,083 | 162,912,603 | **162,906,315** | −3 % |
| ClickBench, 10,000 rows and 400 small commits | 35,711,907 | 26,707,107 | **26,154,251** | −27 % |
| JSONBench, 10,000 posts and 400 small commits | 22,737,443 | 18,852,026 | **13,209,096** | −42 % |
| GitHub, 10,000 events and 400 small commits | 56,403,163 | 52,133,308 | **52,081,996** | −8 % |

The pages of JSONBench become rows with packed columns, and stay slotted without them. Those of GitHub stay slotted in both.
The stores are those of `ef473eb8`, whose encoder chooses a dictionary of plain texts by its bits too; that made them up to 0.06 % smaller.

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
| the same with every packed form | 0 | `PackedColumnAllocationBudgetTest` |
| read or compare every text of a page with every packed form, into the array of the caller | 0 | `PackedColumnAllocationBudgetTest` |
| read one text of it as a new array | that array | `PackedColumnAllocationBudgetTest` |
| open a page and write out its texts, 505 or 16 | the same | `PackedColumnAllocationBudgetTest` |
| lengths, a comparison and the numbers of a packed column by `PackedLane` | 0 | counted, `GapLaneReads` |
| open a page and give back its 1,024 records | 0 | `RowPageAllocationBudgetTest` |
| commit without a new shape: page writes, bytes, page reads | none more | `ShapeTableUnusedWorkBudgetTest` |

The writer, bytes for each page that a commit encodes. The choice itself allocates only where a page names
overflow pages: iterators over the references, and a bitmap where both forms are made. `RowFormChoiceAllocationBudgetTest` holds each line
to these bytes, below the top tier of the compiler:

| Page | Before | Now |
|---|---:|---:|
| the least size of the rows is enough: stays slotted | 51,768 | 51,768 |
| near the limit, encoded in both forms: stays slotted | 20,280 | 20,280 |
| becomes a row page | 8,760 | 6,320 |
| the first, with three overflow pages | 52,176 | 52,288 |
| the second, with three overflow pages | 22,232 | 22,544 |

A resource session takes 24 bytes more, once when it is opened. The first shape that a process adds to a
table takes room for 512 records, 18 kB, and the table doubles from there.

Reading, after the first use of a thread:

| Operation | Slotted, today | Slotted, now | Rows, before | Rows, now | Test |
|---|---:|---:|---:|---:|---|
| cursor that stays on its page: move, links, name, path, revisions | 0 | 0 | 0 | 0 | `RowReadAllocationBudgetTest` |
| the same, and a text of the record | 100.8 | 100.8 | 81.6 | 56.1 | counted |
| the same, and a time as text | 115.2 | 115.2 | 96.0 | 64.1 | counted |
| the same, and a number as an object | 28.9 | 28.9 | 7.3 | 8.3 | counted |
| a copy of a record (`getRecord`) on a held page, one field read | 167.0 | 143.0 | 176.3 | **143.0** | `RowReadAllocationBudgetTest` |
| the same, and the copy is kept | 184.1 | 160.1 | 176.3 | **152.3** | `RowReadAllocationBudgetTest` |
| the same, a text is read | 232.1 | 208.1 | | **184.1** | `RowReadAllocationBudgetTest` |
| the same, a number is read | 200.3 | 176.3 | | **152.3** | `RowReadAllocationBudgetTest` |
| cursor that goes to another page that is in the cache | 180.5 | 180.5 | 141.3 | 141.3 | counted |
| a copy of a record on another page, one field read | 230.8 | 167.6 | | **167.6** | `RowReadAllocationBudgetTest` |
| the same, and the copy is kept | 248.1 | 184.9 | | **177.4** | `RowReadAllocationBudgetTest` |
| open a page with 4 to 512 records, or with 1,024 | | | 784, 936 | 840, 992 | `RowReadAllocationBudgetTest` |
| open a page of the store, with all that a transaction adds | 4,458.2 | 4,461.1 | 2,159.3 | 2,131.5 | counted |

By kind, a copy of which one field is read takes 128 bytes (boolean, null) to 176 (object) on a held page and 24 more on another one. The test holds each
copy of a row to the bytes of the same copy of a slot, and to 231 bytes, the average of today.

*Counted* is exact: the program below with the interpreter, which removes no allocation. The averages are over the kinds of records of
the store. The 3 bytes in the last line belong to a transaction and not to a page.
A number took 7.3 bytes before, because its view still had it when the same record was read twice in a row; now it is made again.

## Counts

`RowReadCounts` in the tests runs one operation on 2,048 records again and again under `callgrind`, on a store of about
40 pages in the cache, with three fragments for a page. `RowAxisCounts` goes along whole axes. Both count instructions of compiled code, one process
for each column. `RowValueCounts` has every way to read each kind of value, `RowRevisionCounts` the axes from revision to revision, and `RowUpdateCounts` every kind of change; their numbers, and main against the head of this branch, stand in
[ROW_FORM_COUNTS.md](ROW_FORM_COUNTS.md#reads-and-axes). The tables here are older. *Today* in them is `143e8279e`, the integration branch without any code of the row form. In each table a cell has three numbers: today with slotted pages ·
**rows now** · slotted pages now. Nothing here is a time.

**Every read of rows is below today:** 28 operations in three orders of keys with four versioning types, 336 numbers, and 108 along axes. The smallest
gain of a single read is 6.8 %, a move to an object on a held page with `FULL`.

### On a page that the cursor holds

64 keys of one page, at random:

| Operation | `SLIDING_SNAPSHOT` | `INCREMENTAL` | `DIFFERENTIAL` | `FULL` |
|---|---:|---:|---:|---:|
| move to any record | 333 · **181** · 328 | 332 · **180** · 329 | 333 · **179** · 328 | 339 · **188** · 329 |
| to a field with a boolean | 245 · **173** · 240 | 244 · **173** · 240 | 245 · **172** · 240 | 245 · **179** · 239 |
| to a text in an array | 276 · **171** · 272 | 275 · **173** · 272 | 277 · **170** · 272 | 276 · **178** · 271 |
| to a boolean in an array | 246 · **172** · 240 | 244 · **172** · 239 | 245 · **170** · 240 | 245 · **178** · 239 |
| to a field with an array | 245 · **173** · 240 | 245 · **173** · 241 | 246 · **171** · 241 | 246 · **178** · 239 |
| to a field with an object | 236 · **165** · 231 | 236 · **165** · 231 | 237 · **163** · 232 | 237 · **169** · 232 |
| to a field with null | 245 · **174** · 240 | 244 · **173** · 239 | 245 · **171** · 240 | 245 · **178** · 239 |
| to a number in an array | 246 · **173** · 240 | 245 · **173** · 239 | 246 · **170** · 240 | 246 · **179** · 240 |
| to null in an array | 244 · **174** · 239 | 244 · **172** · 239 | 245 · **172** · 239 | 245 · **178** · 239 |
| to an object | 190 · **173** · 186 | 190 · **173** · 185 | 191 · **172** · 187 | 192 · **179** · 186 |
| to a field with a text | 407 · **176** · 406 | 406 · **176** · 406 | 408 · **174** · 405 | 409 · **183** · 405 |
| to a field with a number | 367 · **176** · 364 | 366 · **176** · 364 | 367 · **177** · 364 | 367 · **182** · 364 |
| move, then links, count of children, revisions | 1,167 · **548** · 1,162 | 1,165 · **549** · 1,162 | 1,167 · **741** · 1,163 | 1,167 · **743** · 1,162 |
| move, then the name | 604 · **232** · 587 | 603 · **233** · 586 | 604 · **231** · 586 | 605 · **238** · 586 |
| a text | 749 · **641** · 727 | 748 · **642** · 727 | 749 · **644** · 727 | 750 · **681** · 731 |
| a time as text | 765 · **654** · 743 | 764 · **653** · 743 | 765 · **655** · 744 | 766 · **651** · 743 |
| a number | 551 · **311** · 524 | 545 · **312** · 523 | 546 · **310** · 523 | 486 · **317** · 524 |
| an object and all its fields | 4,063 · **1,693** · 4,023 | 4,063 · **1,694** · 4,024 | 4,062 · **1,710** · 4,024 | 4,066 · **1,716** · 4,024 |
| a copy of a record, its parent read | 615 · **415** · 479 | 615 · **416** · 479 | 616 · **415** · 478 | 616 · **419** · 479 |
| a copy, its previous revision read | 654 · **444** · 515 | 652 · **445** · 515 | 653 · **495** · 515 | 654 · **499** · 516 |
| a copy, its last changed revision read | 653 · **446** · 515 | 652 · **447** · 515 | 653 · **494** · 516 | 654 · **500** · 516 |
| a copy, its name read | 697 · **391** · 573 | 695 · **392** · 573 | 697 · **391** · 574 | 698 · **397** · 574 |
| a copy, its links to children and counts read | 576 · **394** · 431 | 573 · **394** · 431 | 574 · **394** · 431 | 575 · **401** · 432 |
| a copy, a boolean read | 563 · **497** · 419 | 561 · **496** · 419 | 563 · **496** · 419 | 563 · **497** · 421 |
| a copy, a number read | 782 · **523** · 655 | 781 · **523** · 655 | 782 · **523** · 656 | 727 · **529** · 655 |
| a copy, a text read | 843 · **733** · 719 | 842 · **734** · 719 | 842 · **732** · 720 | 813 · **735** · 721 |
| a copy, a time read as text | 849 · **722** · 724 | 846 · **722** · 725 | 847 · **721** · 725 | 818 · **723** · 725 |
| a copy that is kept | 1,095 · **850** · 959 | 1,095 · **837** · 961 | 1,096 · **973** · 959 | 1,086 · **984** · 960 |

The whole page in order:

| Operation | `SLIDING_SNAPSHOT` | `INCREMENTAL` | `DIFFERENTIAL` | `FULL` |
|---|---:|---:|---:|---:|
| move to any record | 334 · **112** · 327 | 334 · **111** · 329 | 333 · **113** · 328 | 336 · **112** · 329 |
| to a field with a boolean | 297 · **150** · 289 | 296 · **151** · 290 | 295 · **153** · 290 | 296 · **151** · 288 |
| to a text in an array | 336 · **151** · 328 | 336 · **151** · 330 | 335 · **151** · 331 | 336 · **151** · 328 |
| to a boolean in an array | 298 · **150** · 288 | 296 · **151** · 290 | 295 · **151** · 290 | 295 · **151** · 288 |
| to a field with an array | 299 · **150** · 289 | 297 · **152** · 290 | 296 · **152** · 291 | 297 · **150** · 290 |
| to a field with an object | 298 · **150** · 289 | 297 · **151** · 290 | 297 · **151** · 291 | 298 · **150** · 289 |
| to a field with null | 297 · **150** · 288 | 296 · **151** · 290 | 295 · **152** · 289 | 295 · **151** · 289 |
| to a number in an array | 298 · **150** · 289 | 297 · **151** · 290 | 296 · **151** · 290 | 298 · **151** · 289 |
| to null in an array | 297 · **149** · 288 | 296 · **150** · 290 | 295 · **151** · 290 | 295 · **149** · 288 |
| to an object | 229 · **150** · 221 | 228 · **150** · 223 | 227 · **150** · 223 | 227 · **149** · 221 |
| to a field with a text | 449 · **129** · 447 | 449 · **128** · 449 | 447 · **130** · 448 | 449 · **129** · 446 |
| to a field with a number | 405 · **129** · 400 | 404 · **130** · 401 | 404 · **130** · 401 | 403 · **128** · 400 |
| move, then links, count of children, revisions | 1,166 · **489** · 1,170 | 1,168 · **489** · 1,162 | 1,164 · **501** · 1,161 | 1,165 · **499** · 1,161 |
| move, then the name | 687 · **211** · 666 | 685 · **210** · 667 | 684 · **212** · 668 | 685 · **210** · 666 |
| a text | 871 · **621** · 847 | 870 · **621** · 849 | 870 · **620** · 848 | 870 · **655** · 856 |
| a time as text | 887 · **631** · 864 | 886 · **632** · 865 | 886 · **635** · 865 | 886 · **624** · 864 |
| a number | 528 · **269** · 567 | 588 · **269** · 569 | 587 · **270** · 568 | 526 · **269** · 567 |
| an object and all its fields | 4,047 · **1,688** · 4,005 | 4,046 · **1,688** · 4,007 | 4,045 · **1,701** · 4,007 | 4,048 · **1,692** · 4,006 |
| a copy of a record, its parent read | 614 · **350** · 475 | 613 · **351** · 477 | 613 · **349** · 476 | 613 · **368** · 477 |
| a copy, its previous revision read | 651 · **373** · 511 | 650 · **374** · 513 | 650 · **426** · 514 | 655 · **446** · 513 |
| a copy, its last changed revision read | 651 · **375** · 512 | 650 · **376** · 513 | 650 · **426** · 513 | 651 · **447** · 513 |
| a copy, its name read | 703 · **384** · 572 | 698 · **385** · 573 | 696 · **385** · 574 | 697 · **408** · 574 |
| a copy, its links to children and counts read | 574 · **383** · 429 | 574 · **385** · 430 | 573 · **385** · 431 | 574 · **408** · 432 |
| a copy, a boolean read | 562 · **482** · 417 | 562 · **482** · 418 | 561 · **484** · 418 | 562 · **506** · 420 |
| a copy, a number read | 716 · **480** · 644 | 774 · **481** · 647 | 773 · **482** · 647 | 716 · **505** · 648 |
| a copy, a text read | 813 · **723** · 718 | 843 · **723** · 720 | 842 · **724** · 725 | 814 · **745** · 720 |
| a copy, a time read as text | 819 · **709** · 722 | 848 · **709** · 725 | 846 · **711** · 724 | 818 · **733** · 725 |
| a copy that is kept | 1,087 · **769** · 959 | 1,095 · **769** · 960 | 1,094 · **904** · 960 | 1,086 · **927** · 960 |

**Slotted pages now against today.** 331 of the 336 numbers are at or below today. The five others:

- *A number* has two results on a held page, in both arms, because the compiler puts the reading of a number into its caller in one process and not in the next. The same
  58 instructions are in or out for the copy of which a number is read. All processes over a whole page: today 587 to 589 seven times, 526 and 528; now 566 to 569
  six times and 504. All on 64 keys: today 545 to 551 five times, 481 and 486; now 522 to 524 five times, 465 and 466. Each result of now is about 20
  below the same one of today. The three numbers above today set the higher one of now beside the lower one of today.
- *To a field with a text* over a whole page with `DIFFERENTIAL` is 1 instruction more, 448 for 447, and *the links* with `SLIDING_SNAPSHOT` 4 more, 1,170 for 1,166. A
  run before with nearly the same code had 1,161 for the links.

Two things that were above today are repaired. Held text, name and time took 2 more, because the cursor asked first whether it stands on a row and then for its view. It
asks once now: a text took 749, 744 and 749 today and 727, 726 and 726 now, a name 604, 600 and 603 today and 586, 585 and 585 now, a time 765, 759 and 764 today and 743, 742 and 743
now. Opening a page is [further down](#random-keys-and-opening-a-page).

### What the first reader did too much

The same move of the first reader, by cause: today → rows, in instructions, without the loop around it. 64 keys on a held page.

| Cause | field with a number | field with an object | field with a text | number in an array | object | any record |
|---|---:|---:|---:|---:|---:|---:|
| find the row | 0 → 134 | 0 → 128 | 0 → 135 | 0 → 133 | 0 → 133 | 0 → 136 |
| cursor and page | 145 → 132 | 124 → 118 | 144 → 114 | 128 → 121 | 103 → 121 | 149 → 138 |
| slot: bitmap, directory, overflow, symbol table | 168 → 1 | 64 → 1 | 210 → 1 | 67 → 1 | 67 → 1 | 127 → 1 |
| links | 0 → 41 | 0 → 47 | 0 → 37 | 0 → 33 | 0 → 286 | 0 → 70 |
| bind the view | 38 → 53 | 32 → 46 | 38 → 55 | 34 → 47 | 19 → 48 | 40 → 59 |
| call through an interface | 38 → 38 | 35 → 35 | 38 → 38 | 36 → 36 | 18 → 36 | 38 → 40 |
| record in the shape | 0 → 41 | 0 → 32 | 0 → 41 | 0 → 34 | 0 → 34 | 0 → 48 |
| state of the cursor for rows | 0 → 30 | 0 → 25 | 0 → 30 | 0 → 26 | 0 → 26 | 0 → 33 |
| **sum** | **389 → 470** | **255 → 432** | **430 → 451** | **265 → 431** | **207 → 685** | **354 → 525** |
| of it, checks of memory segments | 76 → 41 | 35 → 39 | 76 → 41 | 37 → 40 | 36 → 92 | 58 → 46 |

Fields with a boolean or null, and a boolean, null or text in an array, are like the number in an array: 264 to 298 → 430 to 438. A
field with an array is 265 → 456.

So the page form was not the cause, and neither were the checks of memory segments, which cost about the same in both forms. The
reader did four things at each move that the prototype did not:

1. **It searched for the row again**, although the cursor stood in it or beside it: 133.
2. **It read all five links**, although a move asks for none: 33 to 57, and 286 for an object, whose links stand in the lanes.
3. **It bound a view** and called it through an interface: about 80.
4. **It set the state of the cursor for rows** each time: 26.

What replaced them:

- A move inside the row is an addition to a place in the shape. A move to the next row is one too, when that row has the same
  shape and length: an opened run says for how many rows this holds. Only other moves search.
- Links are computed when somebody asks. A damaged link must still fail the move and not give a wrong key, so **every link of a page is checked
  once, when it is opened** (FMT-268). A page with a damaged link is refused whole. FMT-272, rule 8, says so now.
- The cursor has no view of a record until somebody asks for the node.
- Places of the lanes and values are kept for the rows of a shape, and the revisions for the page if all rows have the same.
- A link or count that leads far stands in a sorted list on the page. The reader looks first behind the last one it read, then at the
  first of the list, and searches only after that. This matters most for going up the tree in a write transaction, where each step copies a
  record: 4,906 today, 5,002 with the first reader and 4,444 now for the first of the three stores below.

### The copy at a random key

This was the one read above the slotted form: with the reader of `1aa1fd87` a copy of which one field is read took 1,339 instructions with
`SLIDING_SNAPSHOT` and 1,458 with `FULL`, against 1,041 and 1,038. It took everything along, so that it was free of the page. A copy of a slot takes its
address and reads later. Now both read later, and the way to a page in memory is shorter for both.

The tables have all counts. A copy with rows takes 109 to 342 instructions less than today at a random key, with each versioning type.

**Taking the row's own bytes along was looked at first and does not close the gap.** The bytes of a record do not lie side by side. Its value is in
a column of the shape, its revisions and hash are in the lanes or once on the page, its name is in the shape and its links are nowhere. To copy
these bytes one has to find them, and finding them is the work: of the 247 instructions for the revisions with `FULL`, 40 to 60 turn bits
into a number. The rest are the places and the loads, which a copy of the bytes needs as well.

So the copy keeps where it is, not what it is:

- It takes the key, the kind, the page and the run of the row: 4 longs of the page and 1 of the shape. A question then reads 1 to 6 longs.
  `RowReadWorkBudgetTest.aCopyReadsWhatItIsAskedFor` holds each number.
- **It cannot give the value of another page.** Closing a page marks it before its memory goes back. A question looks at the mark before
  it reads and again after it has read, and fails if it is set. A copy of a slot has no such check today.
- The page that a reader looks for is most often in memory. Asking for that first, before anything else is prepared, saves about 290 instructions for
  each copy, of rows and of slots.
- **A long text** is not read before somebody asks, whatever its length, and `unbind()` reads it: the copy of a slot does the same today. A
  text in an overflow page is read whole by `getRecord` in both forms, as before.
- A copy that is kept on a held page takes more than it did before this change, when it read everything in one go. It is below today.

### Along whole axes

Instructions for each node that an axis gives, with `SLIDING_SNAPSHOT`.

Read-only, over a complete store:

| Axis | SH1: today, now | ClickBench: today, now | JSONBench: today, now |
|---|---:|---:|---:|
| child | 757 · **363** | 687 · **306** | 861 · **452** |
| descendant | 759 · **397** | 752 · **378** | 743 · **424** |
| following | 1,587 · **676** | 1,589 · **644** | 1,469 · **694** |
| preceding | 1,278 · **645** | 1,252 · **589** | 1,387 · **754** |
| following-sibling | 774 · **364** | 680 · **302** | 969 · **489** |
| preceding-sibling | 902 · **418** | 708 · **321** | 1,342 · **644** |
| ancestor | 1,678 · **1,354** | 1,631 · **1,293** | 1,266 · **1,025** |
| post-order | 1,707 · **805** | 1,727 · **788** | 1,591 · **845** |
| level-order | 775 · **421** | 765 · **398** | 763 · **463** |

Read-only, on one held page:

| Axis | SH1: today, now | ClickBench: today, now | JSONBench: today, now |
|---|---:|---:|---:|
| child | 839 · **418** | 684 · **300** | 945 · **503** |
| descendant | 861 · **465** | 761 · **382** | 861 · **492** |
| following | 1,606 · **683** | 1,595 · **649** | 1,474 · **697** |
| preceding | 1,301 · **663** | 1,314 · **613** | 1,344 · **762** |
| following-sibling | 798 · **359** | 676 · **294** | 992 · **472** |
| preceding-sibling | 931 · **408** | 703 · **312** | 1,380 · **642** |
| ancestor | 1,367 · **839** | 1,353 · **835** | 878 · **534** |
| post-order | 1,853 · **857** | 1,747 · **798** | 1,716 · **915** |
| level-order | 712 · **616** | 897 · **813** | 786 · **651** |

In a write transaction that has changed nothing, over a complete store:

| Axis | SH1: today, now | ClickBench: today, now | JSONBench: today, now |
|---|---:|---:|---:|
| child | 3,288 · **2,564** | 2,692 · **2,068** | 3,915 · **3,091** |
| descendant | 2,848 · **2,200** | 2,642 · **2,023** | 2,676 · **2,169** |
| following | 7,998 · **6,021** | 7,439 · **5,555** | 7,489 · **5,984** |
| preceding | 5,936 · **4,598** | 5,365 · **4,113** | 6,629 · **5,371** |
| following-sibling | 3,332 · **2,567** | 2,687 · **2,057** | 4,308 · **3,517** |
| preceding-sibling | 4,124 · **3,198** | 2,853 · **2,218** | 6,754 · **5,385** |
| ancestor | 4,880 · **4,480** | 4,522 · **4,226** | 4,053 · **3,607** |
| post-order | 8,234 · **6,263** | 7,643 · **5,762** | 7,722 · **6,205** |
| level-order | 2,948 · **2,306** | 2,730 · **2,111** | 2,798 · **2,322** |

The same on one held page:

| Axis | SH1: today, now | ClickBench: today, now | JSONBench: today, now |
|---|---:|---:|---:|
| child | 3,368 · **2,603** | 2,674 · **2,032** | 4,025 · **3,143** |
| descendant | 3,764 · **2,913** | 2,720 · **2,071** | 3,735 · **2,958** |
| following | 7,975 · **5,996** | 7,409 · **5,493** | 7,514 · **5,976** |
| preceding | 5,979 · **4,614** | 5,678 · **4,329** | 6,533 · **5,278** |
| following-sibling | 3,346 · **2,534** | 2,668 · **2,023** | 4,390 · **3,538** |
| preceding-sibling | 4,183 · **3,191** | 2,831 · **2,176** | 6,923 · **5,445** |
| ancestor | 6,018 · **4,812** | 5,575 · **4,501** | 4,015 · **3,167** |
| post-order | 8,804 · **6,683** | 7,742 · **5,812** | 8,381 · **6,699** |
| level-order | 3,035 · **2,625** | 3,398 · **3,105** | 3,093 · **2,741** |

All 108 numbers are below today: by 9 to 59 % for reading, by 7 to 26 % in a write transaction. Slotted pages, counted over the first store, are below
today too: by 1 to 3 % for reading and by 6 to 9 % in a write transaction. `RowAxisWorkBudgetTest` keeps each axis there: it counts, for
each step, the page lookups (as many as with slots), the searches for a row, the longs read from shapes and those read
from the page. `RowRecordWorkBudgetTest` does the same for one record.

### Random keys, and opening a page

| Operation | `SLIDING_SNAPSHOT` | `INCREMENTAL` | `DIFFERENTIAL` | `FULL` |
|---|---:|---:|---:|---:|
| move to any record | 1,371 · **1,139** · 1,316 | 1,371 · **1,140** · 1,314 | 1,369 · **1,141** · 1,314 | 1,370 · **1,161** · 1,313 |
| to a field with a boolean | 1,297 · **1,138** · 1,239 | 1,297 · **1,137** · 1,238 | 1,295 · **1,139** · 1,238 | 1,292 · **1,157** · 1,237 |
| to a text in an array | 1,326 · **1,135** · 1,269 | 1,325 · **1,138** · 1,267 | 1,324 · **1,137** · 1,268 | 1,320 · **1,157** · 1,266 |
| to a boolean in an array | 1,297 · **1,134** · 1,239 | 1,297 · **1,136** · 1,238 | 1,294 · **1,138** · 1,239 | 1,292 · **1,157** · 1,237 |
| to a field with an array | 1,297 · **1,135** · 1,240 | 1,297 · **1,136** · 1,238 | 1,297 · **1,139** · 1,240 | 1,293 · **1,157** · 1,238 |
| to a field with an object | 1,297 · **1,136** · 1,241 | 1,297 · **1,137** · 1,240 | 1,296 · **1,139** · 1,240 | 1,293 · **1,158** · 1,238 |
| to a field with null | 1,297 · **1,134** · 1,240 | 1,296 · **1,137** · 1,238 | 1,295 · **1,139** · 1,239 | 1,292 · **1,160** · 1,237 |
| to a number in an array | 1,297 · **1,134** · 1,240 | 1,297 · **1,139** · 1,238 | 1,295 · **1,138** · 1,240 | 1,293 · **1,156** · 1,238 |
| to null in an array | 1,296 · **1,135** · 1,239 | 1,296 · **1,136** · 1,238 | 1,294 · **1,138** · 1,239 | 1,291 · **1,157** · 1,237 |
| to an object | 1,277 · **1,136** · 1,221 | 1,277 · **1,137** · 1,219 | 1,277 · **1,139** · 1,220 | 1,273 · **1,158** · 1,218 |
| to a field with a text | 1,544 · **1,137** · 1,491 | 1,545 · **1,137** · 1,489 | 1,543 · **1,140** · 1,490 | 1,540 · **1,158** · 1,489 |
| to a field with a number | 1,513 · **1,136** · 1,462 | 1,514 · **1,137** · 1,461 | 1,512 · **1,140** · 1,460 | 1,509 · **1,158** · 1,460 |
| move, then links, count of children, revisions | 2,204 · **1,623** · 2,149 | 2,204 · **1,616** · 2,149 | 2,203 · **1,761** · 2,150 | 2,199 · **1,785** · 2,147 |
| move, then the name | 1,786 · **1,201** · 1,715 | 1,786 · **1,202** · 1,713 | 1,785 · **1,204** · 1,715 | 1,782 · **1,223** · 1,712 |
| a text | 1,972 · **1,653** · 1,896 | 1,971 · **1,654** · 1,895 | 1,970 · **1,651** · 1,896 | 1,967 · **1,707** · 1,894 |
| a time as text | 1,987 · **1,665** · 1,912 | 1,987 · **1,667** · 1,911 | 1,986 · **1,666** · 1,912 | 1,983 · **1,676** · 1,910 |
| a number | 1,695 · **1,322** · 1,627 | 1,636 · **1,324** · 1,627 | 1,694 · **1,321** · 1,627 | 1,692 · **1,340** · 1,561 |
| an object and all its fields | 5,102 · **2,688** · 5,010 | 5,101 · **2,690** · 5,009 | 5,100 · **2,697** · 5,010 | 5,109 · **2,707** · 5,009 |
| a copy of a record, its parent read | 1,057 · **819** · 756 | 1,057 · **821** · 754 | 1,057 · **821** · 754 | 1,053 · **818** · 755 |
| a copy, its previous revision read | 1,096 · **854** · 793 | 1,096 · **856** · 791 | 1,094 · **899** · 792 | 1,091 · **894** · 791 |
| a copy, its last changed revision read | 1,095 · **856** · 793 | 1,095 · **857** · 791 | 1,094 · **897** · 792 | 1,091 · **893** · 791 |
| a copy, its name read | 1,140 · **798** · 850 | 1,140 · **799** · 847 | 1,140 · **799** · 847 | 1,136 · **795** · 847 |
| a copy, its links to children and counts read | 1,017 · **799** · 711 | 1,018 · **799** · 710 | 1,017 · **800** · 711 | 1,013 · **795** · 710 |
| a copy, a boolean read | 1,005 · **896** · 699 | 1,007 · **896** · 697 | 1,006 · **896** · 698 | 1,002 · **892** · 697 |
| a copy, a number read | 1,217 · **927** · 918 | 1,160 · **927** · 918 | 1,217 · **928** · 918 | 1,213 · **924** · 860 |
| a copy, a text read | 1,287 · **1,137** · 996 | 1,257 · **1,138** · 994 | 1,286 · **1,139** · 995 | 1,286 · **1,134** · 965 |
| a copy, a time read as text | 1,292 · **1,123** · 1,000 | 1,261 · **1,124** · 997 | 1,290 · **1,124** · 998 | 1,287 · **1,122** · 968 |
| a copy that is kept | 1,545 · **1,256** · 1,243 | 1,534 · **1,259** · 1,243 | 1,542 · **1,378** · 1,242 | 1,540 · **1,371** · 1,234 |

- **A copy of a slot has gained more than a copy of a row**, because both share the shorter way to a page in memory. At a random key a copy of a row takes up to
  200 instructions more than one of a slot now, and both are below today. The row, its shape and the places of its values are new to
  the reader there.
- **Opening a page** of a store, with all that a transaction adds: 4,024,158 with slots today, **337,831** with rows, 3,937,859 with slots now. With
  `FULL`, where a page has one fragment: 2,641,571 today and **106,552** with rows.
- **Opening a slotted page with `FULL` takes as much as today, up to the choice of the compiler.** Four runs each: 2,641,571, 2,649,449, 2,660,285 and
  2,663,386 today, 2,655,418, 2,659,925, 2,660,990 and 2,670,383 now, 0.3 % apart on average. The profiles of both say where: 7,068 instructions in `expandEntryInto` of the
  page decoder and 7,193 in the machine itself, and every other method is the same to a few hundred. The bytecode of that class is the same in both.
- **Opening a slotted page took 0.6 % more** and takes 2 % less now. The list of the name keys of a merged page asked for the memory of the page twice for
  each field, by a call; it asks once now. Three repeats each: 4,015,658, 4,030,988 and 4,023,083 today, 4,038,314, 4,043,345 and 4,044,118
  before the repair, 3,932,608, 3,941,014 and 3,946,802 after it.
- **Page reads** are the same in both forms (`RowReadWorkBudgetTest`). A reader of rows also reads the segments of the
  shape table, once for each opened resource: two or three pages in the test.
- Two builds of the same source differ by up to 12 instructions for an operation, depending on what the compiler puts into which caller. A
  difference below that means nothing.
- **Opening a reader** of a JSON resource allocated 3,184 bytes until 1 January and 2,776 of an XML resource, where the base of the joined repairs takes 2,736. Every query opens readers. `ReaderStateAllocationBudgetTest` allows 2,728 and came with those repairs; both kinds keep
  to it now. The row form itself needs one `RowRecord` (104 bytes) and the reference to the shape table (80). What paid for them: the cursor takes the `RowRecord` of the page reader over and does not make a second one; the buffer for texts, the list of XPath items, a second key for
  index pages, two arrays for names and a callback come with their first use; and the descriptor of the file is read by method handles, which box nothing.

### Scans

What scans must do with rows is FMT-279. `RowLanes` is the view of the columns of a page: for each field that is asked for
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

**Counts of whole queries.** `RowScanCounts` in the tests runs the queries of the three workloads, and four queries over numbers only, on a
store of `main` (`6257a6bfa`) with the classes of `main`, and on stores of this branch with its classes: one in which the writer chose the form of each page (FMT-265), one
in which every page is rows that can be, and one of slotted pages. *Cold* starts with empty caches, *warm* is a run after others.
All answers are the same, and **no query expands a row page**.

Bytes allocated, all queries of a workload together, as a part of `main`; in brackets the lowest and the highest part of one query:

| Workload | Queries | | Main, all queries | Writer's choice | All pages rows | Slotted | Page reads, main → writer's choice |
|---|---:|---|---:|---:|---:|---:|---:|
| ClickBench | 43 | cold | 2197.0 MB | 0.84 (0.27 to 0.99) | 0.85 (0.29 to 0.99) | 0.93 (0.53 to 1.00) | 155,322 → 131,174 |
|  |  | warm | 1722.0 MB | 0.95 (0.07 to 1.00) | 0.95 (0.04 to 1.00) | 0.97 (0.55 to 1.00) | 9,401 → 140 |
| JSONBench | 5 | cold | 299.8 MB | 0.96 (0.96 to 0.97) | – | 0.97 (0.97 to 0.98) | 9,695 → 4,765 |
|  |  | warm | 280.9 MB | 0.98 (0.98 to 0.99) | – | 0.99 (0.98 to 0.99) | 10 → 10 |
| Supply History 1 | 12 | cold | 256.2 MB | 0.71 (0.30 to 0.96) | – | 0.74 (0.28 to 0.96) | 8,383 → 7,163 |
|  |  | warm | 143.7 MB | 0.65 (0.29 to 1.00) | – | 0.65 (0.29 to 1.00) | 2,170 → 2,020 |
| `NUMBERS`, `FULL` | 4 | cold | 4.4 MB | 1.03 (1.02 to 1.05) | 0.97 (0.74 to 1.14) | 0.99 (0.98 to 1.00) | 1,644 → 1,652 |
|  |  | warm | 3.8 MB | 1.00 (1.00 to 1.00) | 0.27 (0.26 to 0.28) | 0.99 (0.98 to 1.01) | 1,608 → 1,600 |
| `NUMBERS`, `DIFFERENTIAL` | 4 | cold | 79.7 MB | 0.14 (0.13 to 0.88) | 0.12 (0.09 to 0.86) | 1.00 (1.00 to 1.00) | 3,256 → 3,260 |
|  |  | warm | 2.4 MB | 0.84 (0.72 to 0.90) | 0.43 (0.26 to 0.78) | 0.99 (0.95 to 1.01) | 808 → 809 |
| `NUMBERS`, `INCREMENTAL` | 4 | cold | 86.5 MB | 0.18 (0.15 to 0.82) | 0.15 (0.13 to 0.83) | 0.99 (0.96 to 0.99) | 6,448 → 6,452 |
|  |  | warm | 3.7 MB | 0.29 (0.15 to 0.77) | 0.29 (0.15 to 0.79) | 0.97 (0.95 to 0.97) | 1,607 → 12 |
| `NUMBERS`, `SLIDING_SNAPSHOT` | 4 | cold | 87.6 MB | 0.18 (0.16 to 0.82) | 0.16 (0.12 to 0.81) | 1.00 (1.00 to 1.02) | 6,460 → 5,263 |
|  |  | warm | 3.7 MB | 0.28 (0.15 to 0.75) | 0.29 (0.15 to 0.77) | 1.02 (0.94 to 1.04) | 1,607 → 12 |

**Instructions and cache lines.** `RowScanCounts callgrind` under valgrind, one processor, of six runs the one with the smallest cost, on both sides, after 40 others for a warm query and 12
for a cold one. Threads are counted apart and those of the compiler of the JVM left out. First-level data cache of the machine, last level of
16 MB, no AVX on either side, for valgrind stops at an instruction of the cold queries with it. *Cost* is instructions + 10 × first-level misses + 100 × last-level
misses. Last-level misses of one query differ by up to 25 % between two runs, first-level misses by 5 %, instructions by 3 %. ClickBench has 30,000 rows here,
cold 6,000, and JSONBench 60,000 posts. `NUMBERS` has 10,000 records of 20 numbers and 20 texts, and five commits after the first, each of which changes a number in
one of 23 records: Q1 is the average of a field, Q3 the sum of one, and Q2 counts with a filter.

| Query | Main: instructions · L1 · LL | Writer's choice | All pages rows | Slotted |
|---|---:|---:|---:|---:|
| ClickBench Q0 cold | 19.3 M · 236 k · 28 k | 0.66 · 0.97 · 1.27 · **0.76** | 0.68 · 0.99 · 1.35 · **0.78** | 0.92 · 0.99 · 0.81 · **0.92** |
| ClickBench Q1 cold | 2,664.4 M · 3,102 k · 623 k | 0.06 · 0.22 · 0.25 · **0.06** | 0.03 · 0.17 · 0.21 · **0.03** | 0.99 · 0.98 · 0.99 · **0.99** |
| ClickBench Q2 cold | 128.0 M · 560 k · 253 k | 0.94 · 1.18 · 0.52 · **0.88** | 0.94 · 1.10 · 0.52 · **0.88** | 0.97 · 1.05 · 0.99 · **0.98** |
| ClickBench Q3 cold | 73.7 M · 433 k · 153 k | 0.94 · 1.16 · 0.76 · **0.92** | 0.93 · 1.09 · 0.76 · **0.91** | 0.97 · 1.03 · 0.95 · **0.97** |
| ClickBench Q20 cold | 3,036.2 M · 3,421 k · 590 k | 0.05 · 0.20 · 0.21 · **0.06** | 0.02 · 0.16 · 0.19 · **0.03** | 0.97 · 0.98 · 1.00 · **0.97** |
| ClickBench Q0 warm | 6.7 M · 110 k · 8 k | 1.03 · 1.09 · 1.23 · **1.06** | 1.03 · 1.07 · 1.31 · **1.07** | 1.01 · 1.02 · 1.11 · **1.02** |
| ClickBench Q1 warm | 25.3 M · 302 k · 205 k | 0.87 · 0.79 · 0.51 · **0.71** | 0.82 · 0.75 · 0.47 · **0.67** | 1.00 · 1.04 · 1.03 · **1.02** |
| ClickBench Q3 warm | 275.8 M · 837 k · 517 k | 0.08 · 0.27 · 0.15 · **0.09** | 0.07 · 0.26 · 0.13 · **0.08** | 1.00 · 1.19 · 1.00 · **1.00** |
| ClickBench Q4 warm | 66.7 M · 764 k · 215 k | 1.03 · 0.95 · 0.74 · **0.96** | – | 0.99 · 1.00 · 1.05 · **1.01** |
| ClickBench Q5 warm | 13.6 M · 231 k · 87 k | 1.20 · 0.87 · 0.72 · **1.00** | 1.16 · 0.85 · 0.72 · **0.97** | 0.87 · 0.98 · 1.08 · **0.95** |
| ClickBench Q6 warm | 4,275.8 M · 4,919 k · 4,486 k | 0.33 · 0.22 · 0.08 · **0.30** | – | 0.81 · 1.00 · 1.00 · **0.83** |
| ClickBench Q7 warm | 1,079.8 M · 1,207 k · 997 k | 0.45 · 0.41 · 0.25 · **0.43** | – | 0.82 · 0.99 · 0.99 · **0.84** |
| ClickBench Q8 warm | 638.6 M · 2,039 k · 1,086 k | 0.52 · 0.77 · 0.45 · **0.51** | – | 0.81 · 0.94 · 0.88 · **0.83** |
| ClickBench Q12 warm | 1,065.0 M · 1,244 k · 1,020 k | 0.45 · 0.46 · 0.28 · **0.44** | – | 0.83 · 0.98 · 0.99 · **0.84** |
| ClickBench Q20 warm | 1,996.2 M · 2,193 k · 1,910 k | 0.02 · 0.12 · 0.07 · **0.03** | – | 0.80 · 0.96 · 1.00 · **0.82** |
| ClickBench Q24 warm | 1,094.4 M · 1,262 k · 1,032 k | 0.46 · 0.47 · 0.30 · **0.45** | – | 0.83 · 0.99 · 0.99 · **0.84** |
| ClickBench Q29 warm | 4,116.4 M · 57,890 k · 20,056 k | 0.93 · 0.97 · 0.98 · **0.95** | – | 0.98 · 0.99 · 1.00 · **0.98** |
| JSONBench Q1 warm | 611.2 M · 1,469 k · 1,229 k | 0.70 · 0.72 · 0.67 · **0.70** | – | 0.91 · 0.98 · 1.00 · **0.92** |
| JSONBench Q2 warm | 1,152.6 M · 2,993 k · 2,377 k | 0.72 · 0.83 · 0.79 · **0.74** | – | 0.91 · 1.00 · 0.99 · **0.93** |
| JSONBench Q3 warm | 1,017.7 M · 1,772 k · 1,549 k | 0.71 · 0.76 · 0.74 · **0.71** | – | 0.90 · 1.03 · 1.00 · **0.92** |
| JSONBench Q4 warm | 619.9 M · 1,524 k · 1,268 k | 0.67 · 0.72 · 0.69 · **0.67** | – | 0.89 · 0.97 · 0.99 · **0.91** |
| JSONBench Q5 warm | 629.0 M · 1,522 k · 1,289 k | 0.67 · 0.74 · 0.68 · **0.68** | – | 0.90 · 0.99 · 0.99 · **0.92** |
| SH1 Q1 warm | 20.2 M · 266 k · 87 k | 0.89 · 0.85 · 0.88 · **0.89** | – | 0.93 · 0.91 · 0.87 · **0.91** |
| SH1 Q2 warm | 18.5 M · 245 k · 69 k | 0.91 · 0.91 · 1.12 · **0.96** | – | 0.90 · 0.89 · 1.03 · **0.93** |
| SH1 Q3 warm | 19.6 M · 260 k · 66 k | 0.99 · 0.90 · 1.05 · **0.99** | – | 0.96 · 0.90 · 1.18 · **1.00** |
| SH1 Q6 warm | 33.2 M · 553 k · 157 k | 0.72 · 0.54 · 0.64 · **0.68** | – | 0.70 · 0.52 · 0.63 · **0.66** |
| SH1 Q7 warm | 14.9 M · 226 k · 52 k | 1.08 · 1.04 · 0.93 · **1.04** | – | 1.03 · 0.99 · 1.00 · **1.02** |
| SH1 Q9 warm | 144.0 M · 801 k · 279 k | 0.98 · 0.98 · 1.05 · **0.99** | – | 0.97 · 0.96 · 0.98 · **0.98** |
| SH1 Q11 warm | 26.0 M · 328 k · 108 k | 0.95 · 0.94 · 0.89 · **0.93** | – | 0.91 · 0.88 · 0.94 · **0.92** |
| `NUMBERS` `FULL` Q1 cold | 42.5 M · 322 k · 96 k | 1.05 · 1.05 · 1.06 · **1.05** | 0.97 · 1.25 · 0.94 · **0.98** | 1.00 · 1.01 · 1.06 · **1.01** |
| `NUMBERS` `FULL` Q2 cold | 50.3 M · 386 k · 154 k | 1.01 · 1.01 · 0.97 · **1.00** | 0.87 · 1.20 · 0.74 · **0.86** | 0.97 · 1.02 · 0.94 · **0.97** |
| `NUMBERS` `FULL` Q3 cold | 42.6 M · 336 k · 97 k | 1.04 · 1.02 · 1.03 · **1.04** | 0.98 · 1.24 · 0.94 · **0.99** | 1.00 · 0.97 · 0.96 · **0.99** |
| `NUMBERS` `DIFFERENTIAL` Q1 cold | 2,543.2 M · 4,044 k · 1,056 k | 0.81 · 0.70 · 0.59 · **0.80** | 0.03 · 0.16 · 0.16 · **0.04** | 0.91 · 0.97 · 0.99 · **0.91** |
| `NUMBERS` `DIFFERENTIAL` Q2 cold | 63.1 M · 425 k · 138 k | 0.86 · 1.06 · 0.98 · **0.90** | 0.86 · 1.10 · 0.66 · **0.84** | 0.87 · 1.02 · 1.01 · **0.90** |
| `NUMBERS` `DIFFERENTIAL` Q3 cold | 2,543.2 M · 4,032 k · 1,055 k | 0.81 · 0.71 · 0.58 · **0.80** | 0.03 · 0.16 · 0.16 · **0.04** | 0.91 · 0.97 · 0.99 · **0.91** |
| `NUMBERS` `INCREMENTAL` Q1 cold | 2,589.3 M · 4,193 k · 1,099 k | 0.80 · 0.70 · 0.60 · **0.79** | 0.03 · 0.17 · 0.19 · **0.04** | 0.91 · 0.95 · 0.99 · **0.91** |
| `NUMBERS` `INCREMENTAL` Q2 cold | 71.3 M · 462 k · 158 k | 0.87 · 0.99 · 0.95 · **0.89** | 0.86 · 1.03 · 0.76 · **0.85** | 0.88 · 0.95 · 1.00 · **0.90** |
| `NUMBERS` `INCREMENTAL` Q3 cold | 2,590.5 M · 4,187 k · 1,096 k | 0.80 · 0.70 · 0.60 · **0.79** | 0.03 · 0.17 · 0.19 · **0.04** | 0.91 · 0.96 · 0.99 · **0.91** |
| `NUMBERS` `SLIDING_SNAPSHOT` Q1 cold | 2,597.1 M · 4,944 k · 1,205 k | 0.79 · 0.60 · 0.55 · **0.78** | 0.03 · 0.15 · 0.17 · **0.04** | 0.91 · 0.95 · 0.99 · **0.92** |
| `NUMBERS` `SLIDING_SNAPSHOT` Q2 cold | 71.0 M · 472 k · 160 k | 0.90 · 1.03 · 0.99 · **0.92** | 0.90 · 1.04 · 0.67 · **0.86** | 0.91 · 0.98 · 1.02 · **0.93** |
| `NUMBERS` `SLIDING_SNAPSHOT` Q3 cold | 2,597.8 M · 4,927 k · 1,205 k | 0.79 · 0.60 · 0.55 · **0.78** | 0.03 · 0.15 · 0.18 · **0.04** | 0.91 · 0.96 · 0.99 · **0.92** |

These counts are of the code before the storage base came in with the writer. With it all 41 queries of the table were counted again in new stores of the writer's choice, at `a7548ff91` and once more at
`8d3dfe0fe`, which also has main's bound for the heap of large values. Against `main` nothing went from one side to the other. What is above it at `8d3dfe0fe`:

- `NUMBERS` `FULL` Q1 and Q3 cold, 1.05 and 1.04, for the reason given below.
- ClickBench Q0 and SH1 Q7 warm, which read no row, 1.03 and 1.06 in that run. Three more runs on both sides, one at a time, put both at 1.01 in the median, and the runs of the two sides overlap.
- SH1 Q3 warm, 1.02 in one run (0.99 in the table, 0.98 at `a7548ff91`).
- ClickBench Q5 warm is at 1.00, but with 1.21 times the instructions; it has 13 % fewer first-level and 28 % fewer last-level misses. ClickBench Q4 is like it, with 1.03 times the instructions and a cost of 0.96. Which of the two weighs more is for the clock of a quiet machine to say.

**All queries of the three workloads, in stores as their loaders make them.** The counts above are of stores without a projection index, so that the pages themselves are scanned. The loaders of ClickBench, JSONBench and
Supply History 1 make projections by default, and most queries are answered by them. These are all 60 queries in such stores: ClickBench with 30,000 rows, JSONBench and Supply History 1 in the small sizes of `RowScanCounts`.
Each entry is instructions · first-level misses · bytes allocated; the columns *joined* (`71826f2d8`, the joined format without rows) and *now* are parts of `main` (`6257a6bfa`). Each
query runs in the same group of queries on each side, because what ran before in a process changes its counts by up to a tenth. An entry is the median of the runs three to six. Every answer is the same. *Now* is `f1a51eef8` for cold queries; for warm ones it is
`3e2a87e5a` (ClickBench, JSONBench) and `95565980c` (Supply History 1).

*ClickBench*

| Query | Cold, `main` | joined | now | Warm, `main` | joined | now |
|---|---:|---:|---:|---:|---:|---:|
| Q0 | 30.3 M · 351 k · 552 kB | 1.03 · 0.94 · 0.91 | 0.82 · 1.01 · 0.98 | 8.0 M · 197 k · 157 kB | 0.98 · 0.97 · 0.76 | 1.00 · 0.99 · 0.77 |
| Q1 | 44.4 M · 590 k · 1,220 kB | 1.13 · 0.98 · 0.94 | 0.85 · 1.03 · 0.95 | 11.1 M · 226 k · 208 kB | 0.97 · 0.98 · 0.82 | 0.97 · 0.99 · 0.83 |
| Q2 | 37.6 M · 522 k · 1,104 kB | 1.17 · 1.00 · 0.96 | 0.90 · 1.03 · 0.98 | 10.2 M · 200 k · 251 kB | 0.98 · 0.99 · 0.85 | 0.99 · 1.00 · 0.85 |
| Q3 | 33.5 M · 418 k · 1,185 kB | 0.94 · 0.97 · 0.96 | 0.93 · 1.03 · 0.98 | 9.0 M · 163 k · 207 kB | 0.98 · 1.00 · 0.82 | 1.00 · 1.00 · 0.82 |
| Q4 | 52.4 M · 657 k · 1,284 kB | 1.09 · 0.98 · 0.96 | 0.87 · 1.02 · 0.98 | 11.4 M · 226 k · 225 kB | 0.98 · 0.98 · 0.83 | 1.02 · 1.00 · 0.84 |
| Q5 | 45.0 M · 602 k · 3,786 kB | 1.13 · 0.97 · 0.99 | 0.85 · 1.02 · 0.99 | 15.8 M · 326 k · 2,969 kB | 1.02 · 0.96 · 0.99 | 0.98 · 0.99 · 0.99 |
| Q6 | 31.8 M · 420 k · 1,049 kB | 1.01 · 0.98 · 0.96 | 0.92 · 1.03 · 0.98 | 9.2 M · 195 k · 244 kB | 0.98 · 0.98 · 0.85 | 1.01 · 1.00 · 0.85 |
| Q7 | 32.6 M · 413 k · 1,114 kB | 0.99 · 0.98 · 0.96 | 0.97 · 1.04 · 0.98 | 11.4 M · 198 k · 294 kB | 0.97 · 0.98 · 0.87 | 1.00 · 1.00 · 0.88 |
| Q8 | 70.8 M · 861 k · 2,103 kB | 1.07 · 0.98 · 0.97 | 0.90 · 1.02 · 0.99 | 30.2 M · 404 k · 1,022 kB | 0.99 · 1.00 · 0.96 | 0.99 · 0.99 · 0.96 |
| Q9 | 64.0 M · 735 k · 2,085 kB | 1.08 · 0.98 · 0.98 | 0.89 · 1.03 · 0.99 | 31.1 M · 344 k · 1,025 kB | 0.99 · 0.98 · 0.96 | 1.00 · 0.99 · 0.96 |
| Q10 | 40.3 M · 496 k · 1,649 kB | 0.98 · 0.98 · 0.97 | 0.92 · 1.04 · 0.98 | 14.4 M · 244 k · 576 kB | 0.98 · 0.98 · 0.94 | 1.00 · 1.00 · 0.94 |
| Q11 | 39.9 M · 476 k · 1,909 kB | 0.98 · 0.97 · 0.98 | 0.97 · 1.03 · 0.99 | 16.3 M · 247 k · 838 kB | 0.98 · 0.98 · 0.96 | 0.99 · 1.00 · 0.96 |
| Q12 | 72.5 M · 941 k · 1,899 kB | 1.08 · 0.99 · 0.97 | 0.90 · 1.02 · 0.99 | 32.0 M · 517 k · 832 kB | 0.99 · 0.98 · 0.96 | 1.00 · 1.00 · 0.96 |
| Q13 | 59.9 M · 690 k · 2,611 kB | 1.07 · 0.99 · 0.98 | 0.86 · 1.03 · 0.99 | 23.8 M · 319 k · 1,443 kB | 0.99 · 0.99 · 0.97 | 1.00 · 1.00 · 0.98 |
| Q14 | 48.7 M · 519 k · 2,279 kB | 0.99 · 0.98 · 0.98 | 0.92 · 1.02 · 0.99 | 22.3 M · 272 k · 1,282 kB | 0.99 · 0.97 · 0.97 | 0.99 · 0.99 · 0.97 |
| Q15 | 50.3 M · 570 k · 2,033 kB | 0.96 · 0.98 · 0.97 | 0.96 · 1.02 · 0.99 | 26.9 M · 344 k · 1,060 kB | 0.99 · 0.99 · 0.96 | 1.00 · 0.99 · 0.96 |
| Q16 | 72.7 M · 819 k · 3,004 kB | 1.08 · 0.98 · 0.98 | 0.91 · 1.02 · 0.99 | 29.2 M · 332 k · 1,503 kB | 0.99 · 0.98 · 0.97 | 1.00 · 0.99 · 0.98 |
| Q17 | 50.2 M · 648 k · 2,019 kB | 1.09 · 0.97 · 0.98 | 0.85 · 1.01 · 0.99 | 34.4 M · 299 k · 599 kB | 0.99 · 0.97 · 0.94 | 1.00 · 1.01 · 0.94 |
| Q18 | 67.9 M · 593 k · 3,812 kB | 1.00 · 0.97 · 0.99 | 0.96 · 1.01 · 0.99 | 36.3 M · 298 k · 2,249 kB | 0.99 · 0.99 · 0.98 | 1.00 · 1.00 · 0.98 |
| Q19 | 28.8 M · 365 k · 1,032 kB | 0.98 · 0.98 · 0.95 | 0.96 · 1.03 · 0.97 | 10.0 M · 163 k · 279 kB | 0.98 · 1.00 · 0.86 | 1.01 · 1.01 · 0.87 |
| Q20 | 63.0 M · 857 k · 2,032 kB | 1.01 · 0.98 · 0.97 | 0.82 · 1.00 · 0.99 | 10.8 M · 251 k · 219 kB | 0.98 · 0.97 · 0.82 | 1.04 · 1.02 · 0.83 |
| Q21 | 91.3 M · 1036 k · 11,952 kB | 1.01 · 0.99 · 0.99 | 0.87 · 1.01 · 1.00 | 14.3 M · 255 k · 422 kB | 0.97 · 0.98 · 0.91 | 0.98 · 1.00 · 0.90 |
| Q22 | 109.5 M · 1250 k · 14,078 kB | 1.04 · 1.00 · 1.00 | 0.88 · 1.01 · 1.00 | 23.3 M · 330 k · 636 kB | 0.99 · 0.99 · 0.94 | 1.01 · 1.00 · 0.94 |
| Q23 | 42.3 M · 558 k · 2,298 kB | 1.01 · 0.99 · 0.98 | 0.91 · 1.02 · 0.99 | 14.3 M · 272 k · 511 kB | 0.95 · 0.97 · 0.92 | 0.97 · 1.00 · 0.94 |
| Q24 | 78.3 M · 859 k · 1,617 kB | 1.10 · 0.98 · 0.96 | 0.67 · 0.97 · 1.01 | 21.2 M · 438 k · 580 kB | 1.01 · 0.97 · 0.93 | 1.01 · 1.01 · 0.94 |
| Q25 | 65.5 M · 619 k · 1,494 kB | 0.99 · 0.95 · 0.97 | 0.61 · 0.98 · 1.01 | 13.3 M · 270 k · 385 kB | 0.99 · 0.97 · 0.90 | 1.00 · 1.01 · 0.91 |
| Q26 | 61.8 M · 529 k · 1,550 kB | 0.98 · 0.96 · 0.97 | 0.57 · 0.97 · 1.01 | 15.8 M · 301 k · 593 kB | 1.01 · 0.96 · 0.93 | 1.00 · 1.01 · 0.95 |
| Q27 | 51.5 M · 603 k · 2,191 kB | 1.05 · 0.98 · 0.98 | 0.93 · 1.05 · 0.99 | 21.8 M · 243 k · 420 kB | 0.99 · 0.99 · 0.91 | 1.00 · 1.01 · 0.91 |
| Q28 | 155.4 M · 1323 k · 14,370 kB | 1.02 · 0.99 · 0.99 | 0.93 · 1.01 · 1.00 | 72.1 M · 429 k · 2,729 kB | 1.00 · 0.99 · 0.99 | 1.00 · 1.00 · 0.99 |
| Q29 | 63.2 M · 743 k · 2,240 kB | 0.99 · 0.99 · 0.98 | 0.88 · 1.02 · 0.99 | 36.6 M · 492 k · 1,399 kB | 0.99 · 0.99 · 0.97 | 0.99 · 0.99 · 0.97 |
| Q30 | 48.6 M · 510 k · 2,065 kB | 0.99 · 0.99 · 0.98 | 0.91 · 1.02 · 0.99 | 19.6 M · 252 k · 1,032 kB | 0.99 · 0.98 · 0.96 | 0.99 · 1.00 · 0.97 |
| Q31 | 47.1 M · 494 k · 2,906 kB | 0.97 · 0.98 · 0.98 | 0.92 · 1.02 · 1.00 | 19.2 M · 248 k · 1,848 kB | 0.99 · 1.00 · 0.99 | 1.02 · 1.01 · 0.99 |
| Q32 | 82.4 M · 977 k · 4,372 kB | 1.07 · 0.97 · 0.99 | 0.92 · 1.01 · 0.99 | 46.7 M · 547 k · 3,819 kB | 0.99 · 0.95 · 0.99 | 1.00 · 0.96 · 0.99 |
| Q33 | 47.6 M · 589 k · 1,308 kB | 1.00 · 0.98 · 0.97 | 0.86 · 1.01 · 0.98 | 25.5 M · 444 k · 1,525 kB | 0.98 · 0.98 · 0.98 | 0.97 · 0.99 · 0.99 |
| Q34 | 39.9 M · 491 k · 1,307 kB | 1.00 · 0.98 · 0.97 | 0.89 · 1.01 · 0.98 | 23.6 M · 412 k · 1,538 kB | 0.98 · 0.99 · 0.98 | 0.99 · 1.00 · 0.98 |
| Q35 | 44.3 M · 579 k · 1,970 kB | 0.99 · 0.97 · 0.98 | 0.96 · 1.02 · 0.99 | 22.0 M · 361 k · 1,095 kB | 0.98 · 0.99 · 0.97 | 1.00 · 1.00 · 0.97 |
| Q36 | 54.1 M · 755 k · 1,270 kB | 1.31 · 0.99 · 0.96 | 0.86 · 1.03 · 1.03 | 14.9 M · 319 k · 441 kB | 1.00 · 0.99 · 0.91 | 1.02 · 1.04 · 0.92 |
| Q37 | 46.3 M · 608 k · 1,275 kB | 1.00 · 0.99 · 0.97 | 0.83 · 1.03 · 0.98 | 13.2 M · 263 k · 443 kB | 0.96 · 1.00 · 0.91 | 0.99 · 1.02 · 0.92 |
| Q38 | 36.6 M · 478 k · 1,125 kB | 0.98 · 0.99 · 0.96 | 0.90 · 1.04 · 0.98 | 11.3 M · 207 k · 291 kB | 0.99 · 1.00 · 0.87 | 1.02 · 1.03 · 0.88 |
| Q39 | 35.6 M · 476 k · 1,226 kB | 1.01 · 0.98 · 0.96 | 0.95 · 1.03 · 0.98 | 11.4 M · 209 k · 335 kB | 0.98 · 1.00 · 0.89 | 1.02 · 1.02 · 0.90 |
| Q40 | 52.5 M · 695 k · 1,402 kB | 1.11 · 0.99 · 0.92 | 0.87 · 1.04 · 0.94 | 22.3 M · 338 k · 375 kB | 0.99 · 0.98 · 0.90 | 1.01 · 1.02 · 0.91 |
| Q41 | 42.8 M · 549 k · 1,131 kB | 1.13 · 0.99 · 0.96 | 0.85 · 1.04 · 0.98 | 12.4 M · 255 k · 302 kB | 0.98 · 0.99 · 0.88 | 1.00 · 1.03 · 0.89 |
| Q42 | 35.3 M · 461 k · 1,105 kB | 1.00 · 0.99 · 0.96 | 0.90 · 1.04 · 0.98 | 10.8 M · 210 k · 295 kB | 0.99 · 0.99 · 0.87 | 1.00 · 1.01 · 0.88 |
| all | 2369 M · 27727 k · 114,037 kB | 1.04 · 0.98 · 0.98 | **0.87 · 1.02 · 0.99** | 889 M · 12857 k · 38,516 kB | 0.99 · 0.98 · 0.96 | **1.00 · 1.00 · 0.96** |

*JSONBench*

| Query | Cold, `main` | joined | now | Warm, `main` | joined | now |
|---|---:|---:|---:|---:|---:|---:|
| Q1 | 41.0 M · 533 k · 882 kB | 1.06 · 0.98 · 0.95 | 0.77 · 1.02 · 0.96 | 13.1 M · 289 k · 300 kB | 1.00 · 0.98 · 0.88 | 1.00 · 0.99 · 0.88 |
| Q2 | 78.8 M · 801 k · 2,128 kB | 0.96 · 0.98 · 0.96 | 0.88 · 1.02 · 0.96 | 51.6 M · 464 k · 1,559 kB | 0.99 · 0.99 · 0.98 | 0.99 · 1.00 · 0.98 |
| Q3 | 50.0 M · 662 k · 2,156 kB | 0.93 · 0.98 · 0.98 | 0.89 · 1.02 · 0.98 | 47.1 M · 291 k · 593 kB | 1.00 · 0.98 · 0.94 | 1.00 · 1.01 · 0.94 |
| Q4 | 26.5 M · 357 k · 1,027 kB | 0.99 · 0.99 · 0.96 | 0.97 · 1.04 · 0.97 | 13.3 M · 220 k · 388 kB | 0.98 · 0.99 · 0.90 | 0.99 · 1.00 · 0.91 |
| Q5 | 37.9 M · 386 k · 1,361 kB | 0.98 · 0.99 · 0.97 | 0.95 · 1.02 · 0.97 | 23.8 M · 266 k · 637 kB | 0.98 · 0.98 · 0.94 | 0.99 · 1.00 · 0.94 |
| all | 234 M · 2739 k · 7,556 kB | 0.97 · 0.98 · 0.97 | **0.88 · 1.02 · 0.97** | 149 M · 1530 k · 3,479 kB | 0.99 · 0.98 · 0.95 | **0.99 · 1.00 · 0.95** |

*Supply History 1*

| Query | Cold, `main` | joined | now | Warm, `main` | joined | now |
|---|---:|---:|---:|---:|---:|---:|
| Q1 | 66.5 M · 1065 k · 1,440 kB | 1.07 · 0.97 · 0.85 | 0.73 · 0.93 · 0.61 | 26.7 M · 599 k · 838 kB | 1.00 · 0.98 · 0.77 | 0.95 · 0.98 · 0.76 |
| Q2 | 47.3 M · 717 k · 1,427 kB | 0.96 · 0.96 · 0.85 | 0.77 · 1.02 · 0.68 | 23.0 M · 480 k · 886 kB | 0.96 · 0.97 · 0.78 | 0.96 · 0.98 · 0.78 |
| Q3 | 42.2 M · 568 k · 1,437 kB | 1.01 · 0.96 · 0.85 | 0.73 · 0.90 · 0.61 | 21.2 M · 401 k · 854 kB | 1.00 · 0.97 · 0.78 | 0.94 · 0.95 · 0.77 |
| Q4 | 60.3 M · 677 k · 2,611 kB | 0.98 · 0.98 · 0.88 | 0.83 · 0.96 · 0.83 | 30.3 M · 414 k · 1,396 kB | 0.99 · 0.99 · 0.86 | 1.00 · 1.00 · 0.86 |
| Q5 | 215.8 M · 1841 k · 9,805 kB | 1.00 · 0.98 · 0.92 | 0.38 · 0.71 · 0.46 | 34.5 M · 691 k · 2,748 kB | 0.98 · 0.97 · 0.92 | 0.96 · 0.98 · 0.90 |
| Q6 | 120.0 M · 1146 k · 5,863 kB | 0.95 · 0.98 · 0.95 | 0.40 · 0.77 · 0.68 | 35.4 M · 773 k · 3,063 kB | 0.98 · 0.96 · 0.93 | 0.99 · 0.88 · 0.87 |
| Q7 | 53.0 M · 862 k · 1,117 kB | 1.05 · 0.97 · 0.82 | 0.71 · 0.94 · 0.78 | 25.2 M · 554 k · 909 kB | 0.97 · 0.98 · 0.79 | 0.93 · 0.97 · 0.78 |
| Q8 | 51.9 M · 672 k · 1,795 kB | 0.94 · 0.98 · 0.88 | 0.75 · 1.06 · 1.13 | 28.3 M · 480 k · 1,569 kB | 0.98 · 0.98 · 0.88 | 0.93 · 0.93 · 0.84 |
| Q9 | 65.1 M · 803 k · 2,346 kB | 0.98 · 0.98 · 0.86 | 0.85 · 0.88 · 0.82 | 33.3 M · 517 k · 1,363 kB | 1.11 · 0.99 · 0.85 | 0.99 · 0.98 · 0.84 |
| Q10 | 60.7 M · 758 k · 2,579 kB | 0.97 · 0.95 · 0.89 | 0.88 · 0.98 · 0.86 | 28.8 M · 481 k · 1,654 kB | 0.97 · 0.96 · 0.87 | 0.99 · 0.97 · 0.87 |
| Q11 | 50.9 M · 795 k · 3,578 kB | 0.99 · 0.99 · 0.91 | 0.82 · 1.02 · 0.87 | 38.2 M · 798 k · 3,253 kB | 0.99 · 1.00 · 0.93 | 0.95 · 0.97 · 0.89 |
| Q12 | 54.5 M · 521 k · 2,306 kB | 0.97 · 0.97 · 0.88 | 0.81 · 0.95 · 0.82 | 28.9 M · 325 k · 1,349 kB | 0.99 · 0.99 · 0.86 | 0.99 · 1.05 · 0.86 |
| all | 888 M · 10426 k · 36,309 kB | 0.99 · 0.97 · 0.90 | **0.64 · 0.90 · 0.70** | 354 M · 6512 k · 19,888 kB | 0.99 · 0.98 · 0.88 | **0.97 · 0.97 · 0.86** |

This table has the roots of old revisions in the page cache. Before, the sum was 1.00 warm and Q6 1.09.

**What is above `main` in these stores.** In sum no workload is, neither cold nor warm, neither in instructions nor in allocated bytes; first-level misses are 2 % above for cold ClickBench and JSONBench. Of single queries:

- *Cold, instructions:* none of the 60. Until the checksum was repaired seven queries of ClickBench were, each the first ones after 12 runs: Q0 (1.03), Q4 (1.10), Q8 (1.08), Q12 (1.07), Q16 (1.08), Q32 (1.07) and Q40 (1.11). See
  [The first query of a process](#the-first-query-of-a-process).
- *Cold, allocation:* ClickBench Q24, Q25 and Q26, 1.01 each, and Q36, 1.03; Supply History 1 Q8, 1.13 (see below).
- *Warm, instructions:* ClickBench Q36, by 1 to 2 %, in four counts out of four. The table names more: Q20 (1.04), and Q4, Q31, Q38 and Q39 (1.01 to 1.02). That is the median of four runs, and the runs of one query lie up to 9 % apart on `main` too
  (Q20: 10.65 to 11.65 million). Over all six runs Q20 is at 1.00 to 1.01 in each of five counts, Q38 at 1.00 to 1.01, Q4 at 0.99 to 1.00, Q31 at 0.98 to 0.99 and Q39 at 0.96 to 0.97. Supply History 1 Q4 is at 1.005; Q6 had 1.09 until the repair
  below. Five more are above by less than 1 %.
- *Warm, allocation:* none. Supply History 1 Q6 had 1.01 before the repair below and has 0.87.

**Counted again with the final storage base.** All 28 groups ran once more at `3e9c632fb`, on new stores. Every query has the same answer, and the sums over `main` are the same to 0.01: instructions
0.92, 0.92 and 0.64 cold and 1.00 for all three warm (ClickBench, JSONBench, Supply History 1), first-level misses 1.02, 1.02 and 0.89 cold and 1.00, 0.99 and 1.00 warm, allocation 0.99, 0.97 and 0.70 cold and 0.96, 0.95
and 0.88 warm. Single queries above `main` are of the same kind: cold those that come first in their process, up to 1.10; warm Supply History 1 Q6 (1.10) and Q4 (1.02) and ClickBench Q20 (1.03), and Q19, Q36, Q39, Q40 and
Q4 with 1.02 each. In this run Q24, Q25 and Q26 allocate 1.01 cold, Q36 1.03, Supply History 1 Q8 1.14.

**The first page took all shapes in front of its own.** Before `f984abcfe` the first page of rows after a start brought 0.27 MB (JSONBench) to 0.35 MB (ClickBench) of shapes into memory. A cold query on such a store allocates about 1 MB, so
nearly all queries of the two workloads were above `main`, by 2 to 64 % in allocation and by up to 19 % in instructions, and the sum of JSONBench by 1 %. The loader takes only the shapes now that a page names, and only looks for the end of
those in front of them (FMT-267). The counts above did not show it: they are of stores in which a cold query reads thousands of pages
([post-mortem](postmortems/cold-query-loaded-the-shapes-in-front.md)).

#### Three costs looked at again on 1 January

One attempt at each, on the joined state, against main `aa29328a9`:

- **Supply History 1 Q4, warm** was 0.5 % above main. It is level now, without work of its own, and reads 10 pages where main reads 19: 10.44, 10.65 and 11.20 million instructions in three processes after 300 runs, main 10.42, 10.77 and 10.92. A text here of the same day said 7 % below:
  that was counted after 40 runs, when much was not compiled yet.
- **ClickBench Q36, warm** is 0 to 4 % above main after 300 runs: 4.14, 4.17, 4.27 and 4.35 million instructions, main 4.01, 4.14 and 4.19. 59,000 instructions of it ask the path summary whether a field lies
  below an array. Rule 10 of QRY-208 wants the question, and without it an answer could be wrong, so it stays; 30,000 more read the records of rows that no lane decides.
- These are counts without a collection before each run. With it both sides take 6 million more, in which the JVM walks each compiled method when it is called for the first time after the collection, and the same query is 6 % above main.
- **Loads of records that share no shape** were 4.4 % above main in the top compiler (16.64 against 15.94 million instructions a page) and are 1.8 % above it (16.22 million). The writer looks at the first 64 records now and goes on to 256 only if one of them had a known shape
  (FMT-265). The rest cannot go: that a record shares its shape with no other is known only once its fields were looked up.

#### The first query of a process

Millions of instructions of the thread that runs the query: interpreter + first compiler + top compiler + native code and stubs. Each count is a process of its own, and the caches of the engine are empty
before each run. The compilers and the garbage collector run in threads of their own. *Before* has the checksum of a page in one method, *now* in two:

| Query and run | Main | Before | Now | Now / main |
|---|---|---|---|---:|
| Q4, first | 272 + 218 + 77 + 1869 = **2436** | 278 + 179 + 75 + 1873 = **2406** | 276 + 180 + 76 + 1874 = **2405** | 0.99 |
| Q4, after 12 | 20.4 + 9.8 + 12.2 + 12.4 = **55.0** | 13.7 + 24.6 + 10.2 + 13.0 = **61.6** | 13.7 + 11.7 + 10.5 + 12.7 = **48.7** | 0.89 |
| Q4, after 150 | 1.1 + 3.3 + 12.8 + 12.6 = **29.8** | 1.2 + 3.7 + 10.8 + 13.0 = **28.7** | 1.2 + 3.7 + 10.8 + 14.9 = **30.7** | 1.03 |
| Q8, first | 319 + 252 + 89 + 2030 = **2689** | 324 + 212 + 87 + 2032 = **2655** | 322 + 214 + 88 + 2038 = **2662** | 0.99 |
| Q8, after 12 | 22.6 + 13.2 + 21.9 + 14.9 = **72.6** | 15.9 + 28.1 + 19.6 + 15.5 = **79.1** | 16.0 + 15.2 + 19.9 + 15.3 = **66.3** | 0.91 |
| Q8, after 150 | 1.1 + 3.6 + 22.1 + 13.9 = **40.7** | 1.2 + 4.0 + 19.9 + 16.0 = **41.2** | 1.3 + 4.1 + 19.9 + 16.4 = **41.7** | 1.02 |
| Q16, first | 347 + 295 + 91 + 2034 = **2767** | 353 + 255 + 89 + 2042 = **2740** | 351 + 257 + 90 + 2044 = **2742** | 0.99 |
| Q16, after 12 | 25.1 + 10.7 + 30.9 + 15.6 = **82.3** | 18.5 + 25.6 + 28.9 + 16.7 = **89.6** | 18.4 + 12.6 + 29.3 + 16.8 = **77.1** | 0.94 |
| Q16, after 150 | 3.0 + 3.6 + 31.6 + 15.6 = **53.9** | 3.1 + 4.1 + 29.5 + 17.1 = **53.8** | 3.1 + 4.0 + 29.5 + 17.3 = **54.0** | 1.00 |
| Q40, first | 268 + 213 + 78 + 1986 = **2545** | 275 + 175 + 76 + 1990 = **2515** | 272 + 176 + 76 + 1993 = **2518** | 0.99 |
| Q40, after 12 | 21.6 + 10.8 + 10.1 + 13.5 = **56.0** | 14.9 + 25.8 + 7.9 + 13.8 = **62.3** | 14.8 + 12.8 + 8.2 + 13.5 = **49.3** | 0.88 |
| Q40, after 150 | 1.2 + 3.8 + 10.8 + 13.0 = **28.8** | 1.4 + 4.2 + 8.6 + 15.0 = **29.2** | 1.4 + 4.2 + 8.6 + 14.9 = **29.0** | 1.01 |

- **The first query of a process costs 1 % less than on main.** 73 to 79 % of it is native code, nearly all of that the JVM loading and checking classes. 20 to 23 % are Java in the interpreter and the first compiler, 3 % in the top one. The
  compilers add 7 to 10 billion in their threads on main, and 3 to 10 % less here.
- **The 9 to 12 % that the queries after the first ones cost more were one method.** `SegmentXxh3.hash`, the checksum of a page, was entered once for a page and had its whole loop inside. The JVM hands a method to the top compiler after 5,000
  calls or 40,000 rounds of a loop, which took some hundred pages. Until then its code came from the first compiler, 12 of the 28 million in Q8. The library that main uses calls a small method for each eight bytes, so that one is
  ready after a few pages. The loop calls a method for each word now (`SegmentXxh3.lane`), and the top compiler puts it back into the loop. These queries cost 6 to 12 % less than on main.
- **Nothing lasting is left.** After 150 runs the Java part is below main in each query: 16.6 and 18.1 million for Q4, 26.4 and 27.9 for Q8, 15.0 and 16.8 for Q40. The native part is 1 to 2 million higher. By function that is the JVM
  arming its compiled methods again after the collection that the counting program asks for before each run (`nmethod::oops_do`, `RelocIterator`); what the engine calls in native code is the same. A process that does not collect between two queries does not have it.

**Supply History 1 Q6 warm was 9 to 10 % above main, and it was not the rows.** Q6 asks 25 publications, each in a revision of its own. The page cache takes the root of an index only
under a key that names its revision, and `getTemporalAggregateIndexPage` and `getChangeLogIndexPage` of `NodeStorageEngineReader` were the only two that asked without one. So each run read both roots of all 25
revisions from the file again, and every inner page below them, for these hang on the root. `main` does the same. What was new is the number of inner pages: leaves of at most 4,128 bytes (FMT-604) give nearly every
aggregate tree a second level. Page reads of one run, small store:

| Pages of Q6 warm | Main | Before | Now |
|---|---:|---:|---:|
| Roots of the aggregates | 28 | 28 | 0 |
| Roots of the change log | 27 | 27 | 0 |
| Inner pages of both trees | 35 | 62 | 0 |
| First pages of the files | 3 | 3 | 3 |
| All | 93 | 120 | **3** |

Both roots are asked with their revision now, as all other index roots are. Q8 warm reads 2 pages (24 before, 16 on main). `TemporalAggregateCatchUpWorkBudgetTest.repeatedHistoricalPointsReadNoPage` holds it for the four
versioning types ([post-mortem](postmortems/two-index-roots-were-read-again.md)).

**Supply History 1 Q8 read more pages cold than main, and no longer does.** Q8 needs the parts of all groups. On `main` these are 7 leaves of up to 256 entries and 64 kB each; the joined format cut them into 218 leaves
of at most 4,128 bytes, two chunks of a part. The same store, loaded with other limits, before the reader changed:

| Limit of a leaf | 4,128 | 16,512 | 33,024 | Main |
|---|---:|---:|---:|---:|
| Page reads of Q8 cold | 262 | 80 | 52 | 47 |
| Page reads of Q6 cold | 403 | 345 | 332 | 341 |
| Bytes of the whole store | 3,904,181 | 3,899,693 | 4,146,565 | 6,696,703 |

Three changes took the difference away, none of them in a stored byte's meaning:

- the limit is five chunks, 10,320 bytes, the rule of pull request 1740 (FMT-604). [FORMAT_INTEGRATION.md](FORMAT_INTEGRATION.md#small-aggregate-trees) says what it does to a publication;
- a query that needs all groups goes over the leaves in the order of their places and fetches neighbours with one request (FMT-605), where it took a descent for each group;
- the small pages under a revision root, and the pages that a path summary needs with its names, come with one read each when they lie together (FMT-277). This takes two to ten reads off every query, and is why ClickBench and JSONBench are below main too.

All 60 queries read fewer pages than on main now: [the table](ROW_FORM_COUNTS.md#cold-reads).

**With the first compiler only** (`TieredStopAtLevel=1`), a step that each method goes through before the top compiler has it. It folds no bounds check of a memory
segment and no call of the vector interface, so a loop over bytes costs it many times what it costs in the end. Queries that are not listed were not counted there:

| Query | Main: instructions · L1 · LL | Writer's choice | All pages rows | Slotted |
|---|---:|---:|---:|---:|
| ClickBench Q0 cold | 41.1 M · 222 k · 20 k | 0.43 · 0.83 · 0.89 · **0.47** | – | 0.79 · 0.82 · 1.04 · **0.80** |
| ClickBench Q2 cold | 923.8 M · 1,615 k · 274 k | 0.39 · 0.64 · 0.40 · **0.39** | – | 0.92 · 1.02 · 0.98 · **0.92** |
| ClickBench Q3 cold | 486.1 M · 946 k · 154 k | 0.42 · 0.90 · 0.70 · **0.44** | – | 0.91 · 1.00 · 0.94 · **0.91** |
| ClickBench Q0 warm | 5.6 M · 95 k · 4 k | 1.00 · 1.03 · 1.12 · **1.01** | – | 0.99 · 1.02 · 1.07 · **1.00** |
| ClickBench Q1 warm | 110.9 M · 281 k · 185 k | 0.41 · 0.66 · 0.44 · **0.42** | – | 0.99 · 0.98 · 0.99 · **0.99** |
| ClickBench Q3 warm | 2,209.5 M · 3,520 k · 577 k | 0.03 · 0.06 · 0.10 · **0.03** | – | 0.92 · 1.03 · 1.00 · **0.93** |
| ClickBench Q4 warm | 138.6 M · 736 k · 181 k | 1.09 · 0.93 · 0.81 · **1.05** | – | 1.00 · 0.99 · 0.98 · **0.99** |
| ClickBench Q5 warm | 29.9 M · 193 k · 60 k | 1.02 · 0.82 · 0.82 · **0.98** | – | 0.81 · 1.08 · 1.03 · **0.86** |
| JSONBench Q1 warm | 2,947.7 M · 3,590 k · 1,253 k | 0.49 · 0.45 · 0.67 · **0.50** | – | 0.79 · 0.85 · 1.01 · **0.80** |
| JSONBench Q4 warm | 2,899.4 M · 3,109 k · 1,300 k | 0.44 · 0.47 · 0.66 · **0.45** | – | 0.77 · 0.76 · 0.99 · **0.78** |
| JSONBench Q5 warm | 2,944.1 M · 4,204 k · 1,339 k | 0.44 · 0.39 · 0.66 · **0.45** | – | 0.77 · 0.58 · 0.98 · **0.78** |
| SH1 Q1 warm | 26.9 M · 213 k · 56 k | 1.01 · 0.98 · 0.84 · **0.98** | – | 1.01 · 0.97 · 0.85 · **0.98** |
| SH1 Q3 warm | 27.8 M · 208 k · 51 k | 1.00 · 0.99 · 1.06 · **1.01** | – | 1.01 · 1.00 · 0.90 · **0.99** |
| SH1 Q9 warm | 354.7 M · 857 k · 271 k | 0.98 · 1.02 · 1.00 · **0.98** | – | 0.98 · 1.03 · 1.00 · **0.98** |
| `NUMBERS` `FULL` Q2 cold | 308.6 M · 693 k · 145 k | 0.93 · 1.05 · 1.04 · **0.94** | – | 0.92 · 1.03 · 1.01 · **0.93** |
| `NUMBERS` `DIFFERENTIAL` Q1 cold | 13,922.9 M · 6,393 k · 1,064 k | 0.73 · 0.68 · 0.60 · **0.72** | – | – |
| `NUMBERS` `DIFFERENTIAL` Q2 cold | 301.1 M · 819 k · 139 k | 0.99 · 1.04 · 1.00 · **1.00** | – | 1.02 · 1.07 · 1.01 · **1.02** |
| `NUMBERS` `DIFFERENTIAL` Q3 cold | 13,930.2 M · 6,428 k · 1,064 k | 0.73 · 0.67 · 0.59 · **0.72** | – | 0.86 · 0.88 · 1.00 · **0.86** |
| `NUMBERS` `INCREMENTAL` Q2 cold | 329.6 M · 948 k · 162 k | 0.99 · 1.01 · 0.96 · **0.99** | – | 1.03 · 1.13 · 1.02 · **1.03** |
| `NUMBERS` `SLIDING_SNAPSHOT` Q2 cold | 329.8 M · 979 k · 166 k | 1.00 · 0.98 · 0.95 · **1.00** | – | 1.05 · 1.12 · 1.02 · **1.05** |

Three things of this table are above `main`, and none of them is left when the top compiler is through:

- *Slotted pages of several fragments, `NUMBERS` Q2 cold, 1.02 to 1.05.* It is the checksum of older fragments (FMT-249), which `main` does not have. Function by function, with `SLIDING_SNAPSHOT`: 35.1 million
  instructions are in `SegmentXxh3.hash` and 0 on `main`, while the whole query has 15.8 million more, so the scan itself takes less. With the top compiler the same query is at 0.93, checksums included.
- *ClickBench Q4 warm over rows, 1.05 (9 % more instructions, 7 % fewer first-level and 19 % fewer last-level misses).* The more is in what opens the lanes of a page (`RowLanes.open`, `lane`, `countRows`). The top compiler has it at 0.96.
- *ClickBench Q0 and SH1 Q3 warm, 1.01.* Neither reads a row.

What was above the slotted form before, and what repaired it:

- **ClickBench Q3 cold, 1.44 before.** A page is opened without the places of its values (FMT-272, rule 3). The first cursor that comes to it has them written; a
  scan takes its lanes from what the shape says.
- **ClickBench Q2 cold, 1.15 on the way.** It goes through the pages twice, and the second scan wrote the places of all values of a page, about 900 on a page of wide records. A scan that comes
  back writes 64 now (FMT-279, rule 9), and a body that is read again in the memory of its page does not have its links checked a second time.
- **ClickBench Q5 warm, 1.34 before.** Texts of a path were stored in each row when more than 80 % of them were different, and then the scan
  hashed each. A column has a dictionary now when that takes fewer bits (FMT-278, *Choice*), and the texts of a page are taken from its
  dictionaries once, without the codes of the rows. One dictionary for a path and page that all shapes use was the other way; it needs a place for each path in the
  head of a page and an exception for texts that never repeat, and the smaller steps were enough. With these two it was still 1.09: a store of 30,000 rows with four shapes for each page
  gives a page two texts, so what is done once for a page and a shape counts. A page that a scan has found to be one body with all rows live says so to
  the next one, which then looks for the dictionary only and neither for groups nor for rows; the texts are hashed where they stand, eight bytes at a time, and not copied
  first. The other forms of store are read with the same hash.
- **ClickBench Q0 cold, 0.75 to 4.10 MB before.** The shape table is read where a page names a shape of it, segment by segment, and not when the resource opens.
  The room for loaded shapes is made for those that the first page names, and doubles.
- **JSONBench, 1.06 to 1.10 before.** No scan runs here; each post is walked with a cursor. The repair is the reader's shorter way to bind a row.
- **A store with pages of both forms.** A scan guessed from the page before whether the next one has rows, and read it whole then. The
  read that asks for the columns tells the form now, and the bytes that it read become the page.
- **Pages of several fragments with rows among them.** They were put together before a filter counted in them. With `DIFFERENTIAL` and rows on all pages `NUMBERS` Q2 cost
  1.22 times what it costs on `main`. The first scan reads each fragment in its own form now.
- **A few pages of rows among many slotted ones.** `NUMBERS` with `FULL` has six among 2,404. The filter of each thread took 57 kB for texts, dictionaries and single records
  when it met one, and a filter of numbers uses none of that. It takes room for what the query reads now, and for the rows of a shape instead of 1,024 slots (FMT-279, *Work*).
- **Names in the slotted form.** The kernel that looks up the slots of a name went through the lanes of a vector one by one. It goes from match to match now.

The checksums of older fragments (FMT-249) are part of these counts: about 5.7 million instructions for `NUMBERS` Q2 with `INCREMENTAL`, where each page has several.

**What is above `main` in a table, and why it is not the work of a query:**

- *Allocation of `NUMBERS` with `FULL`, cold, 1.02 to 1.05 (26 to 44 kB of 0.93 to 1.62 MB).* Six pages of 2,404 have rows there. The first of them brings the shapes of the store, about 20 kB,
  once for each opened resource, and no saving on other pages stands against it. The rest is not made by rows: each allocation was recorded, and of the surplus of a warm query, which
  is 0 or 22 kB from process to process, 23 kB are one small buffer for each slotted page (`BitSet.valueOf`), which the compiler of the JVM keeps in one process and removes in another. 8 kB are
  the vectors of `LaneKernels.decode`, which are objects until it is compiled.
- *Allocation of `NUMBERS` with `FULL` when every page is forced to rows, cold, up to 1.14 for the first query.* Only the switch of the tests makes such a store.
- *Cost of `NUMBERS` Q1 and Q3 with `FULL`, 1.04 to 1.06.* The queries in front of a count are few there, so the code for the six pages of rows still runs in the interpreter. After
  600 queries in front the costs of Q1, Q2 and Q3 are 1.006, 0.998 and 1.005 of `main`, the mean of six runs, which is inside what two runs differ by.
- *Queries that cost little, as ClickBench Q0 warm (8.6 to 9.2 million) and SH1 Q7 warm (22 to 24 million), 1.06 and 1.04.* Neither reads a row. One count of the same program differs by as much. Over four processes
  with rows and five of `main` ClickBench Q0 is at 1.01 by the smallest run of each process and at 0.98 by the median of its runs, SH1 Q7 at 1.02 and 1.01. The instructions of SH1 Q7 alone go from 14.5 to 15.6 million
  between processes, on either side.

ClickBench Q5 warm is at 0.99 by the smallest run and at 0.87 by the median, over four processes on each side. It has 1.2 times the instructions of `main`, 0.87 times the first-level misses and 0.72 times the
last-level misses.

**What a filter of several fields still does more than it has to.** The few records that no lane decides, which are those cut by the end of a page, are read through `collectColumns`, and that looks for the
name in the whole page: 47,000 words for 6,000 records. It is far below what `main` does for the same query, so it was left.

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

| texts of packed columns, if there are any | each different text at the distance of its column, which is the longest text, and one byte more if the texts have different lengths; 16 more for each column of numbers |

A page of up to 256 KiB is a page frame. A larger one is a slab of whole 4 KiB, because the allocator would confine it to one thread
([post-mortem](postmortems/row-page-larger-than-a-frame.md)).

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

**When a page falls back (question 3).** The design said: when page and new shapes together are not 10 % smaller. The tenth is gone
([below](#why-no-tenth-has-to-be-saved)); the shapes still have to pay for themselves. Taken page by page such a rule shuts out its own benefit. A ClickBench page holds ten rows. Its shapes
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
| A row page has its texts as they were before FSST | Compressed texts in rows need the symbol table on the page or in the resource, and a second way to read each text. Bit 0 of the text descriptor is reserved for it. See [FSST and rows](#fsst-and-rows) |
| The eight bytes behind the body are not stored | Storing them costs 0.3 MB for SH1 100k and saves a copy when a page is read into memory of its exact size |
| A record that is not exactly what the writer gives keeps its page slotted | Bringing it into the usual form would change stored bytes without an order to do so |
| Working memory for the largest body is taken at once | Growing in steps needs a check in front of each field. The price is about 180 kB for each thread that encodes |

### Choices of the reader

| Choice | Other choice and its price |
|---|---|
| One page class with two forms inside; a row page is asked for only where the slotted frame is absent | A second class: every call on a page gets a second receiver, so today's reads would pay for a form that they do not use |
| All links of a page are checked when it is opened (FMT-268), and a link is computed when somebody asks for it. A damaged link then refuses the page and not one move | *At the move*, as first built: a damaged link fails only the moves to its record, and the page stays readable; but each move pays for five links, 33 to 286 instructions, whether anybody asks or not. The check and the count of equal rows cost about 96,000 instructions when a page of a store is opened |
| The cursor has no view of a record before somebody asks for a node: links, name, path and values come from the row | A view at each move: 46 to 59 instructions more, and a call through the interface of the views |
| An opened run says how many rows behind it are the same but for their place, so the step to the next row reads nothing | A lookup for each row: about 75 instructions, once for each object of a list |
| One `RowRecord` for each cursor, which the views share; a view that is asked after the cursor went on finds its record again, or fails if the page was left | One for each view: no such case, but the place of the row would be read again for each kind |
| A copy of a record in a read transaction reads its page when it is asked, checks that the page is still there, and fails if not | *Everything at once*, as built before: a copy is free of the page from the start, and code that forgets `unbind()` works. It costs about 300 instructions more with `SLIDING_SNAPSHOT` and 420 with `FULL` at a random key, more than the slotted form. *Holding the page:* no copy ever fails, but nobody says when a copy is done, so pages would stay in memory. *Its own bytes:* nearly the price of everything at once, see [the copy at a random key](#the-copy-at-a-random-key) |
| A write transaction still gets copies that have everything | Late copies there too: each is unbound at once, so the work is the same and is done twice in part. The axes of a write transaction would read four times as many longs of the page |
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
| A text without a dictionary on its page is hashed or compared for each row | A dictionary made by the reader, for each page and query |
| A plain column has a dictionary when that takes fewer bits (FMT-278), where own texts count with the mean bytes of texts for each row | *Only when the different texts take at most 80 % of all*, as before: ClickBench is 1.7 % larger, and Q5 reads more rows. *The exact width of the ends of own texts*: it depends on what the other columns take, so all choices would have to be tried together |
| The texts of a path are taken from its dictionary, without a row, when the page is one body with all rows live | Reading the codes of all rows: the same answer, and needed for a page with removed records |
| A count of different texts hashes eight bytes at a time and mixes all 64 bits after each step (`TextHash`) | *One byte at a time* (FNV), as before: four times the steps, and a copy of each text. *One multiplication for each step*, as tried first: a change of the highest bits of two bytes can give the same number, found by a test over all pairs of bits |
| A loaded page remembers that a scan found all of its rows live | The rows are counted for each scan, about 100 instructions for each shape of a page |
| The writer counts the bits of both forms of a text column at each commit (see [what the rule costs](#what-the-rule-for-dictionaries-costs-a-commit)) | The share of different texts, which it knows without counting: Q5 of ClickBench stays at 1.34 |
| A scan that comes back to a page writes 64 places beside those that it needs (FMT-279, rule 9) | *All places at the second scan*, as built for a while: a query of two passes over wide records pays for a page that nobody reads again, 1.15 of `main` for ClickBench Q2 cold. *None until a cursor comes*: each warm scan of such a page reads its body again, about 28 million instructions for 620 pages |
| A thread takes room for the values of a page when a query needs it (FMT-279, *Work*) | All room at the first page of rows: 57 kB for each thread that meets one |
| A scan asks each page for its columns, and a page of rows is opened from the bytes that this read (FMT-279, *Work*) | *A guess by the pages before*, as built for a while: no hand-over in the reader, but in a store with pages of both forms every wrong guess reads a page twice, or a slotted page whole for one column. *The form in the reference:* a bit for each page, in a structure that all pages use |
| The first scan with a filter on one field reads the fragments of a page as they are; the page is put together for the one that comes back | *Putting it together at once*, as before: 99.2 instead of 62.6 million cost for `NUMBERS` with rows and `DIFFERENTIAL`. *Never putting it together:* each warm scan would pay for all fragments again. *Columns made of small fragments of rows*, as built for a while: 104.3 instead of 81.2 where the writer chooses the form. *A writer that keeps a chain in one form:* it would have to give up rows for small changes, which are where they save most |
| Such a fragment is opened without the blocks that find the record of a slot | One way to open a page: 1,500 instructions and 15 first-level misses more for each fragment |
| The room for loaded shapes doubles, up to an estimate for the whole table | *The estimate at once*, as built for a while: a query that needs few shapes allocated 0.6 MB more, once for each opened resource. A query that needs all of them copies each once or twice now. A writer needs all and takes the estimate |
| No columns of a row page are read without the page | A read of single parts of a row page would need their places in the reference. A cold scan of one field over a slotted store loads less of each page |
| The difference of two revisions compares two records field by field, also a row with a slotted record; only compressed texts and overflow values are read | Comparing images of records, as before: a page of rows would make its slotted form for it |

### What the rule for dictionaries costs a commit

The same commits with the rule before and with the new one, C1 only, the smallest of the runs. A commit changes one field of each of so many records.

| Store | Records | Bytes per commit | Allocated | Instructions |
|---|---:|---:|---:|---:|
| orders | 1 | 6,803 → 6,803 | | 25.6 → 25.7 M |
| | 200 | 401,070 → 391,753 | 7.01 → 6.98 MB | 3,353 → 3,367 M |
| | 5,000 | 1,048,171 → 1,037,401 | 27.65 → 27.49 MB | 3,499 → 3,516 M |
| ClickBench | 1 | 15,147 → 15,091 | | 59.9 → 59.9 M |
| | 200 | 555,618 → 545,514 | 5.53 → 5.44 MB | 4,359 → 4,358 M |
| | 5,000 | | | 67,647 → 67,592 M |
| JSONBench | 1 | 23,824 → 23,824 | | 61.2 → 61.1 M |
| | 200 | 566,775 → 565,468 | 11.23 → 11.41 MB | 2,455 → 2,462 M |

No commit is larger. Orders pay up to 0.5 % more instructions, which is inside what two runs of the same program differ by (3 %). JSONBench with 5,000 records and commits that insert were not counted.
Whole stores are 0 to 2.8 % smaller.

### After a restart

What declined pages would have saved is kept in memory only. After a restart, and for each new
opening of a resource, these accounts are empty. Then the first pages with new shapes are declined again until the shapes
have paid, so some pages are stored in the slotted form that would have been rows in one
long session. Shapes that are in the table stay known, and pages that use only those are rows at once.
**The choice of a form never changes an answer:** both forms give back the same records, and any mixture
of them in a tree and in a chain of fragments reads the same (FMT-272, rules 1 and 6). The histories run
with a random choice for each page (`MIXED`) for this reason. A store written twice can therefore differ in
bytes but not in content.

### The writer's choices are accepted

The project owner accepted these choices of the writer on 2026-12-29 as they stand: the form of a new page is guessed first, a bound takes the
place of the exact size, a page stays slotted in memory after a commit, spilled pages have shape numbers of their own, and shapes with a
varying type are not built. [Choices of the writer](#choices-of-the-writer) has the price of each other way.

### For the session of the reader: what the writer changed

The branch of the reader was merged at `9a183c91b`. In code that reads, its decisions stand; in code that writes, those of the writer.
Whoever goes on with the reader takes this branch first. It differs from the reader's own branch in these points:

- **No switch.** `RowPagesInStores`, `RowPagesSwitch` and `NodeStorageEngineWriter.STORAGE_OF_TESTS` are gone, for the writer chooses
  the form itself. A test that needs one form asks for it: `ForcedForms.rows()`, `ForcedForms.slotted()` or
  `ForcedForms.on(choice)` ([Forms that a test chooses](#forms-that-a-test-chooses)). A test whose subject is the slotted form has
  `@SlottedPages("why")`. `MergedPageFieldColumnConformanceTest` got it, because the writer stores its pages as rows.
- **`withDamagedLink(pageKey, image, shapes)`** moved to `ForcedForms` unchanged.
- **The shapes of a page depend on its reference.** `NodeStorageEngineReader.shapesOfPage(reference)` takes the place of
  `shapesOfPages()`: a page that a transaction has spilled has shape numbers of its own ([Pages that are spilled](#pages-that-are-spilled)).
- **`VersioningType.requireCompleteChain`** asks for the window before `mergeRows`; the condition on the type is in it.
- **A record that `lookupRecordOfRows` and `getValue(page, key)` give is free of its page** through the reader's `freeOfPage`, also when it
  comes from the slotted fragment beside the rows. The writer's `withoutPage` is left for the slotted form only.
- **FMT-272, rule 8** has the reader's text and one sentence more, about a page that is given back before the record is used.

### The lean page lookup on pages of rows

The lean page lookup of a cursor ([CURSOR_PAGE_LOOKUP.md](CURSOR_PAGE_LOOKUP.md), merged at `4e662aa80`) and the cursor on rows are one now:

- **One place changes pages: `AbstractNodeReadOnlyTrx.moveToOtherPage`.** It gets the page with a guard from `acquireDocumentPage` and asks it for
  its rows. With rows `moveOnRows` binds the record, else `bindRecord`. Their three outcomes are the same, `RECORD_BOUND`, `RECORD_ABSENT` and
  `RECORD_NOT_INLINE`. The old page is given back last, so a move that fails leaves the cursor and its row as they are.
- **A move inside a page asks for one form only.** A held page of rows has `ROWS` for its key, so the comparison of the page key that every move
  makes sends it to `moveFromRows`. A move on slots does not ask for rows.
- **A write cursor makes slots.** `bindRecord` takes `getSlottedPage()`, which expands a page of rows. `RowCursorConformanceTest` counts expanded pages and
  fails if a read-only cursor comes there with rows.
- **The guards have no object.** `NodeStorageEngineReader.guardedRows` belongs to `guardedPage`; whoever gives the page up forgets the rows.
- **The first record.** A new cursor stands on the row of the document root and holds its page, as it does with slots. Before the merge it kept a late copy
  of the root, whose page nobody held.
- **A record in an overflow page of the page that is held** is read as an object at once. The reader looked for the page again before.
- **`acquireDocumentPage` takes the short way of the reader to a page in memory** (`documentPageReferenceInMemory`) before the long one. The other choice is the long
  way each time, which was measured against `main` as it is; it asks for each indirect page through the page cache.
- `lookupSlotWithGuard` and `lookupSlotOrCached` are gone, and with them two tests of the reader that asked only `lookupSlotOrCached`. No code of the product called it.

### The scans on packed columns

The scans were written before the packed columns, and the packed columns before the places of values were written late. Both hold together now:

- **The texts of a packed column are written with the places of its values.** Opening a page only says where the texts will be. The first cursor that needs a
  value has all of them written; a scan that wants one lane has the texts of that column written, a dictionary once and not once for each shape. Two threads
  that come at the same time write the same bytes. The other choice is to write all texts when a page is opened. A scan of one column would pay for all others then.
- **A merge copies the bodies and leaves room for the texts.** It copied the texts too when they were written at opening. The merged page writes its own.
- **A number that leaves the range of a number** is refused when the texts are written, each time that somebody asks, and no longer at opening. FMT-278 lists it among what is
  refused when a value is read.
- **`RowLanes` knows packed columns.** A lane of texts gives their places behind the body, with the codes of the dictionary where there is one. A lane of
  decimal numbers has no bytes: what `textOfCode`, `textOfRow` and `ownTexts` give for it is the code, and only `decimal` and `numberOf` understand it.
- **`RowComparison` and `RowSlots`** ask first whether a number is packed. The bytes of a packed number are written to the side to compare them.

### For the sessions whose branches are part of this one

This branch puts the row form together as one change. It has the reader (`464892f9d`), the packed columns (`c03ce3c20`), the scans (`c53b2bd23`), the
joined format with main (`43d70d7c9`), the storage base (`0e82d8041`, see [STORAGE_BASE.md](STORAGE_BASE.md)) and the lean lookup of pages (`ce6dd39de`). Whoever goes on with one of them takes this branch first. What is different here:

- **Reader.** Its tables of counts stand; those of the writer for the same reads are gone. The test of the slot lookup that no longer exists was not taken over.
- **Scans.** The requirement of the scans is FMT-279 here; its number on the branch belongs to the value page. `RowLanes.textsOfPage` opens packed columns:
  a lane without a dictionary gives its own texts, and a dictionary that several shapes share is gone through once. `RowPage.isOfOneShape` had no user left and is gone, with its test.
- **Packed columns.** The page writes their texts out with the places of the values, when the first reader needs one, and not when it is opened (FMT-272, rule 3). `RowPage` keeps the leaner fields of the reader, without `pageKey` and `lanesAt`. The reads of `PackedTexts` are counted by `RowFormDiagnostics`.
- **Storage base.** A row page has the checksums of its older fragments as every page with fragments (FMT-249, flag `0x40`): in the image, in its size, and in the
  smallest size of the slotted form that the choice compares with. A page that a transaction has spilled is refused if its list does not fit its reference, before it is written.
  Its references of overflow pages have the form of all others (FMT-249): frame numbers of one width, the smallest that has them all, and CRC32C checksums of four bytes. A row page with one
  reference and its checksum is 9 bytes shorter than before in a file below 512 KB, and 7 in one below 32 GB.
  Where a reader takes the fragments of a page one by one, the head comes first, because it has the checksums of the others. A reader that takes columns alone began with the
  oldest one until then. For a page whose head is slotted and whose oldest fragment is one of rows it now reads the columns of the head for nothing. The other choice is to read the
  oldest fragment unchecked and compare it when the head is there; a damaged fragment would be opened before anybody knows.
- **Tests.** Tests that ask whether slotted columns answered a page have `@SlottedPages`: twelve more in eight classes of `sirix-query`. Their answers do not depend on it.
  `CursorPageGuardTest` asks for a name last: names leave the cache with their database since main's repair of truncated names, and the first name then reads another page.

What whoever goes on after the scans of 30 December has to know:

- `Reader.readRegionsOnly` has a form with a function that takes a page of rows. A reader that does not know it returns columns and refuses rows, as before.
- `NodeStorageEngineReader.getRecordPageFragmentRegions(key, mask, rowsToo)` gives the fragments of a page as they are. `RegionsOnlyPage.rows()` is `null` for a fragment with columns.
  The page of a fragment of rows has no blocks (`openRowsForScan`): it answers `RowLanes` and nothing that asks for one slot.
- `PageReference.setFragmentsScanned()` remembers that one scan went through the fragments, `takeFragmentsScanned()` asks for it once. The next one puts the page together. The bit is not stored.
- `ShapeStore.has` is the only way to ask whether a shape is loaded. A larger store shares the directory with the smaller one, so an entry in the directory is not enough: the smaller
  one has no room for the shape that made it grow.
- `ShapeTable.complete` is for the writer. It takes the room for all shapes at once.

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
touched has a task of its own. The runs of this part left out one length of text, because a writer misread a text of 1,009 to 1,014 bytes on
the base they ran on. Main repaired that (#1682). Since the merge of the joined format branch the histories have texts of every length.

The same with row pages in the store, which the reader reads. Each setting runs twice: once in the slotted form, and once with
every page as rows that can be (1 and 3 revisions to restore) or with a random choice for each page and revision (2 and 8).
In the first three runs that choice was not random: it took the first value of `java.util.Random`, which is the same for seeds that follow each
other, so nearly every page had one form in all its revisions
([write-up](postmortems/histories-that-never-mixed.md)). The runs after them mix both forms in one chain.

| Run | Seeds | Histories | Revisions | Crashes | Complete reads of a revision | Row pages, slotted pages | Time |
|---|---|---:|---:|---:|---:|---:|---:|
| default suite | 1 | 76 | 653 | 384 | 9,548 | 487, 500 | 75 s |
| long runs | 2 to 51 | 3,800 | 33,875 | 87,626 | 746,993 | 18,826, 32,605 | 41 min |
| again, after the last change of the first reader | 201 to 212 | 912 | 7,890 | 21,024 | 178,506 | 5,081, 6,512 | 6.7 min |
| both forms in one chain, at `9ac0fa35` | 401 to 440 | 3,040 | 27,116 | 69,648 | 594,544 | 16,204, 25,216 | 41 min, two processes |
| the same again, at `1aa1fd87`, before the late copies | 401 to 440 | 3,040 | 27,116 | 69,648 | 594,544 | 16,204, 25,216 | 21 min, two processes |
| with late copies and texts of every length, at `de26e0fa`, the last change of the code | 401 to 440 | 3,040 | 27,116 | 69,648 | 594,544 | 15,979, 25,441 | 18 min, two processes |
| both forms in one chain, with the storage base and the cheaper updates; product code of `468fa46f4` | 2001 to 2060 | 11,520 | 103,154 | 343,084 | 2,653,375 | 275,542, 119,792 | two processes |
| the same with FMT-504, FMT-505 and FMT-506; product code of `97aaf66fd` | 3001 to 3060 | 11,520 | 101,961 | 337,452 | 2,626,466 | 267,360, 116,605 | up to four processes |

No difference from the model was found. In the last run 45,147 of the 119,439 chains that have more than one fragment had both forms in them. The operations of the next part ran beside it with seeds 3001 to 3040:
1,920 histories, 480 for each versioning type, with 24,968 chains of more than one fragment, 16,028 of them in both forms (`INCREMENTAL` 6,360 of 9,544, `SLIDING_SNAPSHOT` 6,500 of 9,060, `DIFFERENTIAL` 3,168 of 6,364; `FULL` has no chains).
It ran through without a stop.

In the run before, 45,551 of 124,023 chains had both forms, and its operations ran with seeds 2001 to 2040:
1,920 histories, 480 for each versioning type, with 24,216 chains of more than one fragment, 15,164 of them in both forms (`INCREMENTAL` 6,192 of 9,176, `SLIDING_SNAPSHOT` 5,796 of 8,424, `DIFFERENTIAL` 3,176 of 6,616; `FULL` has no chains).

The run with seeds 2001 to 2060 stopped twice, and both times the test was wrong, not the store; the seeds were then run again and passed:

- Seed 2028 (`DIFFERENTIAL`, 3 revisions to restore, both forms, one writer): the count of the chains asked for the fragments of a page whose records one transaction had made and removed. Such a page has no reference. The helper now accepts that only if the revision has no node of this page.
- Seed 2012 (`FULL`, 8 revisions to restore): the test of differences wanted one where a float 1.5 had become a decimal 1.50. Two numbers with one decimal value are no difference (`JAPI-307`), on main too. The test now compares as the rule does.

The log of a long run has errors of `JsonDiffSidecar`, for two reasons. A power loss can leave half of a file of update diffs. And the strict reader of Gson 2.14 refuses some numbers that are valid JSON and that the histories contain: those of 1,024 characters and more, and whole numbers like 10^65, whose first digits are a multiple of 2^64.
Such a file is a cache next to the store: its reader refuses it, and the difference is computed from the revisions. Main has the same code.

### Every operation on chains that have both forms

With `Form.MIXED` each page gets its form at random in each revision, so a reader joins fragments of both. What compares with the model or with a slotted store there, for each versioning type; 2, 3 and 8 revisions to restore in the new tests of the store, 1, 2, 3 and 8 in `ModelHistoryConformanceTest`:

| Operation | `FULL` | `INCREMENTAL` | `DIFFERENTIAL` | `SLIDING_SNAPSHOT` | Test |
|---|:-:|:-:|:-:|:-:|---|
| One record of a row changed | yes | yes | yes | yes | `ModelHistoryConformanceTest`, `MixedFormOperationsConformanceTest` |
| All records of a row changed | yes | yes | yes | yes | `MixedFormOperationsConformanceTest` (new) |
| A record added to or removed from a row | yes | yes | yes | yes | both |
| A whole row removed | yes | yes | yes | yes | both, counted in the second |
| A node key used again after a truncation | yes | yes | yes | yes | `MixedFormOperationsConformanceTest` (new; counted) |
| A move | yes | yes | yes | yes | both |
| `truncateTo` and `revertTo`, each with new commits behind it | yes | yes | yes | yes | both; the second has both in every history |
| A page flushed in the middle of a transaction and changed again | yes | yes | yes | yes | both, `SpilledRowPagesConformanceTest` |
| The history of one node over the revisions, on every time axis | yes | yes | yes | yes | `MixedFormOperationsConformanceTest#theHistoryOfEachNodeIsThatOfTheModel` (new) |
| The differences of two revisions | yes | yes | yes | yes | `#theDifferencesOfTwoRevisionsAreThoseOfTheModelAndOfASlottedStore` (new) |
| A scan of columns, with and without a projection | yes | yes | yes | yes | `RowPageQueryConformanceTest#scansOfChainsInBothFormsAnswerAsTheModel` (new), `RowScanValuesConformanceTest` |
| An index built from such pages | yes | yes | yes | yes | `#indexesThatAreBuiltFromSuchPagesFindWhatTheModelHas` (new) |
| A backup and its restore | yes | yes | yes | yes | `#aRestoredBackupHasEveryRevision` (new) |

`FULL` has no chain: each page is one image, and only the revisions of a page differ in their form. A node key is given away again only after a truncation; a key that was removed and never truncated is not used twice, in both forms.

What the default run has in it, seeds 1 and 2, 24 histories for each versioning type:

| | `FULL` | `INCREMENTAL` | `DIFFERENTIAL` | `SLIDING_SNAPSHOT` |
|---|---:|---:|---:|---:|
| Pages made of more than one fragment, in all revisions | 0 | 552 | 512 | 336 |
| of these with both forms in them | 0 | 352 | 236 | 248 |
| Whole rows changed, moves, records removed with all below | 192, 113, 102 | 192, 63, 119 | 192, 46, 98 | 192, 110, 56 |
| Truncations, reverts, rollbacks, pages flushed in between | 24, 36, 20, 264 | 24, 44, 12, 56 | 24, 36, 12, 241 | 24, 44, 32, 159 |
| Node keys used again | 56 | 32 | 44 | 84 |
| Histories of a node, differences of two revisions | 1,974, 378 | 6,717, 352 | 9,067, 399 | 3,170, 273 |
| Indexes built late, backups restored | 24, 6 | 24, 6 | 24, 6 | 24, 6 |

**All tests with rows.** The tests of `sirix-core` and `sirix-query` ran with a storage that writes every page as rows that can be one, for the first
reader and again for the late copies at `de26e0fa`: 21,396 tests, of which 242 failed and none with a wrong answer. In `sirix-query` they are the same 49 as
with the first reader. No test was told that the page of a copy was given back, so nothing in the product keeps a copy longer than its page. Those that failed

- ask for bytes, counts or frames of the slotted form, or that a scan is served from columns;
- need a process or options of their own, as the allocation tests do;
- throw the switch for rows themselves (`ModelHistoryConformanceTest`, `RowCursorConformanceTest`). The other crash tests ran again without the first of these.

One of them, `OwnedRecordPageChecksumConformanceTest`, looked for damaged fragments among slotted pages only. It takes both forms now, and a
damaged fragment of rows is refused as well. The 89 classes of `io.sirix.index.hot` did not run in this way.

**The suites as they are,** with Error Prone, on the code of `de26e0fa`:

| Suite | Tests | Failures | Cause |
|---|---:|---:|---|
| `sirix-core` | 26,549 | 3 | two for the kinds and flags of the row form that `spec/FMT-corpus-inventory.md` did not list; one allocation test of this branch that ran beside mocks. All three are repaired and pass |
| `sirix-query` | 6,581 | 13 | none of this branch, see below |

- Ten tests of `jn:load` fail when Brackit's class `JSONFun` is initialized before the functions of SirixDB: its own `jn:load` with three
  arguments then wins. A program of ten lines shows the same on `143e8279e` without this branch. It came up because the suite was divided into two processes here. The
  query module belongs to another branch, so it is not repaired here.
- Three tests of `MainTest` leave databases in `build/sirix-data` and fail when they run a second time in the same directory. They pass in a clean one.

`PartialGroupAggregationTest`, `GroupTableSpillPassPlanTest` and `JacksonJsonShredderTest` need more memory than the machine has beside the suite and run alone.

Scans have histories of their own (`RowScanValuesConformanceTest`): 900 objects with ten fields that hold every class of value,
several classes in one field, overflow values and gaps; then four revisions that change, remove and append. 1,280
queries, which are filters, aggregates, groups and sorted scans, have to give the answers of the store in the slotted form, and may expand no page.
The suite runs one history for each versioning type, and `-Dsirix.rowform.scanHistories=N` runs N. A run of 25 each, on stores
with rows everywhere and with a mixture of both forms, found no difference.

### Whole stores with every index kind

`WholeFormatHistoryDifferentialTest` compares every revision of random histories with a plain model: the document, the name, path, value,
valid-time, projection and vector indexes, the temporal aggregates, the change log and the revisions of single records, for the four
versioning types with windows of 1, 2, 3 and 8, with reverts, truncates, rollbacks and reopened databases. Its records have eight more fields now: letters and
numbers as texts, decimals, each once with values that differ and once with three that repeat, and a text that is now and then too long for its page. Scans compare each of them.

Nothing chooses a form for these stores. At the end `StoredForms`, the scanner of the corpus, reads the stored bytes, and the test fails unless the store has slotted
pages, row pages, a shape table, overflow texts and all nine forms of a text column. A store whose records have order labels has
all of them too, since a row page holds labels (FMT-262). `-Dsirix.history.seed=N` gives other histories.

### The last proof, with the storage base and its account of large values

At `1a4834890`, with new seeds from 830001 on; each line of the table is one or more processes with a heap of 1.5 to 2 GB. The product code of the row form is the same on the head,
but for a method of `ShapeStore` that a test can call now.

| Histories | Processes | Tests | Failed |
|---|---:|---:|---:|
| `WholeFormatHistoryDifferentialTest`: every index kind, four versioning types | 10 | 160 | 0 |
| `StoredHistoryDifferentialTest`, `StoredValueHistoryDifferentialTest`, `StoredXmlHistoryTest`, one of the processes with 300 records and 15 steps | 5 | 280 | 0 |
| `StoredHistoryPowerLossTest`, three power losses for each history | 2 | 128 | 0 |
| `RowScanValuesConformanceTest` with 12 histories: scans against the model | 1 | 4 | 0 |
| `ModelHistoryConformanceTest`: each form of a page, 1 to 8 revisions to restore, power loss at every write | 12 | 2,316 | 0 |

Two of the 30 processes failed first, both because the test had asked for something that its random input did not have ([write-up](postmortems/history-without-a-large-text.md)); every
revision was equal to the model in both. The inputs were repaired, and the two ran again with the same seeds.

At `3b71c9272` seven of these processes ran once more with a limit of 12,000 bytes for the large values that stay in memory (MEM-204), so that they leave it all the time: 594 tests, none failed.
Large values were given up 780,535 times and read again, and at the end no byte was charged that no page held.

**With the final storage base**, on the code of `3e9c632fb`, with new seeds from 910001 on.

| Histories | Processes | Tests | Failed |
|---|---:|---:|---:|
| `WholeFormatHistoryDifferentialTest`: every index kind, four versioning types | 10 | 160 | 0 |
| `StoredHistoryDifferentialTest`, `StoredValueHistoryDifferentialTest`, `StoredXmlHistoryTest`, one of the processes with 300 records and 15 steps | 5 | 280 | 0 |
| `StoredHistoryPowerLossTest`, three power losses for each history | 2 | 128 | 0 |
| `RowScanValuesConformanceTest` with 12 histories: scans against the model | 1 | 4 | 0 |
| `ModelHistoryConformanceTest`: each form of a page, 1 to 8 revisions to restore, power loss at every write | 12 | 2,316 | 0 |
| The simulations of a crash that run only with `-Dsirix.crash.run=true`: `CrashRecoveryInjectionTest`, `PowerLossSimulationTest`, `FlushPowerLossSimulationTest`, `DescendantCountRecoveryConformanceTest`, `DerivedIndexCrashRecoveryTest` | 5 | 40 | 0 |

Two tests of `DescendantCountRecoveryConformanceTest` were skipped: they wait for a step of the counts (TXN-906) that is planned and not built, on `main` too.

**With the last changes of the writer** (the choice without the tenth, the checksum loop, the index roots), on the code of `c978608d0`, with new seeds from 930001 on: the same 35 processes with the same numbers of tests, 2,928 in all, none
failed, the same two skipped. At `29f3ed63d`, which goes through the references of a page once (the last change of product code), the 35 ran again with new seeds from 940001 on: 2,928 tests, none failed.

**On the joined state** (the joined format, the storage base and the joined repairs), on the code of `e4ac0b52d`, with new seeds from 980001 on.

| Histories | Processes | Tests | Failed |
|---|---:|---:|---:|
| `WholeFormatHistoryDifferentialTest`: every index kind, four versioning types | 10 | 160 | 0 |
| `StoredHistoryDifferentialTest`, `StoredValueHistoryDifferentialTest`, `StoredXmlHistoryTest`, one of the processes with 300 records and 15 steps | 5 | 280 | 0 |
| `StoredHistoryPowerLossTest`, three power losses for each history | 2 | 128 | 0 |
| `RowScanValuesConformanceTest` with 12 histories: scans against the model | 1 | 4 | 0 |
| `ModelHistoryConformanceTest`: each form of a page, 1 to 8 revisions to restore, power loss at every write | 12 | 2,316 | 6, see below |
| With `-Dsirix.crash.run=true`: the five simulations of the table above, `BulkLoadCrashTest` and `RemovalPowerLossTest`, at `5934684a1` and later | 7 | 82 | 0 |

The 6 were a fault of the test, and no revision was lost. The history truncates in its last step; when that removed nothing and nothing had been written yet, it went on with a change, which a transaction refuses between a truncation and its
rollback (TXN-404, a rule of the joined repairs). It rolls back first now, and both processes passed with the same seeds, 980306 and 980312.

Two earlier rounds stopped when a merge changed the code, without a failure: 19 of the processes at `085304aa6` (seeds from 950001), 15 at `9efae71ad` (from 960001).

`WarmCachesAgainstAFreshProcessPropertyTest` of the joined repairs compares what a process with warm caches answers after a truncation with a fresh one. It runs with row pages as well as with the writer's choice now.

**On the joined state as it is now**, with the last merges of the joined repairs and of pull request 1740 (five chunks as the limit of a leaf), on the code of `d3988b29e`, with new seeds from 991101 on.

| Histories | Processes | Tests | Failed |
|---|---:|---:|---:|
| `WholeFormatHistoryDifferentialTest`: every index kind, four versioning types | 10 | 160 | 0 |
| `StoredHistoryDifferentialTest`, `StoredValueHistoryDifferentialTest`, `StoredXmlHistoryTest`, one of the processes with 300 records and 15 steps | 5 | 280 | 0 |
| `StoredHistoryPowerLossTest`, one power loss for each history and six seeds: a loss at every write and sync | 6 | 384 | 0 |
| `RowScanValuesConformanceTest` with 12 histories: scans against the model | 1 | 4 | 0 |
| `ModelHistoryConformanceTest`: each form of a page, 1 to 8 revisions to restore, power loss at every write | 12 | 2,316 | 0 |
| With `-Dsirix.crash.run=true`: the seven simulations of the table above | 7 | 82 | 1, see below |

The one was a fault of the test. `BulkLoadCrashTest` kills a load and expected the one revision that was there before. With a timer of 20 ms the transaction may commit before the load begins, and on the busy machine it did: a revision with nothing in it.
Every revision is read now, and none may hold a part of the load. It passes, also with a pause that lets the timer fire seven times.

The whole suites at the same state found one fault of the joined format, in a check and not in what is stored: [a log key of another generation](postmortems/a-log-key-of-another-generation.md), repaired in `52a5f9aec`.
With that repair, at `ea76f864a`, a part ran again with new seeds from 992101 on: every index kind (10 processes), the differential histories (4), power loss at every write (3) and scans (1). 838 tests, none failed.

**With the repair of the reads of a time, pull request 1746 and the reserved values**, on the code of `468fa46f4`, the last change of product code, with new seeds from 992201 on: all 37 processes of the table above, with two seeds and three power losses each for `StoredHistoryPowerLossTest`.
2,970 tests, none failed and none skipped. The long run with both forms in one chain ran on the same code ([numbers](#proof-that-nothing-is-lost)).

**With FMT-504, FMT-505 and FMT-506.** The maintainer has decided that the two XML repairs go into 1.0. They and the flag of a repeated member name came with the joined repairs at `38159d7d4f`. The look
for a repeated name reads the records of a transaction's pages in their slots. That is right here, too, because a transaction takes the rows of a page into slots before it changes it; an assertion says so, and the tests of
the flag, of its work budget and of the queries over repeated names run with both forms.

On this code, `97aaf66fd`, all 37 processes of the table above ran again with new seeds from 993301 on: 3,002 tests, none failed and none skipped. Before them ran the whole suites ([results](#the-suites-on-the-final-code)) and the long run with seeds 3001 to 3060.

### Forms that a test chooses

The histories run with the writer's own choice, and with the slotted form, the row form or a random one of both forced
for each page. `ForcedForms` of the tests puts a `DocumentPageForms.Rule` into a package-private field, which is `null`
outside tests; no property, no option and no public method reaches it. A rule can only ask for the row form: a page that has none
stays slotted, and what the writer stores is counted. The storage that replaced finished images is gone.

In a third of the histories the writer also stores its pages in the data file within the transaction, after every few changes, and changes the
same pages again. In another third it spills them. Without that the histories did not see that `copyRows` refused a page which had records already
([post-mortem](postmortems/2026-12-row-copy-over-flushed-page.md)); with it they stop at the first seed.

The histories of the writer, on its final code (seeds 1 to 40, 112 histories each):

| Histories | Revisions | Crashes | Complete reads of a revision | Row pages, slotted pages | Different |
|---:|---:|---:|---:|---:|---:|
| 4,480 | 40,202 | 22,256 | 538,181 | 265,658, 204,503 | 0 |

A page that was declined had a record that the row form does not give back exactly (3,144), did not save a tenth (592), was given up as too large (229) or
had no record (13). 32 of the settings ran with 180 seeds each, 5,760 histories, over an allocator that overwrites each frame that
is given back, so that a use after the release is seen: 0 different. That allocator is not in the repository.

*With packed columns.* Four settings of each versioning type, one for each restore window, have records whose fields can be packed, and changes that take a column out of its form
and back. In half of the histories three of the fields repeat three texts each, so that every form occurs with and without a dictionary.

| Seeds | Histories | Revisions | Crashes | Complete reads of a revision | Row pages, slotted pages |
|---|---:|---:|---:|---:|---:|
| 1 to 17 | 2,584 | 22,991 | 74,034 | 575,273 | 277,692 · 145,615 |
| 18 to 20, after the last change of the encoder | 456 | 4,093 | 13,894 | 105,891 | 40,658 · 41,414 |
| 1 to 12, with a symbol table as well | 2,304 | 20,682 | 73,486 | 548,542 | 434,611 · 291,107 |
| 21 to 26, with a symbol table as well, with the reader of rows at `de4fd803` | 1,152 | 10,214 | 36,776 | 275,470 | 217,737 · 157,300 |
| 27 to 29, with a symbol table as well, with the scans merged (`cc15a295`) | 576 | 5,691 | 18,936 | 144,292 | 103,359 · 78,135 |
| 30 to 32, with a symbol table as well, at `ef473eb8` | 576 | 4,499 | 17,942 | 135,211 | 111,348 · 71,537 |
| 33 to 35, with a symbol table as well, on the last state (`ba085878`) | 576 | 5,351 | 18,276 | 137,143 | 114,293 · 65,323 |

*With a symbol table.* One more setting for each restore window of each versioning type has a resource that compresses texts by FSST, with sentences and numbers of every kind (`ModelHistory.Values.WORDS`). 18,001 of the row pages
above have such a table. Without the repair of `RowRecords.readNumber` each of these settings fails at the first seed.

The first two lines packed 161,925 with letters, 79,208 with letters in a dictionary, 85,284 with numbers, 80,200 with numbers in a dictionary, 167,041 with decimals; the third 108,262, 55,870, 54,150, 56,539 and 111,736.

These histories ran on the state with the writer's head and main merged, and found no difference. Before that merge two of them, seed 17 under `INCREMENTAL` with a window of 8, once with slotted pages only, had lost a link or
a count of a record. The writer's branch did the same without packed columns, and main's repair (#1727) ended it.

They log an error now and then that JSON of a diff file is not strict. That is the cache of update diffs, not a stored record: a whole number of more than 1,024 digits is written to it, and Gson does not
read one back, so the diff is made again. It is older than row pages and nothing was done about it here.

These histories found an error that is older than the row form: after a flush the writer could lose the name of a path, and the next insert at the
path of a removed field failed ([post-mortem](postmortems/path-name-lost-after-flush.md)). Main had repaired it too (#1727), and its repair is the one in the code since the merge.
They also found that a record out of the slots beside the rows referred to a page that the writer had released
([post-mortem](postmortems/row-page-record-bound-to-released-page.md)). That one needs row pages in a store, so no release has it.

### The frozen corpus

The corpus of FMT-404 came with the joined format branch, whose inventory did not know the row form. It has a section *Row pages* now: every page
kind and flag, every value class, every form of the descriptors of links, revisions, numbers and texts, and each record kind that a
shape can hold. A new constant of `ValueClass` without a row stops the check, so the next text form has to give the corpus a member.
`json-rows` holds these forms, `json-defaults` the salt, and `json-packed-texts` the packed columns.

The rule turned the pages of most members into rows, and 26 forms of the slotted page were in no store any more. The members that hold
them have content whose pages the rule itself keeps slotted, and nothing is forced: a text of 1,012 bytes in an array, which fits into a record only in the general form, or records
that each have their fields in an order of its own. (First they stored hashes, then DeweyIDs, until rows could hold those.)

The suite of the joined branch also found that rows were joined without the refusal of a chain that is longer than the restore window (VER-307;
[post-mortem](postmortems/row-pages-longer-chain-than-window.md)).

### The suites on the final code

All test classes of `sirix-core` and `sirix-query` ran on the final code of the writer, in 40 and 30 processes: 26,030 and 6,498 tests passed. This way has none of the
options that the build gives to some lanes. The tests that need them failed there, and passed in Gradle: all 17 lanes of the core with allocation budgets, startup options and
the identity of stores, and those of the query module. Two more depend on the machine or the order:

- `ResourceReplacementTest`, one name, needs a locale with UTF-8.
- `LoadIntegrationTest` (2) fails when certain other classes ran in its process before, passes alone, and does the same on the joined format branch without the writer.

**With packed columns**, at `ef473eb8`, one Gradle task at a time with a heap of 5 GB: the classes of `sirix-core` in the packages page (225), access (242), service (121), crash, format, budget and spec (87) and
the smaller ones (383), and all of `sirix-query` (485 classes, 6,675 tests). What failed was not of packed columns:

- `ForeignColumnPageReleaseTest` mocked the read of columns that a scan called before; it answers the one that is called now, and the refusal and the release that it checks are in order.
- `MainTest` (3) needs a directory `build/sirix-data` without the databases of a run before. It fails in the second run after a build that is not clean, on main too, and passes without them.

The packages of `io.sirix.index` (356 classes) ran at `ba085878` without `io.sirix.index.hot`, whose long property tests touch no row page. At the same state the packages page and `access.trx.page`, the scans of
the query module and `MainTest` ran once more; nothing failed.

**With the scans and the storage base**, at `8d3dfe0fe` (at `a7548ff91` before it with the same result), one Gradle task at a time with a heap of 4 GB and Error Prone on for the build before:

| Part | Reports, one for each class and nested class | Tests | Failed |
|---|---:|---:|---:|
| `io.sirix.page` | 233 | 3,941 | 0 |
| `io.sirix.access` | 275 | 5,650 | 0 |
| `io.sirix.service` | 126 | 1,173 | 0 |
| crash, format, budget, spec, durability, fuzz, stress | 103 | 1,407 | 0 |
| the smaller packages of the core | 388 | 10,408 | 0 |
| `io.sirix.index`, the long tests of `hot` with it | 762 | 6,787 | 0 |
| the query module | 502 | 6,957 | 0 |
| the 20 tasks of the core and the 7 of the query module with a process of their own: allocation budgets, startup options, store identity | – | – | 0 |

The numbers are those of the reports and have the tests that are skipped here in them (211 in the core, 50 in the query module).
After that run `c74a38033` took over changes of three classes of the XML import, and tests. There the row and scan classes, `io.sirix.access.trx.node`, `io.sirix.service` and
`io.sirix.index.aggregate` ran again, with Error Prone on for the build before; nothing failed. The other packages did not run again there.

**With MEM-204 and the last repairs of the storage base**, at `8a39340d4`, all classes of both modules in 96 processes of 1.8 GB and four of 5 GB, beside the mutation run: 35,959 tests passed. Every class of the two
modules has a result, but for two whose tests are commented out (`LockManagerTest`, `EncryptionMainTest`). Seven tests failed, in four classes, and none of them for the code:

- `NativeImageDowncallConfigTest` (4) and `StoreHashKindOptionsConformanceTest` (1) read properties that only the build sets. They pass in Gradle.
- `QueryTryProbeTest` (1) spins for 20 ms and expects 15 ms of processor time. It got 13.3 ms, for the machine had 14 runnable tasks on 4 processors. It passes alone, three times out of three, and in Gradle.
- `LoadSourceAcquisitionTest` (1) fails if `DiffTest` runs before it in the same process, on `main` (`6257a6bfa6`) too. That is the fault of `jn:load` in [What the next session must know](#what-the-next-session-must-know).

**With the final storage base** and its references of overflow pages, at `3e9c632fb`: 36,602 tests of both modules passed, in 96 processes of 1.8 GB and four of 5 GB. Six failed, none for the code:

- `NativeImageDowncallConfigTest` (4) and `LoadSourceAcquisitionTest` (1), as above. They pass in Gradle.
- `DocumentRootHeapEncodingTest` (1) allows 1,024 bytes for 20,000 records and saw 5,320, after 16 other classes in the same process. The JVM allocates them once: 200,000 further records took 168 bytes. It passes alone and in Gradle.

The allocation lanes of both modules (211 tests) and the classes that need the build (457 tests) passed in Gradle. `NeutralGroupTransformTest` leaves its group tables to the garbage collector. If
`FileChannelReadScratchTest` runs behind it in one process, it can find 16 lent buffers; that is so without this branch too.

**With the choice without the tenth, the checksum loop and the index roots**, at `c978608d0`: 36,620 tests of both modules passed, in 96 processes of 1.8 GB and four of 5 GB. Every class has a result, but for the same two whose
tests are commented out. Eight tests failed. Two of them showed something, both about a test:

- `DerivedElisionResourceRoundTripTest` (1) wants a slotted page with a temporal tag, and its regular records are rows now. Each record has a field of its own since `949afd0e9`, so the page stays slotted, and the test passes.
- `FailedWriteConformanceTest` (1) lost operations of its sweep on the busy machine. It does so on the state before too, once its store is closed with work left ([write-up](postmortems/template-store-with-work-left.md)).
  Repaired in `512666388`.
- `NativeImageDowncallConfigTest` (4), `LoadSourceAcquisitionTest` (1) and `QueryTryProbeTest` (1), as above.

That way of running leaves out the lanes with a process of their own. They ran in Gradle afterwards, and three tests failed in two classes: `SpilledRowPagesConformanceTest` and `RowFormChoiceAllocationBudgetTest` made their slotted pages with long texts,
which are rows by the present rule. With objects that have names of their own they showed one fault: the choice took 56 bytes more for a page that names overflow pages, as it went through the references once more than before. Repaired in `29f3ed63d`; the
budgets are what they were. At that commit all 27 lanes of both modules pass, 468 tests, the identity of stores among them. The 559 classes of pages, transactions, storage, format and budgets ran
once more on it: 11,585 tests passed, none failed.

**The same input and the same bytes.** The forms of the pages and the bytes of a store are the same for a load that is repeated in one process, and with and without spilled pages. What can differ is what differs on `main`: a slotted body is written with the codec that
its thread prefers from the pages before, and every 16th page tries all of them (`sirix.codecBakeoff.probeInterval`). So one page of a path summary had another codec in 2 of 28 stores that were spilled on a busy machine, at the same length, and in none of 28 when
each page tries all. In theory another codec could tip a page for which both forms are nearly equal. In ClickBench, JSONBench, GitHub events, generated contracts, words and mixed records no page changes its form and no store its size between the two settings.

**On the joined state**, at `d3988b29e`: all classes of both modules in 45 processes of 2.5 GB, 41,471 tests passed. What failed there:

- `SegmentDictionaryLaneEndToEndTest` (1) showed a fault of the joined format: a correct insert was refused, and its load with it ([write-up](postmortems/a-log-key-of-another-generation.md)). Repaired in `52a5f9aec`.
- Four classes looked at how something is done: `NamePageDictionaryRetentionTest` (2) at a field that is made late now, `CompressedFieldTextReadTest` (3) at a slotted page where there are rows, `ValuePageStoreConformanceTest` (1) at the page reads of
  the first table, which brings the shape table along in the same read (FMT-277), and `IndexRoutedGroupWorkBudgetTest` (4) at a method that nobody calls any more. Adapted, and they pass.
- `MainTest` (6), `ShellCommandLineTest` (4), `FailedQueryReaderReleaseTest` (23), `StalledTaskReleaseTest` (2), `ConsoleLoggingTest` (1) and `StoreHashKindOptionsConformanceTest` (1) need the settings of the log and the properties that the
  build gives them. They pass in Gradle.
- `XmlPathSummaryParallelQueryTest` (3) waits for a second thread of the common pool, which a process with two processors does not have. It passes with four.

With the repair, at `ea76f864a`, all classes of the indexes and of the work budgets ran once more, 559 and 23 with an allocation or a stress of their own: 6,589 tests passed, none failed. All 27 lanes with a process of their own passed in Gradle (503 tests), and
both modules and the REST server build with Error Prone.

**With FMT-504, FMT-505 and FMT-506**, on the product code of `97aaf66fd`, which no later commit changed: all classes of both modules in 96 processes, 43,749 tests. 43,264 passed and 119 were skipped. The other 366 are explained, and no cause was a fault of the product:

- 69 classes need the settings of a lane of their own. All 27 lanes passed in Gradle (507 tests, 4 of them skipped), and so did the six classes named above that need the settings of the log.
- `RowScanKernelsConformanceTest` (5) expected an answer of a kernel for a field that an object has twice. By QRY-940 a kernel declines it, in rows as in slots; the test holds that now, and that no member is lost.
- `MaskedColumnsOfArraysWorkBudgetTest` (3) counted the one read of the path summary for the flags of repeated names as a question about arrays. It counts the two apart now; the rule about arrays is as it was.
- `RowLeafConformanceTest` (3) asks each method of a page for the same answer in both forms. Three new ones read in the slotted page itself, for the pages of the log only. On a page of rows they refuse or find nothing (FMT-272), and a test says so.
- `JsonDBCollectionAutomaticNamesTest` (1) fails if `DiffTest` ran before it in the same process: the order in which two classes declare `jn:load` decides which one is found. It is the same on the joined repairs without the row form. Alone it passes.

The other modules in Gradle: API manifest 125 tests, MCP 180, command line 171, Kotlin API 12, benchmarks 6, and 1,774 of the REST server that need no Keycloak. None failed. Those with Keycloak need Docker, which was not there.

The counts of reads, axes, commits and loads and the sizes of whole stores in this state stand in [ROW_FORM_COUNTS.md](ROW_FORM_COUNTS.md).

## Mutation testing

PIT over all classes that write the row form made about 2,425 mutants when they were built; all but 18 were found by a test. Those that changed
since were measured again, together with the reader:

| Classes | Mutants | Found by a test | What is left |
|---|---:|---:|---|
| `RowPage`, `RowPageOpener`, `RowRecord` | 792 | 789 | 3 with an entry |
| `RowPageDirectory`, `RowLaneEncoder`, `RowPageDecoder`, `ShapeEntry` | 811 | 808 | 3 with an entry |
| `TimestampText` | 240 | 240 | |
| Node views and their factory, the methods for rows | 54 | 54 | |
| Record path of the engine, on the lines of the reader | 43 | 41, and 1 by a test written after the run | a condition inside a debug message |
| Cursor, on the lines of the reader | 70 | 68, and 2 by tests of this change | |
| **Late copies, on the lines that changed since:** `RowPage`, `RowRecord` | 139 | 135 | 2 with an entry, 2 open |
| the same: the 12 node views | 501 | 497, and 4 by tests written after the run | |
| the same: cursor | 59 | 58, and 1 by a test written after the run | |
| the same: record path of the engine and node factory | 35 | 35 | |
| the same: `KeyValueLeafPage` | 9 | 9 | |

The first two lines are from repeated runs. In the runs before, one test of `RowLeafConformanceTest` failed by chance and claimed mutants that no test had found
([write-up](postmortems/test-read-behind-the-record.md)). The numbers that this document had for the first reader and these classes had the same
fault. With the test repaired, eleven more survivors came to light; tests find ten of them now, and one has an entry. The other lines did not use that test.

**Packed columns.** The lines that this part changed gave 1,475 mutants. 1,466 were found, 11 of them by the time limit. The other nine:

- Five had no test and have one now: a number that a wrong divisor takes out of its range, with a product that comes back positive; a column of which one text is known;
  decimals whose number and scale need more than 64 bits; and, twice, a text of an array that is compared before anything else is asked of it.
- Two were loops that could go one step too far unseen. They count now.
- One was a value that no page could return; the branch is gone.
- One, in `RowPage.findText`, changes nothing that can be observed and has its entry.

After the merge with the new reader and the repair for FSST, the lines of both gave 184 mutants once more, and 177 were found. The other seven:

- Three belong to `RowRecords`. The memory with the texts was taken in two places where one was enough, so either could go unseen. Now whoever reads takes it, and a test writes the first page of a thread, whose memory grows at any
  record. The third was the size of an array that is taken once; the code asks whether it is there.
- Two were loads that no budget counted: the code of a dictionary and the smallest number of a column. `RowRecordWorkBudgetTest` has them. While it was written it showed that a decimal read both longs of its value twice.
- Two, in `RowPage.findText`, change nothing that can be observed and have their entries.

A last run at `ef473eb8`, over the lines that the merges with the reader changed again, found one more: only a time is read at once from the memory with the texts, and no test had one where that memory grows. The test of
the first page of a thread has times now, and fails without the call.
After it 33 of 36 were found at `ba085878`: two are the entries of `RowPage.findText`, and the third was in the read of a single decimal by its slot. `RowLeafConformanceTest`, which asks a page of rows everything that a slotted
page answers, had no packed columns; it has them now, and fails with this mutant in place (tried by hand).

Since then `findText` was split and reads a text of a row with one load, and the choice of a dictionary goes by its bits. The changed methods gave 174 mutants. 171 are found; the three others are the two of `findText` and the
direction in which the encoder searches its table, which change nothing that can be observed and had their entries before.

**Scans.** The scans add `RowLanes`, `LaneKernels`, `RowPredicate`, `RowFieldScan`, `RowComparison`, `RowSlots` and `TimeBounds` with
1,159 mutants. Eight live in the last reports. Five of them change nothing that can be observed. The other three only cost
objects, and are found by a test in a process of its own: `RowScanAllocationBudgetTest` in the lane of the top compiler, and
`aPlanBringsEveryCodeToTheFrontOfItsLane` in a new JVM. All eight have an entry; those of the three carry the runs with the
mutant in place. In `RowLeaf`, whose methods for scans are new, and in the new lines of `DiffReadPageCandidates` no mutant
lives. The last four of these were killed by hand, one at a time, and not by a further run of PIT: a decimal of a slot without a
record, a record that did not change but its page's form did (both directions), and a page that is
read in chunks. The older lines of the two classes have survivors that this work did not touch.

After the repairs for the scans every line that they had changed was measured, those of `SirixVectorizedExecutor` and `KeyValueLeafPage` with them, in local runs of PIT. The numbers are those of
the last run, over the code of `8a39340d4`; six small classes that had not changed since the run before (191 mutants, all found) were not run again:

| Changed lines of | Mutants | Found in the run | Found by a test written after it | Entry |
|---|---:|---:|---:|---:|
| the core, 32 classes, among them `KeyValueLeafPage` (128) and `RowLanes` (205) | 1,018 | 1,008 | 3 | 7 |
| the query module, among them `SirixVectorizedExecutor` | 329 | 310 | 0 | 3 |

The other 16 mutants of the query module are in seven lines of `SirixVectorizedExecutor` that are the same as on `main`: the first version of the scans had changed them, and the repairs put them back. They are open there as they are on `main`.
The run before had left 105 mutants of the core and 51 of the query module, and most of these tests were written for them; three of the 16 counted as found in it only because they ran into its time limit.
PIT 1.30.2 as it is published does not take
`SirixVectorizedExecutor`, neither here nor on `main`: its transformer ends with `LimitExceededException: Too many operations`, a limit of the bytecode library for computing the frames of a class. For this run the class with that
limit, `ComputeLimits`, was replaced on the machine by one without; that changes no mutant. The lane of a pull request has the limit, so it cannot measure this class before PIT or the class changes.

What a test written after the run finds was put into the code by hand, one after the other, and a test failed for each. The code was right in every case but
no test held it: a page with removed records was never asked for the texts of its dictionary; a number in an object that has the key of the group twice; a page of rows that is handed over with the
ids of its database in its references; an older segment of a shape table that is read after the transaction that asked first is closed; a fragment that nobody gives back when its shapes cannot
be read; the numbers of the columns of a page, which start over after two billion. The room of the shape tables was held by allocation tests only, which have a process of their own and cannot run in PIT.
`ShapeRoomTest` and `ShapeLoadingConformanceTest` state it now. The names of a page were compared between a page of rows and one of slots, so what emptied both was not seen; they are compared with the records now. A second failure while a damaged
page is given back must not hide the damage. One comparison in `RowLanes.textsOfPage` could not fail for any page and is gone.

Mutants that tests found only after a run were also put into the source by hand, one after the other, and a test failed for each. Those that
only cost memory are found by allocation tests, which have a process of their own and cannot run in PIT.

Four of the survivors were more than work; the code was right, but no test held it. Three belong to the check of the links at opening: a parent in front of
node 0 in a damaged shape table, a link behind the largest node key, and a row of the page that was opened before. The fourth is a listed link. A reader that has read the last listed value looks behind it first; a bound that is off by one would read the
first value as a key and could give a wrong link. The code was right, but no test held it. `aListedValueThatLooksLikeItsKeyIsNotTakenForOne` does now.

Four mutants of the first reader were open, because their answers are the same but not their work. That work is counted now, by
`RowRecordWorkBudgetTest` for a record and `RowLaneWorkBudgetTest` for the widths of a lane, and the runs find all four. The way of a
record from the page to its row is counted by `RowReadWorkBudgetTest`, with a control for its budgets of zero.

The run over the late copies found 138 mutants of the node views that no test caught, most of them in setters that no test called. The tests written for them found a
fault: a copy that gets another key read another record ([write-up](postmortems/late-copy-with-another-key.md)). A test gives a page back at each single read of a copy,
through `RowFormDiagnostics.atPageRead`, once with other bytes in the memory and once with the same, so that every check for a page that is gone is found. The shorter way to a page in memory
costs only work when it is not taken; `ROW_LONG_WAYS_TO_PAGES` counts that.

Five entries for `setParentKey` are confirmed again: the setters have a line for late copies now, behind the branch that the entries are about.

**Two mutants cannot be found on this processor and have an entry:** the fences in `RowPage.close` and `RowPage.requireOpen`. They order the reads of a
copy and the look whether its page is still there between threads. x86-64 keeps that order by itself; the Java memory model does not promise it. Both
stay, and each entry names the rule that needs it.

Mutants that change nothing that can be observed have an entry with the reason in
[`.github/mutation-dispositions.toml`](../.github/mutation-dispositions.toml). The entries were checked against local reports, and only the
lane of a pull request can confirm them.

### Mutants of the writer

PIT ran over what the writer added or changed: `RowFormChoice`, `DocumentPageForms`, `RowSizeBound`, `SpilledShapes`, the encoders, `RowPageImage`,
and the changed methods of `KeyValueLeafPage` and `StringRegion`. The survivors showed gaps in the tests, which have a test of the behaviour now:

- The encoder gives a page up as soon as it is certain to be too large, and not one byte before. No test asked for the first half.
- The limit of a body, 262,080 bytes, was only tested with a page far above it.
- A spilled page of exactly nine tenths, the order in which spilled pages are stored, and shapes that the table had before.
- `copyRows` into a frame that is filled to its last byte, into a page that came from the store with its columns, and into a page of rows.
- The class of a number behind a payload of any length, and texts of four letters at the end of their store.
- A row page with an optional extension keeps its salt and its references.

754 mutants were made on the final code, those of `RowRecords`, `copyRows` and the methods next to it included, and 743 are found.
The other 11 change nothing that can be observed: nine have a new entry in the dispositions, and two had one.

Two were open until 2026-12-29. Both are found by a test of the behaviour now, which failed on the changed program:

- `RowPageImage.readPage` gives its frame back when the bytes of the page cannot be read
  (`RowPageMemoryConformanceTest.aPageWhoseBytesCannotBeReadGivesItsFrameBack`).
- `KeyValueLeafPage.forgetSlots` leaves early only if a page has no record beside its frame **and** no reference. This document said that the changed
  condition only costs more. That was wrong: a page with a record beside its frame and no reference would have kept it in place of
  the row (`RowCopyConformanceTest.aRowTakesThePlaceOfARecordBesideTheFrame`).

The joined state was asked again for the lines that the merges changed: the merge of fragments and what it says about the numbers of the shapes, the
opening for one scan, and the list of checksums of a row page. Three gaps have a test now. A page opened for a scan, whose runs are asked for after another
page was opened (the test asked for something else first); a value without its overflow page that a scan meets first; and a merge that leaves the shapes
their numbers, which must not make a list of them. A condition in `RowPageImage.readFront` could be left out: with or without a list one more byte is needed.

### The choice without the tenth, the checksum loop and the index roots

The lines that changed on 31 December gave 179 mutants, in three runs: 105 of the choice of the form and its probe, 72 of the checksum loop and of what the first run left, two of the index roots. A test finds each of them. The first run left six, and each was
something that no test had asked:

- an account in the first of all places, and one for a hash that looks like an empty place (`ShapeCreditsTest.aShapeHasAnAccountFromItsFirstPaymentOn`; two);
- a batch of shapes that an earlier page left behind (`ShapeAppenderTest.onlyTheShapesOfThePageAreRemembered`);
- a page whose last record is a row of its own, with a mark of a change beside its records (`thePageEndsWithItsLastRecord`);
- the reason for a record without a row form behind the first 256 (`aRecordThatHasNoRowFormIsTheReason`);
- the bytes of the checksums of older fragments in the size without a body, which must not shrink from one count of fragments to the next (`RowFormWriterConformanceTest`).

The lines of `29f3ed63d` (one pass over the references) have 21 mutants. 20 were killed at once, and the last one, which took the regions off the known part, by a test of that rule: `theRegionsCountWhereTheImageIsSmaller`.

### The joined state with the storage base

With the storage base, the joined format and the scans merged, the lines that this branch changes against its parts gave 944 mutants, asked again in the state of `cb653997f`. 640 were found
and 40 had an entry. The other 264 had no test that decided them, or none that PIT had been given: a run takes the tests that are named to it, and one with every
test of a class as wide as `KeyValueLeafPage` does not end. They were asked again in parts, each with the tests that fit it, and what a part left was put into the source by hand, one
mutant after the other, on compiled classes. Lines beside the open ones are counted with them, so the parts add up to more:

| Part | Mutants | Found in its run | Found by hand, by a test named for it | Code that is gone | Entry |
|---|---:|---:|---:|---:|---:|
| `AbstractNodeReadOnlyTrx`, `AbstractResourceSession` | 41 | 31 | 10 | | |
| `NodeStorageEngineReader` and its forwarding classes | 50 | 44 | 5 | 1 | |
| `JsonNodeReadOnlyTrxImpl` | 35 | 33 | 1 | 1 | |
| `KeyValueLeafPage` | 38 | 17 | 16 | 5 | |
| `PageKind` | 44 | 26 | 14 | | 4 |
| node views, `VersioningType`, the classes of `page.row` | 57 | 46 | 11 | | |
| `FileChannelWriter` | 8 | 6 | | | 2 |
| `NodeStorageEngineWriter` | 29 | | 27 | 1 | 1 |
| **all** | **302** | **203** | **84** | **8** | **7** |

"Found by hand" means that a test failed with the mutant in place, and passes without it. Of those tests about half were there and only not named to the run; the others are new. Five of the seven
new entries are for mutants that return the constant which the method returns anyway; one is for a boundary that a single number reaches, and one for a check of the data file that another one precedes.
Nothing is open.

The merge of the final storage base changed how a row page writes and reads its references of overflow pages. Its new lines in `RowPageImage`, `OverflowReferences` and `RowFormChoice` have 66 mutants
of their own: 64 were found by PIT and two in `RowPageImage.readKey` by hand, with the tests of refusals and of fused overflow pages. None is open.

What the work showed about the code:

- **One defect.** A new cursor did not take over the page of rows it stands on, and its first move looked the page up once more
  ([write-up](postmortems/new-cursor-beside-its-row.md)). Two conditions that nothing decided led to it: the branch was dead.
- Needless code, now gone: a page of rows had a way of its own to count and to list its slots, which gave what the way of every page gives; a record beside the heap was asked for in the heap too;
  the reader asked a page twice whether it still has its records; the page that a chain of fragments begins with was compared inside the loop, behind a condition; the read of several pages opened
  rows at two places; and the commit cleared the page of the reference of a spilled page, which never has one, for a writer reads such a page beside its reference.
- A buffer of a cursor for texts grew by a rule with two sides, of which one never counted. It grows to the next power of two now.
- Everything else was right, but no test held it: that the regions of a slotted page stay with it, that the numbers of a path are a column for each type in the bound, that an entry of a history leaves no
  overflow page behind, that columns of another page are refused, that a process forgets the shapes of what it cuts off, that a commit copies the image of a spilled page whose shapes the
  table has.

What it showed about the tools:

- Shrinking of jqwik is off in a run of PIT. A property that fails under a mutant shrank for minutes, and the mutant counted as found by the time limit.
- PIT ends a process whose heap is nearly full and counts the mutant as found. `SpilledRowPagesConformanceTest` fills the table of shapes, so nothing that it says there is taken: the writer's
  mutants were tried by hand.
- Some tests ask for a property that the build sets (`-Dsirix.codecBakeoff.probeInterval=1` for the identity of stores that were spilled). They are not in a run of PIT, and were run by hand.
- A name of a class that does not exist is no fault for PIT. `KeyValueLeafTest.java` holds `KeyValueLeafPageTest`, and a list with the name of the file left the whole class without a test.

### The lines written for the joined state

The common reads of pages, the room of a leaf up to its limit and the question for arrays were written on 1 January, on top of the joined state. Their lines had 302 mutants in the first run, and 241 were found.
The other 61 were looked at one by one and asked again in two more runs, each with the tests that the lane of a pull request would take. Now each is found, is in code that is gone, or has an entry. New entries are for:

- `HOTTrieReader.loadPathsTogether`, `NodeStorageEngineReader.readPathSummaryWithNames`, `ArrayPaths.isUnder`: a boundary that one number reaches, for which both programs do the same.
- `SirixVectorizedExecutor.projectionOfSelection`: whether a read-ahead starts that is off, and that decides no answer.

Entries whose line moved with the merges point to it again (`ResourceShapes.read`, `RowFormChoice.takesRows`, `collectColumns`), and two that had a second one for the same place are gone.

What the work showed about the code:

- The stored counts of a field do not know that a record holds an array there. The route asks for that before it uses them, and no test would have noticed without the question: the record would have been counted as one without the
  field. `JsonBenchShapeServingTest` holds it now, and the same for a sum and the first column of an index.
- When one of several pages that were read together cannot be given to a cache, the others have to be closed. They were, but the test did not look.
- Needless code, now gone: pages that are read together were checked twice for a closed reader and for the list of older fragments, and were handed on in a second list.

### The opening of a reader and the comparison of references

What opening a reader makes late now, the shapes that a writer gives to its reader, the comparison of two references and `RowFormChoice` had 195 mutants at `ea76f864a`, in one run with a part of the tests that the lane of a pull request takes.
180 were found. Of the other 15:

- Eleven are found by tests of the store that were not in the lists of these classes: for the memo of the names, the pages of rows in hand, the walk over a dictionary, the shapes of a spilled page and the choice for spilled pages. Each was put into the code
  by hand, and the test failed. The tests are in the lists now (`.github/mutation-test-associations.toml`).
- One had its entry already, and two got one: a boundary that no offset of a dictionary reaches, and a list without items.
- One is found in the lane for allocations only: an empty text would have taken the buffer from the next long one. `RowReadAllocationBudgetTest.anEmptyTextBetweenLongOnesTakesNoBuffer` holds that rule now.

## Timing it

```
SIRIX_BENCH_LEDGER=<ledger> CLICKBENCH=<hits.json> JSONBENCH=<bluesky.json> taskset -c <performance cores> \
  bundles/sirix-benchmarks/scripts/row-form-timing.sh <old SHA> <new SHA> <output directory> [stage...]
```

It builds both commits with the same benchmark and times reads of a node, the nine axes, the opening of pages, every query of ClickBench,
JSONBench and Supply History 1, commits and a load, in pairs. Run it twice, with two directories: against main (`aa29328a9`) and against
the joined format before the row form (`38159d7d4`). The stages can be started one by one; the header of the script lists them. `answers`
compares what both commits answer to every query and stops the kit if one differs. What a query reads first from the disk is not timed
here, for the page cache of the platform is left as it is; the campaigns of ClickBench and JSONBench do that.

## What the next session must know

- The page that a commit leaves in the cache is slotted. The next reader gets the row page only from the
  store. A writer that handed over the rows would save memory and pay for it at the next change of the page.
- Scans read rows ([Scans](#scans)). `DirectPageScanner`, `ColumnarScanAxis`, `PageScanIterator`, `ColumnarPageExtractor`
  and `DocumentLongColumn` still make or ask for the slotted form; no query reaches them. Whoever wires one of them has to
  give it lanes first, or `expandedPages` in `RowScanWorkBudgetTest` will tell.
- Values on pages of their own have an account of their memory (MEM-204). Whoever puts a reference into a page that exists, or takes one out, uses
  `setPageReference` and `removeOverflowReference` of `KeyValueLeafPage`, which release what was there. A page that is put together from fragments shares
  their reference objects in a new map: a value is charged once, and it goes with the first of these pages that is closed. The next read loads it again.
  `LargeValuesOfRowPagesTest` holds this for pages of rows with all four versioning types.
- A copy of a record that outlives its page has to be unbound first, in the row form as in the slotted one. With rows a forgotten `unbind()`
  is an error that names the page; with slots it can be a wrong value.
- **A query that never ends, on `main` as here, on slots as on rows:** `for $u in jn:doc('db','r')[] let $k := $u.text group by $k return {"k":$k,"c":count($u)}`,
  without an order, over a text field with more than 4,096 different values. `ScanResult.GroupByResult`, which `parallelGroupByCount` counts in, has 4,096
  places, does not grow, and goes on looking for a free one. With `order by` another kernel answers. It was found on 30 December by a test that asks each kernel by itself, and was left as it is,
  because it has nothing to do with the form of a page. The repair is a table that grows when it is half full, with its own write-up and test.
- **A wrong answer without an error, on `main` as here, on slots as on rows:** a sum or a group by without `order by` behind a filter that looks into an array.
  `sum(for $u in jn:doc('db','r')[] where (some $t in $u.tags[] satisfies $t eq "t1") return $u.id)` gives 0, and `… let $n := $u.name group by $n return …` gives nothing.
  With `$u.tags[] = "t1"` in place of `some … satisfies` both are right, and so is `count`. `executePredicateAggregate` and `executePredicateGroupByCount` answer though they do not read the
  array. This was found and left like the one above. Until they do, they have to decline a predicate with `hasArrayContains`.
- **A diff that ends with an error, on `main` as here, on slots as on rows:** `jn:diff` between two revisions of which one changes a number to 10^65, or to
  any number of 1,024 characters or more. The number is stored right, and the diff file of the commit has it right too. The strict number reader of Gson 2.14.0
  refuses it: it adds the digits up in 64 bits, takes a sum that has become 0 for a leading zero, and gives up when a number fills its buffer. `jn:diff` then
  says `jn:BIJS0001`, and `getUpdateOperations` computes the diff from the two revisions, but its `value` is a string instead of a number. After a truncation the diff
  file keeps the old incarnation id, with an error in the log, and is not used any more. It was found on 31 December in the log of a history that passed,
  and left like the ones above. The repair is a reader of such numbers that does not depend on Gson, with its own write-up and test.
- **`jn:load` that always refuses its third argument, on `main` as here:** known before this branch, see `docs/postmortems/store-refusal-ci-fixtures.md` and the suites above. If Brackit's
  class `JSONFun` is loaded before Sirix registers its functions, `jn:load('db','r','file')` ends with `err:XPTY0004 … (expected xs:boolean)` until the process ends. It is not only a matter of tests:
  a JSON text that Brackit's `JSONParser` refuses, before the first `SirixCompileChain` is made, is enough. A query cannot cause it, and no data is touched. The repair is to load
  `JSONFun` before `JNFun` registers, or to replace the function of the same name and number of arguments, with its own write-up and test.
- `RecordPagePrefetcher` can ask a transaction that its session has just closed. With assertions on, its thread ends
  with "Transaction is already closed!"; without them the page is only not fetched ahead. It is older than row pages.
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
- Nothing here has been timed. The counts are above; the paired timing needs a quiet machine, and is owed before the format is frozen.
  See [Timing it](#timing-it).
- The two examples of [ROW_FORM_EXPLAINED.md](ROW_FORM_EXPLAINED.md) are held by tests of `RowPageConformanceTest`; change both or none.
- A reader that wants to go through a page row by row can stand on a `RowRecord` like the cursor does. The counters of
  `RowFormDiagnostics` say what it reads (`-Dsirix.rowform.workDiag=true`, on in the tests of `sirix-core`).
