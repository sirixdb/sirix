# The row form of document pages: what is built

The row form stores the records of a document page as rows with a common shape. The specification is
[FMT-260 to FMT-274](../spec/FMT-disk-format.md#fmt-260--row-page). This document is for whoever builds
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
| Cursor and node views | `AbstractNodeReadOnlyTrx`, `NodeStorageEngineReader`, `bindRow` of the 13 JSON node classes | FMT-272 |

Not built: the second layer (zstd), hashes, DeweyIDs and XML.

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
| the same: slot for a cursor on another page | 1704, 1808 | in place; `SlotLocation.data()` is `null` for rows and the cursor binds the row |
| the same: open a page, all fragments of a chain | 1963, 3222, 3799 | opens the rows with the shape table of the revision, merges them in place |
| the same: is the cached page alive | 2310, 2338, 2344, 3457 | asks for a form of any kind |
| the same: columns without the page | 2541, 2708 | refused: `null` when a page or a fragment is of rows, so the caller reads the page (FMT-272, rule 12); at once, without a read, when the page is in the cache |
| the same: columns of a page in memory | 2580, 2609 | a row page has none, and says so; its lanes take their place (`RowLanes`, FMT-274) |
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
  page gets the row form if it saves a tenth, whatever its shapes cost.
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
| Load, a page | 60.7 → 68.4 (+12.8 %) | 186.4 → 157.3 | 185,231 → 188,386 | 5,582 → 5,282 |
| JSONBench posts: full pages stay slotted. One record per commit, a commit | 42.9 → 43.9 (+2.3 %) | 68.8 → 60.7 | 523,951 → 440,702 | 6,672 → 6,430 |
| One record on each page, a page | 69.4 → 65.9 (−5.1 %) | 68.3 → 57.6 | 183,912 → 85,330 | 6,618 → 6,470 |
| Every tenth object, a page of the store | 65.4 → 64.7 (−1.0 %) | 70.4 → 57.6 | 241,892 → 114,664 | 4,726 → 4,364 |
| Load, a page | 65.3 → 67.8 (+3.9 %) | 164.8 → 164.1 | 231,676 → 231,749 | 16,972 → 16,961 |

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

The +5.6 % of the SH1 load is above the base. It is not the encoder. About half of it is in functions that execute exactly the same number of instructions
in both builds, so the same code finds its data in the cache less often. The likely reason is where the objects of the load lie on the heap; that is
not proven, and the measurement on the quiet machine has to show whether it costs time.

Five numbers of the table are above the base. All have one of three reasons:

- **Pages near the limit are made in both forms.** The rule compares two sizes, and where they are nearly equal no bound can tell which is
  smaller. This is the load of generated contracts (+12.8 %; 92 of 100 pages lie there) and of JSONBench posts
  (+3.9 %; 11 % of the pages). In JSONBench 5 of 22 full pages of the store are of this kind, which is most of the +2.3 % of small commits;
  the rest is fragments of one or two records, which become rows from the first commit on.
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
the twelve rows keep their sign and size. Instructions, in the order of the table: −45.2, −70.8, −64.6 and −5.6 %; −31.4, −5.1, −6.2 and
+13.1 %; +2.6, −5.0, −0.8 and +4.3 %. The stored bytes are the same as in the table.

A commit that adds a shape writes one page more, the table page. Any other writes and reads the same number of pages as before
(`ShapeTableUnusedWorkBudgetTest`).

### Order and equal bytes

Encoders on several threads give a new shape its number in the order in which they come to it. The same input can therefore
give other shape numbers, and near the limit other forms. The bytes were not the same before either: each page has a random salt, and
which codec the slotted form tries first depends on the pages that the same thread wrote before. FMT-267 says so. The records
are the same always. A writer on one thread gives the same shape numbers each time.

### FSST and rows

A page has texts with a symbol table or it has rows. The writer takes rows when they save a tenth **of the slotted form with its
compressed texts**. Data files in MB, the same load four times:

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

### Room for more forms of text

Bit 1 (numbers kept as texts) and bit 6 (letters in bits) of a text descriptor are free: the writer sets neither, and a reader refuses both.
The form of a text column is chosen in one place, `RowColumnEncoder` (`findDifferent`, `describe` and the static `keepsTextsInRows`).
`RowSizeBound` asks the same `keepsTextsInRows`. Whoever adds a form that is smaller than the present ones has to lower the bound of the texts there too, or
the writer keeps pages slotted that would now be rows; `RowSizeBoundPropertyTest` fails then.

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
| open a page with 4 to 512 records, or with 1,024 | | | 784, 936 | 784, 936 | `RowReadAllocationBudgetTest` |
| open a page of the store, with all that a transaction adds | 4,458.2 | 4,461.1 | 2,159.3 | 2,131.5 | counted |

By kind, a copy of which one field is read takes 128 bytes (boolean, null) to 176 (object) on a held page and 24 more on another one. The test holds each
copy of a row to the bytes of the same copy of a slot, and to 231 bytes, the average of today.

*Counted* is exact: the program below with the interpreter, which removes no allocation. The averages are over the kinds of records of
the store. The 3 bytes in the last line belong to a transaction and not to a page.
A number took 7.3 bytes before, because its view still had it when the same record was read twice in a row; now it is made again.

## Counts

`RowReadCounts` in the tests runs one operation on 2,048 records again and again under `callgrind`, on a store of about
40 pages in the cache, with three fragments for a page. `RowAxisCounts` goes along whole axes. Both count instructions of compiled code, one process
at a time. *Today* is `daf6a9c6`, the last commit without a reader of rows. *Before* is `2e59ba5c`, the first reader. *Now* is the
reader of this document, counted at `9ac0fa35`. The single operations with `SLIDING_SNAPSHOT` and the axes over the first store were counted again at `1aa1fd87`, whose code differs in a few lines:
no number differs by more than 2, except for opening a page, where the newer one stands here. *Today* reads slotted pages, *before* and *now* read rows. Nothing here is a time.

### On a page that the cursor holds

| Operation | 64 keys: today, before, now | Whole page in order: today, before, now |
|---|---:|---:|
| move to any record | 339 · 507 · **181** | 340 · 415 · **110** |
| to a field with a boolean | 248 · 414 · **175** | 302 · 506 · **153** |
| to a text in an array | 279 · 416 · **175** | 344 · 509 · **152** |
| to a boolean in an array | 246 · 413 · **176** | 301 · 505 · **153** |
| to a field with an array | 247 · 439 · **176** | 303 · 538 · **152** |
| to a field with an object | 239 · 415 · **167** | 303 · 529 · **153** |
| to a field with null | 247 · 414 · **176** | 301 · 505 · **153** |
| to a number in an array | 247 · 414 · **175** | 302 · 508 · **152** |
| to null in an array | 246 · 421 · **176** | 302 · 516 · **151** |
| to an object | 194 · 668 · **175** | 234 · 824 · **152** |
| to a field with a text | 411 · 434 · **180** | 455 · 426 · **132** |
| to a field with a number | 369 · 453 · **179** | 409 · 455 · **131** |
| move, then parent and siblings | 1,172 · 1,322 · **514** | 1,173 · 1,227 · **452** |
| move, then the name | 608 · 751 · **236** | 694 · 905 · **212** |
| a text | 755 · 891 · **645** | 880 · 1,051 · **624** |
| a time as text | 771 · 884 · **651** | 896 · 1,034 · **629** |
| a number | 550 · 661 · **313** | 594 · 650 · **269** |
| an object and all its fields | 4,096 · 4,490 · **1,716** | 4,081 · 4,507 · **1,708** |
| a copy of a record, one field read | 589 · 1,049 · **588** | 588 · 952 · **530** |
| a copy of a record that is kept | 1,072 · 1,113 · **652** | 1,073 · 1,017 · **595** |

The *64 keys* are taken at random from one page. For the whole page in order, the numbers that this document had before were a third
too low: they counted 20 rounds and divided by 30. They are corrected here.

Every line is at or below today. The closest is a copy of a record of which one field is read; at random keys, further down, it is the only
line above today. See [The one open item](#the-one-open-item).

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

COPYTABLE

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

Instructions for each node that an axis gives. Read-only, over a complete store:

| Axis | SH1: today, before, now | ClickBench: today, before, now | JSONBench: today, before, now |
|---|---:|---:|---:|
| child | 761 · 821 · **364** | 687 · 564 · **308** | 861 · 946 · **452** |
| descendant | 763 · 748 · **397** | 753 · 622 · **376** | 743 · 734 · **423** |
| following | 1,590 · 1,634 · **676** | 1,590 · 1,278 · **644** | 1,469 · 1,537 · **695** |
| preceding | 1,281 · 1,334 · **643** | 1,252 · 1,033 · **589** | 1,387 · 1,452 · **755** |
| following-sibling | 776 · 779 · **365** | 681 · 549 · **300** | 969 · 981 · **490** |
| preceding-sibling | 904 · 935 · **417** | 708 · 579 · **321** | 1,342 · 1,420 · **645** |
| ancestor | 1,679 · 1,947 · **1,357** | 1,631 · 1,900 · **1,292** | 1,266 · 1,558 · **1,025** |
| post-order | 1,709 · 1,745 · **805** | 1,730 · 1,415 · **784** | 1,591 · 1,631 · **844** |
| level-order | 777 · 774 · **421** | 766 · 636 · **400** | 764 · 791 · **466** |

Read-only, on one held page:

| Axis | SH1: today, before, now | ClickBench: today, before, now | JSONBench: today, before, now |
|---|---:|---:|---:|
| child | 781 · 794 · **357** | 678 · 528 · **296** | 878 · 956 · **445** |
| descendant | 858 · 866 · **455** | 761 · 611 · **380** | 852 · 883 · **487** |
| following | 1,592 · 1,604 · **670** | 1,594 · 1,221 · **644** | 1,459 · 1,575 · **686** |
| preceding | 1,287 · 1,320 · **652** | 1,313 · 1,050 · **611** | 1,333 · 1,432 · **752** |
| following-sibling | 790 · 728 · **352** | 675 · 517 · **291** | 980 · 967 · **466** |
| preceding-sibling | 924 · 894 · **400** | 702 · 545 · **310** | 1,367 · 1,434 · **631** |
| ancestor | 1,362 · 1,665 · **834** | 1,352 · 1,484 · **833** | 874 · 1,096 · **532** |
| post-order | 1,848 · 1,839 · **853** | 1,747 · 1,366 · **796** | 1,708 · 1,780 · **914** |
| level-order | 711 · 1,166 · **616** | 878 · 1,420 · **787** | 782 · 1,290 · **653** |

In a write transaction that has changed nothing, over a complete store:

| Axis | SH1: today, before, now | ClickBench: today, before, now | JSONBench: today, before, now |
|---|---:|---:|---:|
| child | 3,305 · 3,179 · **2,539** | 2,708 · 2,531 · **2,049** | 3,945 · 3,715 · **3,079** |
| descendant | 2,863 · 2,729 · **2,175** | 2,658 · 2,479 · **2,004** | 2,693 · 2,601 · **2,171** |
| following | 8,043 · 7,642 · **5,982** | 7,484 · 6,948 · **5,523** | 7,543 · 7,264 · **5,975** |
| preceding | 5,967 · 5,709 · **4,565** | 5,396 · 5,040 · **4,086** | 6,673 · 6,411 · **5,370** |
| following-sibling | 3,350 · 3,203 · **2,543** | 2,702 · 2,523 · **2,038** | 4,338 · 4,228 · **3,515** |
| preceding-sibling | 4,146 · 3,967 · **3,163** | 2,869 · 2,687 · **2,191** | 6,803 · 6,484 · **5,373** |
| ancestor | 4,906 · 5,002 · **4,444** | 4,547 · 4,641 · **4,186** | 4,079 · 4,100 · **3,577** |
| post-order | 8,279 · 7,877 · **6,220** | 7,690 · 7,155 · **5,729** | 7,776 · 7,497 · **6,212** |
| level-order | 2,963 · 2,843 · **2,282** | 2,746 · 2,569 · **2,093** | 2,816 · 2,764 · **2,322** |

The same on one held page:

| Axis | SH1: today, before, now | ClickBench: today, before, now | JSONBench: today, before, now |
|---|---:|---:|---:|
| child | 3,386 · 3,253 · **2,593** | 2,689 · 2,498 · **2,013** | 4,053 · 3,777 · **3,144** |
| descendant | 3,788 · 3,652 · **2,887** | 2,736 · 2,543 · **2,050** | 3,758 · 3,565 · **2,958** |
| following | 8,022 · 7,667 · **5,968** | 7,454 · 6,888 · **5,460** | 7,569 · 7,263 · **5,968** |
| preceding | 6,010 · 5,782 · **4,595** | 5,710 · 5,321 · **4,299** | 6,578 · 6,299 · **5,266** |
| following-sibling | 3,360 · 3,206 · **2,514** | 2,683 · 2,490 · **2,004** | 4,420 · 4,271 · **3,542** |
| preceding-sibling | 4,209 · 4,019 · **3,165** | 2,847 · 2,650 · **2,151** | 6,971 · 6,583 · **5,444** |
| ancestor | 6,050 · 5,912 · **4,788** | 5,606 · 5,394 · **4,473** | 4,042 · 3,755 · **3,150** |
| post-order | 8,851 · 8,453 · **6,639** | 7,788 · 7,213 · **5,777** | 8,441 · 8,084 · **6,708** |
| level-order | 3,050 · 3,167 · **2,592** | 3,417 · 3,662 · **3,055** | 3,115 · 3,263 · **2,763** |

All 108 lines are below today: 10 to 60 % for reading, 8 to 27 % in a write transaction. Before, 38 of them were above. `RowAxisWorkBudgetTest` keeps each axis there: it counts, for
each step, the page lookups (as many as with slots), the searches for a row, the longs read from shapes and those read
from the page. `RowRecordWorkBudgetTest` does the same for one record.

### Random keys, and opening a page

| Operation | Random key, `SLIDING_SNAPSHOT`: today, before, now | Random key, `FULL`: today, before, now |
|---|---:|---:|
| move to any record | 1,395 · 1,469 · **1,165** | 1,396 · 1,385 · **1,186** |
| to a field with a boolean | 1,318 · 1,439 · **1,163** | 1,316 · 1,352 · **1,183** |
| to a text in an array | 1,348 · 1,445 · **1,162** | 1,347 · 1,354 · **1,183** |
| to a boolean in an array | 1,319 · 1,442 · **1,161** | 1,316 · 1,351 · **1,182** |
| to a field with an array | 1,319 · 1,473 · **1,163** | 1,318 · 1,387 · **1,182** |
| to a field with an object | 1,319 · 1,464 · **1,164** | 1,317 · 1,377 · **1,183** |
| to a field with null | 1,319 · 1,440 · **1,163** | 1,316 · 1,351 · **1,182** |
| to a number in an array | 1,320 · 1,442 · **1,165** | 1,318 · 1,355 · **1,183** |
| to null in an array | 1,320 · 1,450 · **1,164** | 1,316 · 1,361 · **1,182** |
| to an object | 1,301 · 1,759 · **1,163** | 1,297 · 1,631 · **1,184** |
| to a field with a text | 1,569 · 1,428 · **1,164** | 1,567 · 1,367 · **1,184** |
| to a field with a number | 1,537 · 1,446 · **1,163** | 1,533 · 1,360 · **1,183** |
| move, then parent and siblings | 2,230 · 2,286 · **1,603** | 2,227 · 2,254 · **1,787** |
| move, then the name | 1,815 · 1,847 · **1,230** | 1,810 · 1,719 · **1,251** |
| a text | 2,001 · 1,993 · **1,680** | 1,998 · 1,941 · **1,734** |
| a time as text | 2,016 · 1,975 · **1,688** | 2,014 · 1,933 · **1,703** |
| a number | 1,720 · 1,647 · **1,353** | 1,718 · 1,562 · **1,363** |
| an object and all its fields | 5,156 · 5,450 · **2,728** | 5,154 · 5,005 · **2,763** |
| a copy of a record, one field read | 1,041 · 1,519 · **1,339** | 1,038 · 1,559 · **1,458** |
| a copy of a record that is kept | 1,530 · 1,584 · **1,403** | 1,529 · 1,624 · **1,501** |

- **Opening a page** of a store, with all that a transaction adds: 4,085,188 with slots, 263,517 with the first reader, **359,631** now. The first
  reader did not check the links and did not count equal rows.

- **Slotted pages today and now.** On a held page a copy takes 468 (today 589), and `text`, `name` and `time` differ by 2; the rest is at or below today. At a random key
  everything is below today, a copy with 1,005 (today 1,041). In a write transaction over the first store the axes take 7 to 9 % less. Opening a page takes 4,109,663 with 4,085,188 today, 0.6 %
  more. No single place causes it: the copy of a slot in a merge is compiled another way, and whether a page has slots is asked with a call now. Two
  builds of the same source differed by 0.2 %.
- **Page reads** are the same in both forms (`RowReadWorkBudgetTest`). A reader of rows also reads the segments of the
  shape table, once for each opened resource: two or three pages in the test.
- The walk level by level over one ClickBench page has 45 nodes. It was counted after 6,000 rounds instead of 800, because the compiler had not
  finished with it before; the other axes of that page were counted the same way.
- Two builds of the same source differ by up to 12 instructions for an operation, depending on what the compiler puts into which caller. A
  difference below that means nothing.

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
  `moveOnRows` first. The outcomes are the same three: `ROW_BOUND`, `ROW_REMOVED` and `ROW_ELSEWHERE` are its
  `RECORD_BOUND`, `RECORD_ABSENT` and `RECORD_NOT_INLINE`. A write cursor keeps `getSlottedPage()`.
- **A held page of rows has no page key.** `currentPageKey` is `ROWS` then, so a move on slots never asks for rows, and the
  question for `ROWS` stands where the slotted form goes to another page. The branch compares the page key as well; the same question fits
  behind its comparison, and `moveFromRows` follows.
- **`NodeStorageEngineReader.acquireDocumentPage`** gives the page and not a slot. The row branch in
  `lookupSlotWithGuard`, where `SlotLocation.data()` is `null`, is then not needed.
- **`moveToOtherPage`** holds the new page before it gives the old one back. `moveOnRows` takes a guard as an
  argument for the same reason.
- **A cursor on a row has no view.** `currentSingleton` is `null` there until somebody asks for a node (`bindViewOfRow`), and
  the getters of the cursor ask the row. Code of the branch that takes `currentSingleton` for granted has to ask first.
- **A failed move** leaves the cursor and its row as they are: `RowRecord` changes only when a record is found.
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
touched has a task of its own. The runs of this part left out one length of text, because a writer misread a text of 1,009 to 1,014 bytes on
the base they ran on. Main repaired that (#1682). Since the merge of the joined format branch the histories have texts of every length.

The same with row pages in the store, which the reader reads. Each setting runs twice: once in the slotted form, and once with
every page as rows that can be (1 and 3 revisions to restore) or with a random choice for each page and revision (2 and 8).
In the first three runs that choice was not random: it took the first value of `java.util.Random`, which is the same for seeds that follow each
other, so nearly every page had one form in all its revisions
([write-up](postmortems/histories-that-never-mixed.md)). The last two mix both forms in one chain.

| Run | Seeds | Histories | Revisions | Crashes | Complete reads of a revision | Row pages, slotted pages | Time |
|---|---|---:|---:|---:|---:|---:|---:|
| default suite | 1 | 76 | 653 | 384 | 9,548 | 487, 500 | 75 s |
| long runs | 2 to 51 | 3,800 | 33,875 | 87,626 | 746,993 | 18,826, 32,605 | 41 min |
| again, after the last change of the first reader | 201 to 212 | 912 | 7,890 | 21,024 | 178,506 | 5,081, 6,512 | 6.7 min |
| both forms in one chain, at `9ac0fa35` | 401 to 440 | 3,040 | 27,116 | 69,648 | 594,544 | 16,204, 25,216 | 41 min, two processes |
| the same again, at `1aa1fd87`, the last change of the code | 401 to 440 | 3,040 | 27,116 | 69,648 | 594,544 | 16,204, 25,216 | 21 min, two processes |

No difference was found. The log of a long run has errors of `JsonDiffSidecar`: a power loss can leave half of a file of update
diffs, and a truncation says so and goes on. Such a file is a cache next to the store, and its reader refuses it. In addition, the tests of `sirix-core` and `sirix-query` ran once with a storage that writes every page as rows
that can be one: about 20,000 tests, of which about 100 failed and none with a wrong answer. Those that failed ask for bytes of the slotted form, or
that a scan is served from columns, or need options of the build. The 89 classes of `io.sirix.index.hot` did not run in this way.

Scans have histories of their own (`RowScanValuesConformanceTest`): 900 objects with ten fields that hold every class of value,
several classes in one field, overflow values and gaps; then four revisions that change, remove and append. 1,280
queries, which are filters, aggregates, groups and sorted scans, have to give the answers of the store in the slotted form, and may expand no page.
The suite runs one history for each versioning type, and `-Dsirix.rowform.scanHistories=N` runs N. A run of 25 each, on stores
with rows everywhere and with a mixture of both forms, found no difference.

### Forms that a test chooses

The histories run with the writer's own choice, and with the slotted form, the row form or a random one of both forced
for each page. `ForcedForms` of the tests puts a `DocumentPageForms.Rule` into a package-private field, which is `null`
outside tests; no property, no option and no public method reaches it. A rule can only ask for the row form: a page that has none
stays slotted, and what the writer stores is counted. The storage that replaced finished images is gone.

In a third of the histories the writer also stores its pages in the data file within the transaction, after every few changes, and changes the
same pages again. In another third it spills them. Without that the histories did not see that `copyRows` refused a page which had records already
([post-mortem](postmortems/2026-12-row-copy-over-flushed-page.md)); with it they stop at the first seed.

<!-- @HIST@ -->

These histories found an error that is older than the row form: after a flush the writer could lose the name of a path, and the next insert at the
path of a removed field failed ([post-mortem](postmortems/path-name-lost-after-flush.md)). Main had repaired it too (#1727), and its repair is the one in the code since the merge.
They also found that a record out of the slots beside the rows referred to a page that the writer had released
([post-mortem](postmortems/row-page-record-bound-to-released-page.md)). That one needs row pages in a store, so no release has it.

### The frozen corpus

The corpus of FMT-404 came with the joined format branch, whose inventory did not know the row form. It has a section *Row pages* now: every page
kind and flag, every value class, every form of the descriptors of links, revisions, numbers and texts, and each record kind that a
shape can hold. A new constant of `ValueClass` without a row stops the check, so the next text form has to give the corpus a member.
`json-rows` holds these forms, `json-defaults` the salt.

The rule turned the pages of most members into rows, and 26 forms of the slotted page were in no store any more. The members that hold
them store hashes now, so that both forms stay in the corpus; the rule itself keeps their pages slotted, and nothing is forced. The price is that
these members no longer show their form without hashes. The other choice, a second member for each, would show both; its price is more files that are frozen for ever and a longer test.

The suite of the joined branch also found that rows were joined without the refusal of a chain that is longer than the restore window (VER-307;
[post-mortem](postmortems/row-pages-longer-chain-than-window.md)).

## Mutation testing

PIT over all classes that write the row form made about 2,425 mutants when they were built; all but 18 were found by a test. Those that changed
since were measured again, together with the reader:

| Classes | Mutants | Found by a test | What is left |
|---|---:|---:|---|
| `RowPage`, `RowPageOpener`, `RowRecord` | 792 | 789 | 3 with an entry |
| `RowPageDirectory`, `RowLaneEncoder`, `RowPageDecoder`, `ShapeEntry` | 811 | 808 | 3 with an entry |
| `TimestampText` | 240 | 240 | |
| Node views and their factory, the methods for rows | 54 | 54 | |
| Record path of the engine, on the lines of this change | 43 | 41, and 1 by a test written after the run | a condition inside a debug message |
| Cursor, on the lines of this change | 70 | 68, and 2 by tests of this change | |

The first two lines are from repeated runs. In the runs before, one test of `RowLeafConformanceTest` failed by chance and claimed mutants that no test had found
([write-up](postmortems/test-read-behind-the-record.md)). The numbers that this document had for the first reader and these classes had the same
fault. With the test repaired, eleven more survivors came to light; tests find ten of them now, and one has an entry. The other lines did not use that test.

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

Mutants that tests found only after a run were also put into the source by hand, one after the other, and a test failed for each. One of
them is found by an allocation test that cannot run in PIT.

Four of the survivors were more than work; the code was right, but no test held it. Three belong to the check of the links at opening: a parent in front of
node 0 in a damaged shape table, a link behind the largest node key, and a row of the page that was opened before. The fourth is a listed link. A reader that has read the last listed value looks behind it first; a bound that is off by one would read the
first value as a key and could give a wrong link. The code was right, but no test held it. `aListedValueThatLooksLikeItsKeyIsNotTakenForOne` does now.

Four mutants of the first reader were open, because their answers are the same but not their work. That work is counted now, by
`RowRecordWorkBudgetTest` for a record and `RowLaneWorkBudgetTest` for the widths of a lane, and the runs find all four. The way of a
record from the page to its row is counted by `RowReadWorkBudgetTest`, with a control for its budgets of zero.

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

<!-- @MUT@ -->

## What the next session must know

- The page that a commit leaves in the cache is slotted. The next reader gets the row page only from the
  store. A writer that handed over the rows would save memory and pay for it at the next change of the page.
- Scans read rows ([Scans](#scans)). `DirectPageScanner`, `ColumnarScanAxis`, `PageScanIterator`, `ColumnarPageExtractor`
  and `DocumentLongColumn` still make or ask for the slotted form; no query reaches them. Whoever wires one of them has to
  give it lanes first, or `expandedPages` in `RowScanWorkBudgetTest` will tell.
- A copy of a record that outlives its page has to be unbound first, in the row form as in the slotted one. With rows a forgotten `unbind()`
  is an error that names the page; with slots it can be a wrong value.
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
- Nothing here has been timed. The counts are above; the paired timing needs a quiet machine. The writer should not become the default before that.
- [ROW_FORM_EXPLAINED.md](ROW_FORM_EXPLAINED.md) says that the code that saves pages as rows is not built. The session that merges the writer updates
  its part about writing. Its two examples are held by tests of `RowPageConformanceTest`; change both or none.
- A reader that wants to go through a page row by row can stand on a `RowRecord` like the cursor does. The counters of
  `RowFormDiagnostics` say what it reads (`-Dsirix.rowform.workDiag=true`, on in the tests of `sirix-core`).
