# The row form of document pages: what is built

The row form stores the records of a document page as rows with a common shape. The specification is
[FMT-260 to FMT-273](../spec/FMT-disk-format.md#fmt-260--row-page). This document is for whoever builds
the writer and the scans: what exists, how to call it, what was decided on the way and what the other
choice would have cost. [ROW_FORM_EXPLAINED.md](ROW_FORM_EXPLAINED.md) explains the form to a reader who knows no database.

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
| `NodeStorageEngineReader`: record by key | 702, 727, 869, 907, 3490 | in place; a value in an overflow page is read from there |
| the same: slot for a cursor on another page | 1798, 1902 | in place; `SlotLocation.data()` is `null` for rows and the cursor binds the row |
| the same: open a page, all fragments of a chain | 2057, 3315, 3893 | opens the rows with the shape table of the revision, merges them in place |
| the same: is the cached page alive | 2404, 2432, 2438, 3553 | asks for a form of any kind |
| the same: columns without the page | 2635, 2802 | refused: `null` when a page or a fragment is of rows, so the caller reads the page (FMT-272, rule 12) |
| the same: columns of a page in memory | 2674, 2703 | slotted: made from all records of the page |
| the same: symbol tables, texts that are numbers in a dictionary | 1314, 1428, 2347, 3458 | a row page has neither, and says so |
| `AbstractNodeReadOnlyTrx`: move | 817, 827, 973, 1100, 1273 | in place |
| the same: move of a writer | 1445 | slotted, for its pages are changed |
| node views of `node/json` | `bindRow` | in place |
| `XmlNodeFactoryImpl`, XML node views | all | an XML store has no row page |
| **Writer** (`sirix-core`) | | |
| `NodeStorageEngineWriter`: record to change, slot to copy | 1410, 1439, 1456, 1506, 1527 | slotted: the first change makes that form of the whole page |
| the same: page to write | 3955, 3977, 4046, 5246 | slotted, the only form a writer has today |
| the same: samples for a symbol table | 4771 | slotted |
| `VersioningType`: copy of the last pages for a change | 78, 179, 200, 283, 400, 496, 648, 757, 954, 1167 | slotted |
| the same: merge beside rows | 1183 | in place for the fragments of rows |
| `PageKind`: write a page | 1855, 1877, 2048, 2140, 2200 | slotted |
| `NodeHistoryEncoder`, `GlobalValueDictionaryWriter`, `ElisionDeriver` | writer only | slotted |
| `JsonNodeFactoryImpl`, `WorkerPageBuilder`, `ParallelBulkJsonImporter` | new records | see only pages that they made, or slotted through the methods above |
| `FileChannelWriter` | 1455 to 1459 | takes the image that is there and does not look inside |
| **Whole pages** (`sirix-core`) | | |
| `PageScanIterator`, `ColumnarPageExtractor` | 132; 102, 244 | slotted |
| `DiffReadPageCandidates` (difference of two revisions) | 155 to 225 | slotted: compares the bytes of the records, which come back as they were |
| `JsonReplayPageWalk` (replay of changes) | 151 to 168 | slotted |
| `DocumentLongColumn`, `PreparedLongReader`, `PreparedScalarReader` | their pages | refused through the reads of columns above |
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
| `SirixVectorizedExecutor`: columns without the page | 10491, 10846, 24467, 29963, 30066, 30118 | refused, then the page |
| the same: scans over pages | 3927, 4284, 4449, 5567, 5622, 5910, 10201, 10318, 13307, 24104, 24404, 24482, 24696, 24964 | slotted |
| `DirectPageScanner`, `ArrayPageRangeSequence`, `ColumnarScanAxis` | 74, 80, 125; 162 to 202; 156 | slotted |
| `PrefetchingDescendantAxis` (`sirix-kotlin-api`) | 326 | loads the page and does not look inside |

How this was checked: the whole test suite of `sirix-query` and of `sirix-core` ran once with every document page
that can be one as a row page (see [Proof that nothing is lost](#proof-that-nothing-is-lost)), and
`RowPageQueryConformanceTest` compares 31 queries over three revisions with a store in the slotted form.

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
for each column. *Today* is `143e8279e`, the integration branch without any code of the row form. In each table a cell has three numbers: today with slotted pages ·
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
touched has a task of its own. Until the merge of `143e8279e` they also left out texts of about 1,000 bytes with `FULL`, which the base misread; #1682
repaired that, and the histories take every length now.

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
| the same again, at `1aa1fd87`, before the late copies | 401 to 440 | 3,040 | 27,116 | 69,648 | 594,544 | 16,204, 25,216 | 21 min, two processes |
| with late copies and texts of every length, at `de26e0fa`, the last change of the code | 401 to 440 | 3,040 | 27,116 | 69,648 | 594,544 | 15,979, 25,441 | 18 min, two processes |

No difference was found. The log of a long run has errors of `JsonDiffSidecar`: a power loss can leave half of a file of update
diffs, and a truncation says so and goes on. Such a file is a cache next to the store, and its reader refuses it.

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

### The switch of the tests

No writer makes a row page yet, so the histories need one that does. `NodeStorageEngineWriter.STORAGE_OF_TESTS` is a
package-private field of a test-only purpose: a test puts a function there that wraps the storage of each new
writer. `RowPagesInStores` replaces the image of a page that is about to be written by its row form. No property,
no option and no public method reaches the field, and it is `null` outside tests. **It goes before the format is
frozen**: the writer takes its place, and the histories then run with the writer's own choice.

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

Mutants that tests found only after a run were also put into the source by hand, one after the other, and a test failed for each. Those that
only cost memory are found by `RowReadAllocationBudgetTest`, which has a process of its own and cannot run in PIT.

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

**Two mutants are open and have no entry:** the fences in `RowPage.close` and `RowPage.requireOpen`. They order the reads of a copy and the look whether its page is still there
between threads. No test can show their absence on this processor, and they are not without effect on others, so neither kind of entry of CONV-201 says the truth. The lane of a pull request
will name them, and the maintainer has to decide.

Mutants that change nothing that can be observed have an entry with the reason in
[`.github/mutation-dispositions.toml`](../.github/mutation-dispositions.toml). The entries were checked against local reports, and only the
lane of a pull request can confirm them.

## What a merge with this branch must know

Tried with `git merge-tree` against `claude/row-form-writer-3rk4ar` at `9a330075` and `claude/sirixdb-valuepage-refactor-ma8sq2` at `5894f723`.

- **`NodeStorageEngineReader` with the writer branch, three places.** Two read a record out of a page of rows whose guard is about to go
  (`freeOfPage` here, `withoutPage` there). Both are right there, also for late copies, because those are bound; `freeOfPage` makes no second
  object. Keep `withoutPage` where the record comes out of `page.getRecord`: the page keeps that one, so it must not be unbound. The third is the merge of row
  fragments: take the writer's two lines, `requireCompleteChain` and `shapesOfPage(reference)`.
- **`NodeStorageEngineReader` with the storage base, one place: `RecordPage`.** It is a class with fields that can change here, so that a reader at random keys does not make a new
  object for each page (`RowReadAllocationBudgetTest`). Keep the class and `set`, and give it the `indexType` of the other branch as one more field.
- **A copy of a record is late in read transactions only.** `copy(RowRecord)` decides that by `trxIntentLog`. Whatever new code calls `getRecord` through a reader and keeps the
  record longer than the page has to call `unbind()`; the error names the page if it does not.
- **`documentPageInMemory` knows only one way from the root to a document page:** `IndirectPage` by `INP_LEVEL_PAGE_COUNT_EXPONENT`. If the storage base changes that tree or its
  keys, change `documentPageReferenceInMemory` too. `RowReadWorkBudgetTest.aPageInMemoryIsFoundAtOnceUnderTwoLevels` fails if it no longer finds the pages.
- **Hooks of tests:** `RowFormDiagnostics.atPageRead` and `longWayToPage` are new, and compiled out without `-Dsirix.rowform.workDiag=true`.
- **`.github/mutation-dispositions.toml`:** keep the entries of both sides. An entry names a method and an instruction in it, so those of a method that the merge changed have to be checked again.
- **`spec/FMT-corpus-inventory.md`:** this branch lists the two page kinds and the six flags as *open*, because no store has them yet. Take the rows of the writer branch, which has a member that holds them.
- The line numbers in [What each piece of code does with a row page](#what-each-piece-of-code-does-with-a-row-page) are those of this branch.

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
- A copy of a record that outlives its page has to be unbound first, in the row form as in the slotted one. With rows a forgotten `unbind()`
  is an error that names the page; with slots it can be a wrong value.
- The regions of the slotted form serve today's scans. Until scans can read rows, a store in
  the row form loses them.
- `RowPageEncoder.encodeAgain` throws when a decoded record cannot be read back from its own image. No page reaches
  this today, because the decoder refuses such a record before.
- `:sirix-core:test` in one process stopped with `OutOfMemoryError` in a container with 15 GB: in
  `PartialGroupAggregationTest`, `GroupTableSpillPassPlanTest` (aggregation grant) and `JacksonJsonShredderTest.testLarge`
  (page slots). The base branch stops there in the same way. Gradle then skips the classes that are left, so look at
  which classes ran and not only at the failures. With a heap of 3 GB in a process of their own they pass.
- Nothing here has been timed. The counts are above; the paired timing needs a quiet machine. The writer should not become the default before that.
- [ROW_FORM_EXPLAINED.md](ROW_FORM_EXPLAINED.md) says that the code that saves pages as rows is not built. The session that merges the writer updates
  its part about writing. Its two examples are held by tests of `RowPageConformanceTest`; change both or none.
- A reader that wants to go through a page row by row can stand on a `RowRecord` like the cursor does. The counters of
  `RowFormDiagnostics` say what it reads (`-Dsirix.rowform.workDiag=true`, on in the tests of `sirix-core`).
