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
| `NodeStorageEngineReader`: record by key | 678, 699, 782, 832, 3394 | in place; a value in an overflow page is read from there |
| the same: slot for a cursor on another page | 1704, 1808 | in place; `SlotLocation.data()` is `null` for rows and the cursor binds the row |
| the same: open a page, all fragments of a chain | 1963, 3222, 3799 | opens the rows with the shape table of the revision, merges them in place |
| the same: is the cached page alive | 2310, 2338, 2344, 3457 | asks for a form of any kind |
| the same: columns without the page | 2541, 2708 | refused: `null` when a page or a fragment is of rows, so the caller reads the page (FMT-272, rule 12) |
| the same: columns of a page in memory | 2580, 2609 | slotted: made from all records of the page |
| the same: symbol tables, texts that are numbers in a dictionary | 1220, 1334, 2253, 3362 | a row page has neither, and says so |
| `AbstractNodeReadOnlyTrx`: move | 817, 827, 973, 1100, 1259 | in place |
| the same: move of a writer | 1431 | slotted, for its pages are changed |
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
| `PageScanIterator`, `ColumnarPageExtractor` | 132; 102, 244 | slotted |
| `DiffReadPageCandidates` (difference of two revisions) | 136 to 192 | slotted: compares the bytes of the records, which come back as they were |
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
| the same again, at `1aa1fd87`, the last change of the code | 401 to 440 | 3,040 | 27,116 | 69,648 | 594,544 | 16,204, 25,216 | 21 min, two processes |

No difference was found. The log of a long run has errors of `JsonDiffSidecar`: a power loss can leave half of a file of update
diffs, and a truncation says so and goes on. Such a file is a cache next to the store, and its reader refuses it. In addition, the tests of `sirix-core` and `sirix-query` ran once with a storage that writes every page as rows
that can be one: about 20,000 tests, of which about 100 failed and none with a wrong answer. Those that failed ask for bytes of the slotted form, or
that a scan is served from columns, or need options of the build. The 89 classes of `io.sirix.index.hot` did not run in this way.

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
| Record path of the engine, on the lines of this change | 43 | 41, and 1 by a test written after the run | a condition inside a debug message |
| Cursor, on the lines of this change | 70 | 68, and 2 by tests of this change | |

The first two lines are from repeated runs. In the runs before, one test of `RowLeafConformanceTest` failed by chance and claimed mutants that no test had found
([write-up](postmortems/test-read-behind-the-record.md)). The numbers that this document had for the first reader and these classes had the same
fault. With the test repaired, eleven more survivors came to light; tests find ten of them now, and one has an entry. The other lines did not use that test.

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
