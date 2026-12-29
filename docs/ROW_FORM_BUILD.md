# The row form of document pages: what is built

The row form stores the records of a document page as rows with a common shape. The specification is
[FMT-260 to FMT-273](../spec/FMT-disk-format.md#fmt-260--row-page). This document is for whoever builds
the reader and the writer: what exists, how to call it, what was decided on the way and what the other
choice would have cost.

**Nothing calls it yet.** No store has a row page or a shape table. Page kind 22 is still refused as
reserved when a page is read (FMT-269); it is assigned together with the reader.

## What is built

| Block | Code | Requirements |
|---|---|---|
| Times as numbers, table of months | `page/row/TimestampText`, `MonthTable`, `ValueClass` | FMT-263 |
| Shape table: page kind 23, slot 14 of the revision root | `page/ShapeTablePage`, `page/row/Shape*`, `access/trx/page/ResourceShapes` | FMT-266, FMT-267, FMT-270, FMT-271 |
| Encoder | `page/row/RowPageEncoder` and the classes it uses | FMT-260 to FMT-265 |
| Decoder and checks | `page/row/RowPageDecoder`, `RowPageDirectory`, `page/RowPageCheck` | FMT-268 |
| Envelope of the page, choice of the form | `page/RowPageImage`, `page/RowFormChoice` | FMT-260, FMT-265 |

Not built: the page class in memory, its table for reading, the merge of fragments, the cursor and the
node views (FMT-272), the choice at flush, scans, the second layer (zstd), hashes, DeweyIDs and XML.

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

### For the reader

- `StorageEngineReader.shapes()` gives the shape table of the revision. It is read on the first call.
  Afterwards the call takes no lock and allocates nothing. `ShapeTable.entries()` with `firstLong(shape)`
  gives the records of a shape, four longs each, laid out as `ShapeEntry` says: one record of an object
  behind the other, half a cache line each.
- `PageKind.deserializePage` has no reader and no table. A row page therefore needs its table handed in
  from outside, as FSST symbol tables are today, or opened in two steps.
- `RowPageDirectory` checks a page and works out every place: slot and shape of each row, the five lanes,
  and for each shape and value the bit, the distance of two rows and the width. The page in memory
  needs a compact copy of these numbers; the arrays in the class are working memory of the thread.
- The body can be read in place. It wants eight readable bytes behind its end (`RowPageImage.SLACK_BYTES`),
  which are not stored.
- The table can be shared by all pages with equal shapes and widths. The prototype's table was larger
  than the page itself for wide rows: 5.3 kB beside 2.8 kB for ClickBench.
- `RowPageDecoder.writeRecord` gives a record exactly as the slotted form has it. The first change of a page can
  use it to make the slotted page.
- A removed marker is a record of its own and says that the record is gone. A merge must not take it
  for a missing one.
- A slot without a row can still have a record: when a page names an overflow page for such a slot, the
  whole record is there (FMT-260). Today's writer does this when a text is updated to one of several
  thousand bytes, and a fragment can consist of nothing else. A merge has to count such a slot as filled.

### For tools

`RowPageCheck.check(image, table)` decodes every record, encodes it again and compares the images. It
takes the table of any revision that is not older than the page.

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
- **The checks are complete.** The prototype trusted its input. Opening a page costs more for it, and this has to
  be counted when the reader exists.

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
| default suite | 1 | 36 | 305 | 128 | 4,170 | 15 s |
| long run, two processes side by side | 2 to 76 and 102 to 176 | 5,400 | 48,265 | 87,510 | 888,317 | 23 min |

No difference was found. An earlier long run had stopped at pages that hold no record and only name an overflow
page. The encoder declines such a page, as it has to, and the check of the test wanted a row form for it. The
case is now a test of its own (`aFragmentThatOnlyNamesAnOverflowPage`), and the numbers are those of the run after that.

Two defects of today's code came up. They have nothing to do with the row form, and the histories step around them
unless `-Dsirix.rowform.knownDefects=true` is given:

1. **A field without a name after a truncation** (also on main). The caches of names and path summaries
   are not cleared when a resource is truncated. The next revision that takes the number of a dropped one
   is read with the names of the dropped one, until the cache lets go. The store is right. Example: one
   resource session; revision 1 `{}`, revision 2 `{"f":"x"}`, read revision 2, truncate to 1, insert
   `"g":"y"`, commit. Revision 2 now gives the field the name `""`, and the path index does not find it. The
   cause is `BufferManagerImpl.clearCachesForResource`.
2. **`FULL` versioning misreads a text of 1,009 to 1,014 bytes** (this base only; main has the repair,
   #1682). Example: store `["x",["y",<text of 1,009 bytes>]]`, commit, reopen, remove the inner array:
   `NegativeArraySizeException`.

## Mutation testing

PIT over the classes of the row form made about 2,425 mutants. All but 18 are found by a test.
17 of these change nothing that can be observed; each has an entry with its reason in
[`.github/mutation-dispositions.toml`](../.github/mutation-dispositions.toml). The entries were checked against
a local report, and only the lane of a pull request can confirm them.

One is open: in `RowLaneEncoder.choose`, `<=` in place of `<` compares one more width of a lane before
it stops, or a few in a page with less than eight rows. The bytes are the same. That is more work and
therefore not equivalent, and no test counts it. The lane will ask for a decision.

## What the next session must know

- FMT-272 is the list of rules for the reader. It has no code and no test yet.
- Run the histories of FMT-273 against the row form as soon as a page is stored in it. They are the test that finds
  a lost record.
- Take the exception for `FULL` out of `ModelHistory` once the base has main's repair.
- The regions of the slotted form serve today's scans. Until scans can read rows, a store in
  the row form loses them.
- `RowPageEncoder.encodeAgain` throws when a decoded record cannot be read back from its own image. No page reaches
  this today, because the decoder refuses such a record before.
- `:sirix-core:test` in one process stopped with `OutOfMemoryError` in a container with 15 GB: in
  `PartialGroupAggregationTest`, `GroupTableSpillPassPlanTest` (aggregation grant) and `JacksonJsonShredderTest.testLarge`
  (page slots). The base branch stops there in the same way. Gradle then skips the classes that are left, so look at
  which classes ran and not only at the failures. With a heap of 3 GB in a process of their own they pass.
- Nothing here has been timed. The counts are above; the paired timing needs a quiet machine.
