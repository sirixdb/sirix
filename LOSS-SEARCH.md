# Search for lost or wrong data in the joined format

An independent search, made before the format is fixed. Random histories run against the store and
against a model in plain Java collections, which is written from the specification. After a history
another process compares every revision with the model. Product code is not changed here.

- Base: `4284b979b5`, from the first history on together with `1853261e43`.
- Compared with main: `aa29328a93`.
- Code: `bundles/sirix-core/src/test/java/io/sirix/losssearch`. `LossSearch` is the program, its class
  comment says how to run it; `LossSearchFindingsTest` holds the shortest histories.

## Findings

| No. | What is lost or wrong | This branch | main |
| --- | --- | --- | --- |
| 1 | A commit without a message stores the message of an older commit | yes | no, repaired by `aa29328a93` |
| 2 | A compressed XML text, comment or processing instruction that is too long for its page cannot be read after the commit | yes | yes |
| 3 | A transaction that creates a projection index over long strings and then inserts a record cannot commit | yes | yes |
| 4 | A text that is merged into its left neighbour keeps its entry in the value index | yes | no, repaired by `aa29328a93` |
| 5 | After a truncation, the path summary of a removed revision answers for the next revision with its number | yes | yes, and names of the document as well |
| 6 | An array put among the records of a projection index gets no row; one that is removed keeps its row, or cannot be removed at all | yes | yes |
| 7 | After a truncation, a pooled reader of a removed revision makes the writer unusable once its number is reached again | yes | yes |
| 8 | A rename between two names with the same Java hash code changes neither the stored hash nor the diff | yes | yes |
| 9 | Two writers at the same time store compressed XML texts with the content of the other resource, or cut off; readers get wrong texts | yes | yes |
| 10 | A bulk import that is not the first commit writes a change file that says nothing changed | yes | yes |
| 11 | With FSST text compression, grouping and distinct values count texts twice: the column reader puts a wrong beginning before each compressed text | yes | yes |

### 1. A commit without a message stores the message of an older commit

- Wrong: `RevisionInfo.getCommitMessage` of a revision that was committed without a message returns
  the message of the revision before it. After a revert it is the message of the revision reverted to.
  The wrong text is stored in the revision root page.
- History: `aCommitWithoutAMessageHasNone`. Insert, `commit("first")`, insert, `commit()`.
- Cause: the copy constructor of `RevisionRootPage` takes the message over
  (`page/RevisionRootPage.java:246`), and
  `NodeStorageEngineWriter.setCommitMessageAndTimestampIfRequired`
  (`access/trx/page/NodeStorageEngineWriter.java:4723`) replaces it only when a message is given.
- main: `aa29328a93` writes the message of every commit, also none. The joined format does not hold
  that commit yet, so its three newest commits still have to come in.
- Specification: no rule names this case; the interface offers an `Optional` for a revision without a
  message.

### 2. A long compressed XML text cannot be read after the commit

- Lost: on an XML resource with `useTextCompression(true)`, a text whose compressed form does not
  fit into its page (2,000 random letters are enough, 1,000 are not) makes every read of the value fail with
  `DataFormatException: incorrect header check`. Insert and import are both affected.
- History: `aLongCompressedXmlTextIsReadable`. One element, one text, one commit.
- Cause: `node/NodeKind.java:311` writes the flag "compressed" and then calls `getRawValue()`
  (line 314), which decompresses the value. The stored record says "compressed" and holds plain
  bytes. Lines 381 and 426 do the same for processing instructions and comments. The bytes are in the
  store, so a repaired reader could tell the two cases apart by the header of the compressed form.

### 3. A projection index over long strings makes the commit fail

- Lost: everything the transaction wrote. `commit()` throws `IllegalStateException: Cannot replace
  pending projection side page ... bulk-staged side keys are append-only until foreground
  publication; abort the transaction instead`. The transaction can only be rolled back.
- History: `aTransactionThatCreatesAProjectionAndThenInsertsCanCommit`. In one transaction: import an
  array with one record that has a string of 600 letters, create a projection index on it, insert a
  second record, commit. With a string of 300 letters the commit succeeds.
- Cause: building the index stages the side page of the column. The insert makes
  `ProjectionIndexChangeListener.beforeCommit` write the same row group again, and
  `index/projection/ProjectionIndexHOTStorage.java:5229` refuses to replace a side page that is staged
  and not yet published. Nothing is wrong on disk; a commit between the two steps avoids it.

### 4. A merged text keeps its entry in the value index

- Wrong: when a node between two texts is removed, the right text is merged into the left one and its
  record is removed. A value index (CAS) still holds the value and the key of the removed text, so a
  full scan returns a node that the document no longer has. The entry stays in all later revisions.
- History: `aTextMergedAwayLeavesTheValueIndex`. Import `<a>x<b/>y</a>`, create a value index on
  strings, remove `b`, commit: the index holds keys 2 and 4, the document only 2.
- Cause: `access/trx/node/xml/XmlNodeTrxImpl.java:2246` removes the record of the right text without
  telling the indexes. Moving the element instead of removing it is right.
- main: `aa29328a93` calls `removeValue()` in `mergeAdjacentTexts`. It is one of the commits that the
  joined format does not hold yet.

### 5. After a truncation, the path summary of a removed revision answers for a new one

- Wrong: `truncateTo` frees revision numbers and the next commits take them again. Until the process
  ends, `openPathSummary` of such a revision returns the paths of the removed revision that had the
  number before. TXN-404 forbids exactly this. The files are right: after a restart, or after the
  caches are cleared, the same call returns the right paths.
- History: `aRevisionNumberGivenOutAgainHasItsOwnPathSummary`. Commit an object, commit a member
  `old`, truncate to revision 1, commit a member `new`: the path summary of revision 2 has `/old`.
  Only resources with `storeDiffs(true)`, the default, are affected, because the commit reads the path
  summary to write the change file. Without it a reader that opens the summary before the truncation
  has the same effect.
- Cause: `BufferManagerImpl.clearCachesForResource` (`cache/BufferManagerImpl.java:1257`) removes the
  names of the resource (line 1266) and its pages, and leaves `pathSummaryCache` alone, which is keyed
  by resource and revision number (`index/path/summary/PathSummaryReader.java:154`).
- main: the same. There the document is read wrongly as well, `{"":1}` in place of `{"new":1}`, because
  the names are not removed either.

### 6. Arrays among the records of a projection index: no row when put in, a row left when removed

- Wrong: a projection index over `/[]` has a row for every item of the array. An item that is itself
  an array has one when the index is built, and none when it is inserted after that. The index stays
  in use and holds fewer rows than there are records.
- History: `everyItemOfTheRecordArrayHasARow`. Import `[{"id":1},[1]]`, create the index, commit,
  insert `[2]` at the end, commit: 3 items, 2 rows.
- Cause: `index/projection/ProjectionIndexChangeListener.java:1255` drops a change whose path class is
  not a column and not the root. The class of the new item is `/[]/[]`, which is neither, although its
  parent is the record array.
- Effect on queries: with 3,000 more records `{"id":...}` in the array,
  `for $u in jn:doc('db','r')[] let $k := $u.id group by $k return {"k":$k,"n":count($u)}` answers
  `{"k":null,"n":1}`. Without the index it answers 2, which is right: `[1]` and `[2]` have no `id`.
  Simple counts and sums over the same records were right.
- Effect on writing: moving such an array inside the record array throws
  `IllegalStateException: Projection index 0 cannot locate moved record`, or later
  `incremental maintenance found inconsistent persistent units`, and the transaction has to be rolled
  back.
- The same when such an array is removed, by the same line. The removal is not noticed as the end of a
  record.
  - `aRemovedItemOfTheRecordArrayHasNoRow`: import `[{"id":1},[1]]`, create the index, commit, remove
    `[1]`, commit. The commit succeeds and the index keeps the row: 1 item, 2 rows. With 3,000 records
    `{"id":...}` in place of one, the grouping query above still answers `{"k":null,"n":1}` for the
    removed item. Without the index it has no such line, which is right.
  - `anItemWithAnObjectInItCanBeRemoved`: the same with `[{"id":5}]`. The objects in it have no path
    class of their own, so they are traced to the record, which is then marked as changed but not as
    removed. The commit throws `incremental maintenance found inconsistent persistent units`. The item
    cannot be removed as long as the index exists.
  - Removing `[1,2]` or `[]` and putting an object in its place in the same transaction throws
    `projection Dewey order labels are not strictly increasing`.

### 7. After a truncation, a pooled reader of a removed revision ends the writer

- Wrong: the commit that takes a freed revision number logs `Revision 3 is durably committed, but
  post-commit cleanup failed` with `Corrupt page reference: declared data length ... is out of
  bounds`. It returns normally, and the next operation of the writer throws `Transaction is terminal
  after a durable commit cleanup failure`. The committed data are right; what the caller wrote after
  that commit is lost, and the change file of the revision is missing.
- History: `aWriterGoesOnAfterItReachesATruncatedRevisionNumber`. Three revisions, close and reopen the
  resource, open the path summary of revision 2, truncate to revision 1, three commits.
- Cause: a session opened on a stored resource has a pool of readers. `openPathSummary`
  (`access/trx/node/AbstractResourceSession.java:2322`) takes a reader from it when its revision number
  is the one asked for. A truncation does not empty the pool, so a reader made for the removed
  revision 3 serves the new revision 3: its root page points to offsets that now hold other pages.
  Here the bytes at the old offset happen to be no page; a page of the right kind there would be taken
  for the path summary.
- This is a second cause beside finding 5: clearing all caches does not help.

### 8. A rename between two names with the same hash code is not seen by hash and diff

**This one touches the format:** the hash is stored, and so are the name keys.

- Wrong: a member `AaBB` is renamed to `BBBB` and committed. The new name is stored and read correctly,
  but the hash of the member, and with it of all its ancestors, stays as it was, and the diff of the two
  revisions is empty. The same happens to an XML element with the full comparison (`SAME`) and with the
  hashed one (`SAMEHASH`). The change file of the commit comes from the change log and was not looked at.
- Specification: TXN-909 clause 4 says that a change of a name MUST change the hash up to a 64-bit
  collision, and that the hashed diff MUST report what the full comparison reports. Clause 2 only asks
  that the hash covers the *name keys*. These agree only if one key never means two names, but FMT-503
  takes the entry of a name away with its last use and gives the key to the next name of that chain.
- History: `aRenameToANameWithTheSameHashCodeIsADifference`; one member, one rename. Names with equal
  hash codes are not rare in real data: `Aa`/`BB` at the same place of two otherwise equal names is enough.
  The name that comes second has to come when the first has no use left in the resource.
- Cause: the key is the hash code of the name or the next free number (`index/name/Names.java:296`), and
  `releaseUnusedEntries` (line 249) frees it. Every record hashes the key, not the name, for example
  `node/json/ObjectNamedNumberNode.java:678` and `node/xml/ElementNode.java:1379`. The comparisons look
  at the keys only: `diff/JsonDiff.java:118`, `diff/XmlFullDiff.java:278`, `diff/XmlStructuralDiff.java:113`.
- To be decided before the format is fixed: to hash the name instead of its key changes stored hashes; to
  keep every entry forever changes FMT-503.

### 9. Compressed XML texts are mixed up when two threads use them at the same time

**Data are lost for good, across resources, and every commit succeeds.**

- Wrong when writing: two threads, each with its own resource and its own transaction, insert 3,000 texts
  and commit. Both commits return. In each of six runs 3 to 51 of the 6,000 texts are stored with another
  content: the text of the *other* resource (`one 1827` holds `two 1862 ...`), the beginning of their own
  only, or bytes that are no compressed text. This was read from the store in a new process, by one
  thread and with a decoder of its own.
- Wrong when reading: readers of committed revisions get an empty text, the text of another node, or two
  texts in one, without an error. A reader beside a writer is enough. This is how it was found
  (`-Dloss.readers=2`, seed 5100025, every time).
- A text that is cut off makes each later read of it an endless loop: `while (!mDecompressor.finished())`
  has no end when the input is used up.
- When: a resource with `useTextCompression(true)`, and another thread of the same process that reads or
  writes compressed texts, comments or processing instructions of *any* resource at that moment.
  Compression is off unless it is asked for; JSON texts are not affected.
- History: `compressedTextsOfTwoResourcesAreWrittenSideBySide` and `compressedTextsAreReadSideBySide`.
- Cause: `utils/Compression.java:25` and `:28`. One static `Deflater` and one static `Inflater` serve the
  whole process without a lock. Calls: `access/trx/node/xml/XmlNodeFactoryImpl.java:218`, 335 and 372,
  `node/xml/TextNode.java:608`, `CommentNode.java:591`, `PINode.java:944`,
  `node/delegates/ValueNodeDelegate.java:94` and 118.
- The page checksums do not help, because the wrong bytes are checksummed as they are.

### 10. A bulk import after the first commit is recorded as "nothing changed"

- Wrong: the change file of the commit (`update-operations/diffFromRev1toRev2.json`) is valid, carries
  the right identity and holds no operation. `JsonNodeReadOnlyTrx.getUpdateOperations` then answers that
  the revision changed nothing, although the whole document is new in it. The REST diff of two revisions
  next to each other answers from the same file (read in the code, not run here). The records are right,
  and so is the computed diff.
- When: a JSON resource with `storeDiffs` (the default), an empty document that already has a commit,
  for example one that only declared an index, and then `ParallelBulkJsonImporter.assemble`. An import
  into a new resource (`createParallel`) is the first revision, for which no file is written.
- History: `aBulkImportIntoAnEmptyDocumentIsInTheChangesOfItsRevision`.
- Cause: the importer writes its records past the transaction's list of operations
  (`ParallelBulkJsonImporter.java:520` and `BulkJsonTreeAssembler.java:253`; neither touches
  `updateOperationsUnordered` or `suppressUpdateDiffs`), and
  `JsonNodeTrxImpl.serializeUpdateDiffsWithIngestPositions` (`JsonNodeTrxImpl.java:4612`) writes a file
  for the empty list. A commit that wrote no file would be answered by the computed diff.
- Specification: JAPI-306, clause 4. FMT-218 protects against a file of another resource life and
  against damage, not against one that was written incomplete.

### 11. With FSST text compression, a column scan reads every compressed text wrong

- Wrong: a resource with `stringCompressionType(FSST)` (the default is `NONE`). The record of a
  compressed text is stored right and reads right through a transaction. The reader for column scans
  returns the same text with a symbol of the table before it, here `cataloguhttps://www...`.
- Cause: `page/KeyValueLeafPage.java:4199-4203`, `decodeFsstInto`. A compressed value begins with a
  header byte, `0x01` (`FSSTCompressor.HEADER_COMPRESSED`). `FSSTCompressor.decode` skips it;
  `decodeFsstInto` decodes it as the symbol with the number 1. It is used by
  `readFusedObjectNamedStringBytes` (`:3890`), and by that for the string column a page builds when it is
  put together from several fragments (`:7530`), and in `SirixVectorizedExecutor.java:13403` and `:25114`.
- History: `aCompressedTextReadsTheSameForAColumnScan`. Import 200 records with one long text each,
  commit, read one of them in both ways.
- Effect on queries: 2,000 records `{"city":<one of 40 texts>,"n":...}`, commit, set 6 of the numbers,
  commit. Pages with one fragment and pages with two are then beside each other.
  - `count(distinct-values(for $u in jn:doc('db','r')[] return $u.city))` answers 80, without FSST 40.
  - `for $u in jn:doc('db','r')[] let $c := $u.city group by $c return ...` gives 80 groups, without FSST
    40. No error is raised.
  - Equality, `ne`, `lt`, `contains`, `starts-with`, `min`, `max` and grouping by two fields were right,
    and everything was right after the first commit alone.
- The bytes in the file are right, so a repair needs no change of the format.

## Seen, and not a fault by the specification

- An integer value index keeps one key for everything beyond 64 bit at either end, so a range that ends
  there gives candidates outside of it when the index is read directly. Queries look at the values again
  and were right in 15 of 15 comparisons with and without the index.
- A bulk import (`ParallelBulkJsonImporter`, `BasicJsonDBStore.createParallel`) ends with a
  `NullPointerException` when the transaction commits by itself in the middle: a transaction with
  `KEEP_OPEN` or `KEEP_OPEN_ASYNC_COMMIT` and fewer nodes to the next auto-commit than the import has,
  or the store with `-Dsirix.import.asyncFlush=false`. The import goes on with the writer, or the pages,
  of the epoch that was closed (`NodeStorageEngineWriter.java:5993`, `PageLayout.java:452`). The caller
  gets the exception, and the revision of the auto-commit stays, with an empty document. The store
  removes the new database. `KEEP_OPEN_ASYNC_FLUSH`, which the store uses by default, is right. main
  fails in the same way. An import that cannot go on after an auto-commit should refuse such a
  transaction at the start, as it refuses hashes and Dewey ids.
- A truncation while the derived index has not yet been told of every commit is refused with
  `retry after delivery`.
- A script of `xn:diff` cannot be run when it writes an element, attribute or processing instruction
  whose name holds a dot (`<k.l/>`): the query parser of Brackit refuses it with `XPST0003` or
  `XQDY0041`. QRY-901 is not kept there, but nothing is changed without notice.
- The change file of a commit can be missing or damaged after a power loss. It is then refused and the
  diff is computed, as FMT-218 says.
- A bulk import into a document that is empty because its content was removed or reverted is refused with
  `bulk adoption requires unwritten territory` when the resource has already given out more than 1,023
  node keys. Nothing is stored, and after a rollback the transaction goes on correctly. main does the same.
