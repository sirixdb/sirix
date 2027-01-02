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
| 12 | A bulk import with more than 511 different field names counts one occurrence of a name for another; later a field loses its name, or the import is refused | yes | yes |
| 13 | A rename below a projection index reads its record from memory that is no longer its own, and goes on with a foreign name key, path class and neighbours; the transaction breaks off | since the first repair of case 3, repaired | no, case 3 comes first |
| 14 | A field that leaves its object is counted for the object directly before it: the name gets the mark of a repeated name, which no object has. Answers stay right, queries over the field read more than they must | yes, repaired | no such mark |
| 15 | A record gets a wrong number of descendants, hash or link: an old copy of it answers after a background flush could not write its page. Needs a projection index and a value that the flush cannot write ahead | yes, repaired | yes |
| 16 | A transaction that commits in the background refuses everything but its close, because a commit that has just finished is taken for one whose thread has died. What was committed is right; later changes are lost, with an error | yes, repaired | no such code |
| 17 | A bulk load into a resource with FSST text, large enough to be flushed before its commit, loses long values: the samples for the symbol table give them new overflow pages that the flushed page does not name. The commit fails here with "invalid overflow page frame number 0" | yes, repaired | yes: **the commit succeeds and the values are gone** |
| 18 | A transaction that commits in the background refuses everything but its close, because a commit goes on or finishes in the very moment in which a waiting call gives it up for its stall time (120 s). What was committed is right; later changes are lost, with an error | yes, repaired | no such code |
| 19 | An XML projection index keeps the value of a field after an element was put beside the text of that field, and does not get it back when the element goes. Only programs that read such an index themselves see it: no query reads the projection index of an XML resource | yes, repaired | yes |
| 20 | A transaction that commits in the background cannot move a record, or rename a field in XML, while the commit before is hardened, if a projection index has a sorted view: the change fails, and everything since that commit has to be rolled back | yes, repaired | no such code |
| 21 | With a projection index, the element around the records of an XML resource cannot be renamed: the change fails and the transaction has to be rolled back. An element that becomes a field by its new name keeps its old value in the index when its text is changed later in the same transaction | yes, repaired | yes |
| 22 | A bulk import into a resource without child counts, with a projection index that is built while the document is loaded, reads pages that the flush in the background has overwritten: the import fails. A program that reads in the importing transaction before its commit gets wrong nodes | yes, repaired | yes |
| 23 | An XML element that is moved or renamed, when its page grows at that moment: its attributes keep the path class of the old place, which is then removed. Path and CAS indexes miss them, without an error | yes, repaired | yes |
| 24 | A query, or an update by a query, that names a field after a position or `[]` of an array fails in a resource without a path summary, with an error | yes, repaired | the same code, not run there |
| 25 | An index whose creation fails stays in the catalogue. The next commit stores its definition, and from then on no transaction that writes can be opened on the resource, also after a new start | yes, repaired | the same code, not run there |
| 26 | A query, or an update by a query, that a name index answers fails in a resource without a path summary, with an error | yes, repaired | the same code, not run there |
| 27 | A removed JSON node that comes back with its old key (`copyNodeWithKey`) loses its history: the store says that it was made in the revision in which it came back. `jn:first-existing` and the axis over all times miss every older revision | yes, repaired | the same code, not run there |
| 28 | A valid insert into an index is refused, and the transaction with it, when two full nodes above each other are split at once and the lower split leaves one leaf alone that nobody has read | yes, since the checks of an insert read fewer pages (1 January); repaired | the same code since 2 January |
| 29 | A valid insert into an index is refused, and the transaction with it, when a part of a node is taken out or split off and a stored child of it branches at a key bit above the top bit of the new node | yes, since the checks of an insert read fewer pages (1 January); repaired | the same code since 2 January |
| 30 | A process that ends, or a power loss, while a resource with temporal aggregates is removed leaves its hidden companion behind. A resource of that name can then not be stored as one step (`beginResourceCreation`) if it gets a companion of its own there. If the power fails a second time in that store, the whole database cannot be opened any more | yes, repaired | the companion stays there too; storing as one step does not exist there |
| 31 | A backup that starts right after the database was opened fails now and then with "Revision ... was removed ... while it was copied", if a resource has a hidden companion for temporal aggregates | yes, since a backup copies without holding its resources (30 December); repaired | no: the companion is locked there during the copy |
| 32 | An index stores a wrong number: a column of whole numbers over XML holds 9007199254740992 for the text `9007199254740993`, and says that this is the text. The document is right | yes, since XML projections came with the joined branch; repaired | no: it has no such rule |
| 33 | A power loss during a restore leaves a directory that counts as a database and cannot be opened | yes; repaired | yes, and there the settings are not even the last file |

## Which cases still fail

Every test of `LossSearchFindingsTest` is enabled. Run on the joined format with the repairs collected so far
(`f67ba023`) and on main (`622ca44054`), on 1 January 2027:

| No. | Case | Joined state | main |
| --- | --- | --- | --- |
| 1 | commit message of an older commit | passes | passes |
| 2 | long compressed XML text cannot be read | passes | **fails** |
| 3 | new projection index, then an insert, cannot commit | **fails**, repaired since | **fails** |
| 4 | merged text stays in the value index | passes | passes |
| 5 | path summary of a truncated revision answers | passes | **fails** |
| 6 | arrays among the records of a projection index (three tests) | passes | passes |
| 7 | writer unusable after a truncation | passes | **fails** |
| 8 | rename between names with the same hash code, directly | passes | **fails** |
| 8 | the same with a third name in between | **fails**, repaired since | **fails** |
| 9 | compressed XML texts of two writers mixed up | passes | **fails** |
| 10 | change file of a bulk import that is not the first commit | **fails**, repaired since | **fails** |
| 11 | FSST texts read wrong by a column scan | passes | **fails** |
| 12 | bulk import with more than 511 field names (found on 2 January) | **fails**, repaired since | **fails** |
| 15 | old copy of a record on a page that stays in the log (`CapturedRecordOfPinnedPageTest`, found on 2 January) | **fails**, repaired since | **fails** |
| 17 | flushed bulk load with FSST text and long values (`SymbolTableSampleOfLongValuesTest`, found on 2 January) | **fails**: the commit is refused; repaired since | **fails**: the values are lost |

Case 8 passes for the direct rename only because FMT-504 gives the new name its key before the old name is
released. When the old name goes first, the new one gets its key, and neither hash nor diff changes. The test
`aNameThatGetsTheKeyOfARemovedOneIsADifference` was added for it. Cases 8, 10 and 3 were repaired here; the other cases came repaired with the joined format.

### 1. A commit without a message stores the message of an older commit

- Wrong: `RevisionInfo.getCommitMessage` of a revision that was committed without a message returns
  the message of the revision before it. After a revert it is the message of the revision reverted to.
  The wrong text is stored in the revision root page.
- History: `aCommitWithoutAMessageHasNone`. Insert, `commit("first")`, insert, `commit()`.
- Cause: the copy constructor of `RevisionRootPage` takes the message over
  (`page/RevisionRootPage.java#commitMessage`), and
  `NodeStorageEngineWriter.setCommitMessageAndTimestampIfRequired`
  (`access/trx/page/NodeStorageEngineWriter.java`) replaces it only when a message is given.
- main: `aa29328a93` writes the message of every commit, also none. The joined format does not hold
  that commit yet, so its three newest commits still have to come in.
- Specification: no rule names this case; the interface offers an `Optional` for a revision without a
  message.

### 2. A long compressed XML text cannot be read after the commit

- Lost: on an XML resource with `useTextCompression(true)`, a text whose compressed form does not
  fit into its page (2,000 random letters are enough, 1,000 are not) makes every read of the value fail with
  `DataFormatException: incorrect header check`. Insert and import are both affected.
- History: `aLongCompressedXmlTextIsReadable`. One element, one text, one commit.
- Cause: `node/NodeKind.java#serialize` writes the flag "compressed" and then calls `getRawValue()`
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
  `index/projection/ProjectionIndexHOTStorage.java` refuses to replace a side page that is staged
  and not yet published. Nothing is wrong on disk; a commit between the two steps avoids it.
- Repaired: the storage replaces the reference and leaves the staged page to the batch (TXN-914,
  [write-up](docs/postmortems/projection-build-then-edit.md)). The stored form does not change.

### 4. A merged text keeps its entry in the value index

- Wrong: when a node between two texts is removed, the right text is merged into the left one and its
  record is removed. A value index (CAS) still holds the value and the key of the removed text, so a
  full scan returns a node that the document no longer has. The entry stays in all later revisions.
- History: `aTextMergedAwayLeavesTheValueIndex`. Import `<a>x<b/>y</a>`, create a value index on
  strings, remove `b`, commit: the index holds keys 2 and 4, the document only 2.
- Cause: `access/trx/node/xml/XmlNodeTrxImpl.java#adaptForRemove` removes the record of the right text without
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
- Cause: `BufferManagerImpl.clearCachesForResource` (`cache/BufferManagerImpl.java#clearCachesForResource`) removes the
  names of the resource (line 1266) and its pages, and leaves `pathSummaryCache` alone, which is keyed
  by resource and revision number (`index/path/summary/PathSummaryReader.java#PathSummaryReader`).
- main: the same. There the document is read wrongly as well, `{"":1}` in place of `{"new":1}`, because
  the names are not removed either.

### 6. Arrays among the records of a projection index: no row when put in, a row left when removed

- Wrong: a projection index over `/[]` has a row for every item of the array. An item that is itself
  an array has one when the index is built, and none when it is inserted after that. The index stays
  in use and holds fewer rows than there are records.
- History: `everyItemOfTheRecordArrayHasARow`. Import `[{"id":1},[1]]`, create the index, commit,
  insert `[2]` at the end, commit: 3 items, 2 rows.
- Cause: `index/projection/ProjectionIndexChangeListener.java#onChangeInternal` drops a change whose path class is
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
  (`access/trx/node/AbstractResourceSession.java#openPathSummary`) takes a reader from it when its revision number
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
- Cause: the key is the hash code of the name or the next free number (`index/name/Names.java#setName`), and
  `releaseUnusedEntries` (line 249) frees it. Every record hashes the key, not the name, for example
  `node/json/ObjectNamedNumberNode.java#computeHash` and `node/xml/ElementNode.java#computeHash`. The comparisons look
  at the keys only: `diff/JsonDiff.java#checkNamesForEquality`, `diff/XmlFullDiff.java#checkNamesForEquality`, `diff/XmlStructuralDiff.java#checkNamesForEquality`.
- Repaired: the hash of a named record covers the text of its name, and the comparisons compare names
  (TXN-909 clauses 7 to 9, [write-up](docs/postmortems/name-key-in-node-hash.md)). FMT-504 gives a name
  another key only while the first name is still there, so the key was not enough as an input. Stored
  hashes of named records change.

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
- Cause: `utils/Compression.java#compress` and `decompress`. One static `Deflater` and one static `Inflater` serve the
  whole process without a lock. Calls: `access/trx/node/xml/XmlNodeFactoryImpl.java#createTextNode`, `createPINode` and `createCommentNode`,
  `node/xml/TextNode.java#getRawValue`, `CommentNode.java#getRawValue`, `PINode.java#getRawValue`,
  `node/delegates/ValueNodeDelegate.java#getRawValue` and `setRawValue`.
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
  (`ParallelBulkJsonImporter.java#assembleBytes` and `BulkJsonTreeAssembler.java#assemble`; neither touches
  `updateOperationsUnordered` or `suppressUpdateDiffs`), and
  `JsonNodeTrxImpl.serializeUpdateDiffsWithIngestPositions` writes a file
  for the empty list. A commit that wrote no file would be answered by the computed diff.
- Repaired: `JsonNodeTrxImpl.runBulkLoad` enters the loaded document as one insertion (FMT-218,
  `JsonBulkLoadSidecarTest`). The bytes of the store do not change, only the change file.
- Specification: JAPI-306, clause 4. FMT-218 protects against a file of another resource life and
  against damage, not against one that was written incomplete.

### 11. With FSST text compression, a column scan reads every compressed text wrong

- Wrong: a resource with `stringCompressionType(FSST)` (the default is `NONE`). The record of a
  compressed text is stored right and reads right through a transaction. The reader for column scans
  returns the same text with a symbol of the table before it, here `cataloguhttps://www...`.
- Cause: `page/KeyValueLeafPage.java#decodeFsstInto`. A compressed value begins with a
  header byte, `0x01` (`FSSTCompressor.HEADER_COMPRESSED`). `FSSTCompressor.decode` skips it;
  `decodeFsstInto` decodes it as the symbol with the number 1. It is used by
  `readFusedObjectNamedStringBytes`, and by that for the string column a page builds when it is
  put together from several fragments, and in `SirixVectorizedExecutor.java` at two places.
- History: `aCompressedTextReadsTheSameForAColumnScan`. Import 200 records with one long text each,
  commit, read one of them in both ways.
- Effect on queries: 2,000 records `{"city":<one of 40 texts>,"n":...}`, commit, set 6 of the numbers,
  commit. Pages with one fragment and pages with two are then beside each other.
  - `count(distinct-values(for $u in jn:doc('db','r')[] return $u.city))` answers 80, without FSST 40.
  - `for $u in jn:doc('db','r')[] let $c := $u.city group by $c return ...` gives 80 groups, without FSST
    40. No error is raised.
  - Equality, `ne`, `lt`, `contains`, `starts-with`, `min`, `max` and grouping by two fields were right,
    and everything was right after the first commit alone.
- Found by seed 8300017, in the comparison of the columns with the records. That comparison now leaves out
  the text columns of pages with a symbol table, as long as known findings are avoided.
- The records in the file are right, so a repair needs no change of the format.

### 12. A bulk import counts one occurrence of a name for another name

- Wrong: the stored count of one name and of its path class is one too low, and that of the document's first name
  one too high. When all uses but one are then removed, the count is 0: the dictionary drops the name and the path
  summary its path. The field that is left is stored, but has no name any more.
- Or: when the name occurs once in its chunk, the import ends with `path (1779, 'v61') was not pre-resolved for this
  build chunk` and stores nothing.
- When: `ParallelBulkJsonImporter`, a top-level array, and the 512th different field name, then the 1,024th, the
  2,048th and so on. About half of all sets of names are not hit, because the name keeps its place by chance.
- History: `BulkAssemblyEquivalenceOracleTest`, `aNameOfAnImportStaysAsLongAsOneFieldHasIt` (1,100 names with two
  records each; remove the first of each pair) and `parallelMatchesCursorForAnyNumberOfNames`.
- Cause: `FusedSliceAndScan.resolveName`. `insertName` puts the new name into the table and then lets the table grow,
  which gives every name a new place. The caller goes on with the old place, where there is now another name or none;
  an empty place reads as the first name.
- Found by seed 20000110 of the second search, as the refusal. The wrong counts were found while that was traced.
- Repaired: the caller goes on with the id of the name, which stays (FMT-502). The form of the bytes does not change;
  an import now stores the counts that the ordinary load stores.

### 13. A rename during a background flush goes on with a record whose page was given back

- Wrong: a rename reads the name, the path class and the neighbours of the field from memory that is given back and
  may hold another page. It ended with `Name dictionary 0 has no name with the key 42` or `The member's path class does
  not exist: -1`, and the transaction can only be rolled back. No wrong data was seen in a file.
- History: `ProjectionBuildThenEditTest.aRenameDuringABackgroundFlushKeepsItsRecord`. Commit an array of records, build
  a projection index, change a record, let the background flush start, rename a field.
- Cause: the first repair of case 3. Index maintenance inside the rename waited for the flush, and the end of a flush
  gives back the record pages.
- Found by seed 38000011. Repaired: the index does not wait (TXN-914,
  [write-up](docs/postmortems/rename-during-background-flush.md)). The stored form does not change.

### 14. A removed field marks its name as repeated for the object before it

- Wrong: a name has the flag of a repeated name (FMT-506) and no object has it twice. Answers stay right; queries over
  the field look at every member and read more.
- History: `RepeatedNameFlagTest.aMemberThatLeftDoesNotCountForTheObjectsBeside`. Of two empty objects one after the
  other, put a field into the second, remove it, put it into the first, all in one transaction.
- Cause: `RepeatedNames.memberRemoved` stored the key of the object minus one, which is the key of its neighbour.
- Found by `RepeatedNameFlagPropertyTest` with a seed that no run before had. Repaired (TXN-915,
  [write-up](docs/postmortems/repeated-name-flag-of-the-neighbour.md)). Of the stored bytes only that flag differs.

### 15. An old copy of a record answers for a page that stays in the log

- Wrong: the stored number of descendants, the hash or the links of a record. In the found history record 34741 has 6
  descendants and stores 5, from revision 83 on.
- History: seed 38900003 with a flush after every 6 changed pages (`-Dloss.flush=true
  -Dsirix.asyncFlush.maxLogEntries=6`); `CapturedRecordOfPinnedPageTest` needs one record, one long value beside it and
  a projection index. All of its four kinds of change fail before the repair.
- Cause: the projection index copies records before a flush. The copy counts until the page is put into the log again. A
  page the flush cannot write stays in the log and is changed without another put, so the next change starts from the
  copy. Repaired (TXN-314, [write-up](docs/postmortems/copy-of-a-record-on-a-pinned-page.md)). The form of the
  stored bytes is the same.

### 16. A finished background commit is taken for one whose thread has died

- Wrong: no stored data. The transaction ends with "Transaction is terminal after a durable commit cleanup failure"
  although its commit is durable and nothing failed.
- History: seed 59500340, `KEEP_OPEN_ASYNC_COMMIT` with a commit after every 2 changes, three writers side by side, once.
  `BackgroundCommitTest.aPartThatFinishesDuringALookIsNotGivenUp` brings it about every time.
- Cause: the part finishes between two reads of the call that waits for it. Repaired (TXN-707,
  [write-up](docs/postmortems/finished-part-taken-for-a-dead-thread.md)).

### 17. A flushed bulk load with FSST text loses its long values

- Wrong: on main the commit succeeds, and the long values of pages that were written before it cannot be reached any more:
  4 of 30 in a load of 9,000 records. Here the commit fails, and the load is lost with an error.
- History: seeds 62000051 and 62000099. Shortest: a resource with FSST text, a plain transaction, one
  `ParallelBulkJsonImporter.assemble` with more pages than the log holds, every 300th value with 1,023 bytes or more.
  The log of a plain transaction holds an eighth of the memory budget, so in practice this needs a large load.
- Cause: before a flush, samples for the symbol table are taken. That put the long values back into their pages as records
  not written yet. A page of a bulk load had been checked already, got new references without a place while it was encoded,
  and was written like that. Other pages wrote their long values again at every flush.
- Repaired (TXN-314, [write-up](docs/postmortems/sample-of-long-values-changes-the-page.md),
  `SymbolTableSampleOfLongValuesTest`).
- The search found it only after about six hours, because it needs FSST text, a large document of records, a bulk load and
  a flush at once.

### 18. A background commit that finishes as its time runs out is given up all the same

Found on 2 January by the model of the commit pipeline, after the end of a part, the return of its slot, the look of a
waiting call and the giving up had become steps of their own (`docs/model-checking/pipeline`), not by a random history.

Smallest example: a commit runs in the background and stands still behind its commit point for the stall time, which is
120 seconds unless it is set. A call that waits reads that the part is not finished. The part goes on, finishes, and is
about to give its slot back. The call now sees that the time is up and gives the part up. The revision is durable and
published, but the transaction accepts nothing but its close: "Transaction is terminal after a durable commit cleanup
failure". The changes behind that commit are lost, with this error. Specified is (TXN-707 clause 3): a part that is
finished must not be given up.

Repaired: the call gives up the step whose time has run out, and nothing if the part has left that step. The same held for a
part that goes on to its next step at that moment; then the resource could even be fenced although the commit succeeded. Tests:
`BackgroundCommitTest.aPartThatGoesOnAsItsTimeRunsOutIsNotGivenUp` and
[the write-up](docs/postmortems/part-given-up-as-it-goes-on.md).

### 19. An XML projection index does not notice an element inside a field

Found on 2 January by the first histories with XML projection indexes and sorted views (`-Dloss.forms=true -Dloss.json=false`,
seed 70000106, shortened from 112 steps to 11).

Smallest example: `<r><e><s>plain</s></e></r>` with a projection index over `/r/e` and its field `/r/e/s`. Insert an empty
element `x` behind the text, so that there is `<s>plain<x/></s>`, and commit. The value of a field is the one text directly
inside its element; a field with anything else has no value, and its column has to say so. An index that is built now
does: the field is there, without a value. The index that was there before still has the row `plain`, in the sorted view
as well, and does not say that it cannot hold the value. The other way round, when `x` is removed again, the row stays
without its value.

Why: the index looks up by the path class of a changed node whether it is concerned. The path class `/r/e/s/x` names none
of its fields, and lies below one; such a change was passed over. Changes that have no path class of their own, such as a
comment, and moves of subtrees were right.

Who sees it: a program that reads the index by the classes of `io.sirix.index.projection`. No query does, because
`create-projection-index` and the readers of the query engine exist for JSON only, where a field holds its value itself.

Repaired: a node directly inside the element of a field belongs to that field. Test: `XmlFieldContentProjectionTest`;
[write-up](docs/postmortems/xml-projection-field-content.md).

### 20. A record cannot be moved while the commit before is hardened

Found on 2 January by the same histories (seed 70000146, `KEEP_OPEN_ASYNC_COMMIT`).

Smallest example: the array `[{"a":1},{"a":2}]` with a projection index over its records and the field `a`, sorted by `a`.
A transaction with `KEEP_OPEN_ASYNC_COMMIT` sets the first `a` to 7. The next change makes the commit due, which is handed to
the background; the change is a move of the first record behind the second. It fails with "Revision must not be bigger
than 1!", because the sorted view looks for the old place of the record in the revision that is not published yet. The
index then asks for a rollback. What was committed is right; the changes after that commit are lost, with this error. In
XML the same happens when an element becomes a field by its new name. It depends on the time that the hardening takes, and
no versioning type is spared. A commit waits for the one before, so ordinary changes do not show it.

Repaired: the sorted view waits for the commit before, if it needs the old place of a record. Test:
`SortedViewBehindPipelinedCommitTest`; [write-up](docs/postmortems/sorted-view-behind-background-commit.md).

### 21. An XML rename does not tell the projection index that the paths are others

Found on 2 January by a history of the third search (seed 81000113, shortened from 363 steps to 5).

Smallest example: `<r><e><s>a</s></e></r>` with a projection index over `/r/e` and its field `/r/e/s`. Rename `r` to `v`. The
change fails: "XML projection record 2 at path class 2 is not at a record-set root path". Specified is (TXN-914) that the
index has no rows then, and gets them back when `v` is named `r` again. The changes since the last commit are lost, with
this error.

The same cause without an error: a transaction changes the text of `<q>`, which is no field, names the element `s`, which
is one, and changes the text again. The row keeps the value of before the last change.

Why: a path class whose only node is renamed keeps its number and gets a new name. The index remembers by number which
classes are records and fields. A rename in JSON makes it look them up again, one in XML did not.

Repaired: a rename in XML makes the index look them up again, as XML projections do here since `6dbdbc2d8`. Test: `XmlRenameProjectionTest`;
[write-up](docs/postmortems/xml-rename-with-projection.md).

### 22. A cursor reads pages that the flush has overwritten

Found on 2 January by the kind "forms with compressed texts" (seed 91000023, shortened from 601 steps to 2).

Smallest example: a JSON resource with `storeChildCount(false)`, a projection index over `/[]` that is declared on the empty
resource, and a bulk import of 72 KB. The import fails with an `IndexOutOfBoundsException`, or with a wrong number of records.

Why: a page that a bulk import has finished is encoded in place by the flush, over its records. The record and the change of
such a page are refused, the cursor of the transaction was not. Without child counts the end of the import counts the
records with that cursor. Repaired by TXN-924 ([write-up](docs/postmortems/cursor-on-a-flushed-page.md)).

### 23. The attributes of a moved element keep the old path when the page grows

Found on 2 January by the kind "names" (seed 91000030, shortened from 80 steps to 7).

Smallest example: `MoveInAFullPageTest`. `<r><a><e x="1" y="2"/></a>...<b/></r>` with 200 further names, in a page that is almost
full. Move `e` into `b`. Its path class gets a longer number, the record does not fit, and the page moves to a larger block of
memory. Specified is (TXN-911) that the attributes get the classes `/r/b/e/@x` and `/r/b/e/@y`. Found: they keep the classes of
`/r/a/e/@x` and `/r/a/e/@y`, whose parent does not exist any more.

Why: the cursor stands on the element, writes its class and reads from the old block how many attributes there are. That
block is free, and another thread may have written into it. It is the fault of case 13 in another place. The walk over the
moved subtree, and the renumbering of its DeweyIDs, read free memory in the same way; the repair is in the page and holds for
all of them (TXN-924, [write-up](docs/postmortems/cursor-in-a-growing-page.md)).

### 24. Without a path summary a path through an array fails

Found on 2 January by the first search with updating queries (`UpdateQuerySearch`, seed 20 of 40).

Smallest example: a store with `buildPathSummary(false)`, the document `{"a":[1,{"b":[2]}]}`, the query
`jn:doc('db','r').a[1].b`. Expected: `[2]`. Found: "Node couldn't be fetched from persistent storage!". The same for
`jn:doc('db','r')[].c`, for `append json 1 into $d.a[1].b` and for every other update of such a place.

Why: the optimizer asks the path summary whether a name occurs in the document at all, also in a resource that has none.
Nothing is lost. A resource has a path summary unless the store is made without one. Repaired by QRY-940
([write-up](docs/postmortems/query-without-path-summary.md)).

### 25. An index that could not be created closes the resource for every later change

Found on 2 January by the search with updating queries (seeds 1006, 1007, 1046 and 1052).

Smallest example, with the default settings: store `{"a":[{"s":"x"}]}`, run `jn:create-cas-index($d,'xs:QName','/a/[]/s')`. It fails,
as an index of this type cannot be built. Run `append json {"s":"z"} into $d.a`: done. Run it again: a
`NullPointerException`, now and after every new start. In a resource without a path summary the same follows each
attempt to create a CAS or a path index.

Specified is (TXN-912) that a change takes effect or is refused. Found: the creation is refused, and its definition remains in the
list of the indexes. The next commit writes the list. Whoever opens a transaction that writes sets up the
indexes of the list, and fails at this one.

What is lost: no stored value, all of them can be read. The resource takes no change any more, and no function removes the definition,
since that is a change as well.

Repaired: TXN-912, clause 3, now speaks of the creation of indexes. What can never be built is refused before the list knows of it, and
after any other failure the new definitions are taken out of the list again. Test: `FailedIndexCreationTest`.
[Write-up](docs/postmortems/index-that-could-not-be-created.md).

### 26. A name index without a path summary makes queries fail

Found on 2 January by the same search (seeds 1098 and 1100, and ten more), once case 25 was repaired.

Smallest example: with `buildPathSummary(false)`, store `{"a":[1,{"b":[2]}]}`, create the index with
`jn:create-name-index($d,'b')` and commit. `$d.a[1].b` ends with "Node couldn't be fetched from persistent storage!". Without the
index, or with a path summary, the answer is `[2]`.

Specified is (QRY-940) that an index gives what the scan gives. Found: a name index is the only kind that can exist without a path
summary. The query takes it, and then asks the path summary which of the nodes with the name are on the path.

What is lost: nothing. A query or an update that names such a place fails as long as the index exists.

Repaired: the rule is the one of case 24 (QRY-940, "No path summary"). Without a path summary the query is left to the scan. Test:
`PathSummaryOffTest`, four more cases that failed. [Write-up](docs/postmortems/query-without-path-summary.md).

### 27. A node that comes back with its old key has lost its history

Found on 2 January by the calls that no history had made (nodes that come back with their old key).

Smallest example: store `[1,2]` (revision 1; `2` has the key 3), remove it (revision 2), and let it come back with
`copyNodeWithKey` from revision 1 (revision 3). `getRecordChangeRevisions(3)` gives `[3]`. Read in revision 2, the history is
`[1, 2]`. The axis over all times gives revision 3 alone, the axis over the past gives revision 1 as well.

Specified is (VER-207) that the history has every revision in which the node exists and did not exist in the one before, and every
one in which it is gone. That is `[1, 2, 3]`.

What is lost: the history of this node in the new and every later revision. The older revisions themselves are intact. No query and
no function of the store uses this call; a program that uses the Java interface can.

Repaired by decision of 2 January: the call refuses a key that a committed revision has used
([write-up](docs/postmortems/removed-key-given-again.md)). A longer history alone would not have helped: the axes, `sdb:item-history` and
the check before a conditional write all rely on VER-104 and VER-208, by which a key is made once and only a revert brings a node back.
No part of the product makes the call. Five test classes do, and one test of them brought a committed key back; it is the test of the
refusal now.

### 28. An insert into a full index is refused

Found on 2 January by the long run with all index forms (seed 95000048, step 668, after 27 commits).

Smallest example: an index whose root is full and holds 31 leaves with the key bit 0 set, and one full node of 32 leaves. That node
is split at the key bit 3, which the root has too, into 31 leaves and one. Every page is in the file. One more key into a full
leaf of the 31 ends with `HOT structural height requires a resolved child page`.

Specified is (FMT-311, clause 3) that children of a node of height 1 are leaves and are not read for their height.

Found: the leaf left alone goes up to the node above without its page, as it should. If that node is full as well and has the same
key bit, it is split in the same step and asks for the height of each child. There the leaf is no longer known as one.

What is lost: nothing that was committed. The transaction fails and must be rolled back, and the same insert is refused every time.

Repaired: the split above is told which children come from the split below
([write-up](docs/postmortems/leaf-left-alone-in-a-double-split.md)).

### 29. An insert beside stored nodes is refused

Found on 2 January by the search over one index by itself (`HOTTrieSearch`, seeds 401121, 401628, 401774 and 402390, four of about 4,900
histories). In small random histories with one large value in each leaf it is 7 of 1,163.

Smallest example: an index of a kind with values of its own, such as a projection, and values of 40,000 bytes, so that a leaf holds
one. Put the keys `01ae 00e8 01e7 00d7 0132 0094`, commit, put `0074`. Without the commit it works.

Specified is that every value a leaf can hold goes into the index (FMT-309), and that a child branches only at key bits below the
top bit of its node (FMT-311, clause 1.2).

Found: `HOT insert did not keep what it did not change: a child it did not change has a top bit above that of its new parent`. The writer
takes some neighbouring children out of a node, or splits a node. The new node has fewer key bits, and its top bit may be less
significant than before. A child that stood in order below the old top bit may then branch above the new one. The writer has another way
for such an insert and takes it if it sees the contradiction. Since 1 January it looks at the changed children only. The last check
before the log does look at the stored ones, and it ends the transaction.

What is lost: nothing that was committed. The transaction must be rolled back, and the same insert is refused every time.

Repaired: the check by which the writer chooses its way asks the stored children too. They are in memory there, so no page more is read
([write-up](docs/postmortems/stored-child-above-its-new-node.md)).

### 30. A removal that is interrupted blocks the name, and then the database

Found on 2 January by the search over whole resources (`ResourceLossSearch`, seed 3008, after some 25 histories with 40 power losses each). Seeds 2, 3 and 2002 had left the same
companion behind without a later failure.

Smallest example (`ResourceRemovalCrashTest`): a resource with `validTimePaths` and its companion `removed$derived`. Remove it, and let the power fail
after the first barrier. Open the database and store a resource of the same name, with a companion, as one step.

Specified is that no removal that was begun is left in `resources/` after the next opening (TXN-407, clause 11), and that the next opening
carries out what the record of a store decides (TXN-407, clause 6).

Found:

- After the first power loss the next opening leaves `removed$derived` where it is. The store ends with `Could not move resource ... removed$derived`, each time.
- If the power fails in that store after its record was written, no opening of the database succeeds any more, for any resource in it: the opening
  has to move the new companion to a name that is taken.

Why: `removeResource` takes the resource away first and its companion afterwards, in two renames. Each other removal in the same class takes
the companion first. Nothing looks for a companion without its resource.

What is lost: no stored byte. But nothing in the database can be reached until the directory is deleted by hand.

Who can meet it: a program that stores a resource as one step and declares temporal aggregates before it is published. `jn:store` and
the REST server declare them only later. They take the old companion over, and no answer becomes wrong: each revision in it is
held against the time and the identity of the new one before it answers. So for them only space stays in use, and sums of removed records
stay on the disk.

Repaired: the companion goes first. What a crash leaves in between is the complete resource, which makes its companion again. The count of renames and
barriers is the same ([write-up](docs/postmortems/companion-left-alone-by-a-removal.md)).

### 31. A backup right after an opening fails

Found on 2 January by the search over whole resources, once it took backups between its calls: 7 of the first 7 histories with power losses. It
needs no power loss. In 120 backups of a small closed database three failed.

Smallest example (`BackupBeforeFirstMaintenanceTest`): a resource with `validTimePaths` and its companion, closed. Open the database, start a
backup, and let the maintenance of the companion do its first pass while the backup copies.

Specified is that the revision which a backup pins stays until it is copied, and that a backup does not start while the history of a companion
has to go back (TXN-613, TXN-614).

Found: `Copy of resource second$derived at revision 1 failed`, because `Revision 1 was removed from ... while it was copied`.

Why: when a database is opened, the maintenance looks in its first pass how much of the companion belongs to the resource, and removes the
rest. There is something to remove after a crash, and always if no temporal aggregate is declared. The backup asks whether a removal is pending. Before the first
pass the answer is no, for nobody has looked.

What is lost: nothing. The backup says that it failed and removes its target, and the next one mostly succeeds.

Repaired: if nobody has looked yet, the question looks itself and removes what has to go, under the same lock. 500 backups of a closed
database, none failed ([write-up](docs/postmortems/backup-before-first-maintenance.md)).

### 32. A column of whole numbers over XML holds the wrong number

Found on 2 January by the search, once its XML texts had numbers at the limit of a double.

Smallest example (`XmlProjectionFormatTest`): `<rs><r a='9007199254740993'/></rs>` with a projection whose column `a` holds whole numbers.

Specified is that such a column holds whole numbers up to 2^53 in magnitude, and that any other text gives a cell which is present without
a value and never a wrong value (TXN-916, item 4). The number and the flags of the column together give back the text (FMT-312).

Found: the cell holds 9007199254740992, and the column says that every text is the plain form of its number. Texts like `9007199254740992.5`, `1.00000000000000000001`
and `1e-400` also get a whole number, but there the column says that the text has another form.

Why: the text is rounded to a double first, and the limit and the question "is it whole?" are asked of the double. 2^53 + 1 rounds to 2^53.

What is lost: nothing in the document. The index holds a wrong number. No XML query reads such an index yet; the first one that does would
print the wrong number, and indexes written until then would keep it. The model of the tests (`XmlProjectionOracle`) had the same fault.

Repaired: both questions are asked of the digits while they are read, without another pass or object. Such a cell has no value now, as the rule says; the layout is
unchanged ([write-up](docs/postmortems/limit-asked-of-the-rounded-number.md)).

### 33. An interrupted restore passes for a database

Found on 2 January by the search over whole resources, in 2 of some 60 histories with 40 power losses each.

Smallest example (`UnfinishedRestoreTest`): restore a backup, and lose the power after `dbsetting.obj` was made in the target and before its contents
were forced.

Specified is that the target of an unfinished restore does not pass for a database, and that the settings enter it last, once everything
else is durable (TXN-614, clause 7).

Found: `Databases.existsDatabase` says yes, and opening it fails with "the file does not end with a last member 'checksum'".

Why: a backup writes the settings into a file of another name and renames it. A restore copies them to their final place, where the name is
there before the contents.

What is lost: nothing. The backup is whole, and the target is refused before anything of it is read.

Repaired: the restore writes its settings with the method of the backup ([write-up](docs/postmortems/restore-settings-in-place.md)).

## Seen, and not a fault by the specification

- A commit of a transaction with a pre-commit hook may fail with "Database notification admission is temporarily stopped for retirement"
  while another handle of the same database closes, and a backup that ends closes one. TXN-801 allows it. The transaction keeps its changes
  and can commit again. An application that does not know this takes it for a failed commit, so waiting a short time would be kinder.
- An integer value index keeps one key for everything beyond 64 bit at either end, so a range that ends
  there gives candidates outside of it when the index is read directly. Queries look at the values again
  and were right in 15 of 15 comparisons with and without the index.
- A bulk import (`ParallelBulkJsonImporter`, `BasicJsonDBStore.createParallel`) ends with a
  `NullPointerException` when the transaction commits by itself in the middle: a transaction with
  `KEEP_OPEN` or `KEEP_OPEN_ASYNC_COMMIT` and fewer nodes to the next auto-commit than the import has,
  or the store with `-Dsirix.import.asyncFlush=false`. The import goes on with the writer, or the pages,
  of the epoch that was closed (`NodeStorageEngineWriter.java#prepareRecordPageViaKeyedTrie`, `PageLayout.java#getBitmapWord`). The caller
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

## What was done in the first search

### Method

- **Model**: the complete document of every revision in plain Java collections, and from it the expected
  content of each index, the hashes, the counts, the change file and the diffs.
- **Histories**: random, each from one seed that is printed with its settings. JSON and XML; insert, replace,
  rename, move and removal of subtrees; texts from empty to several hundred KB; arrays with thousands of
  members; commits without a change; revert, truncation, rollback; commits in the middle (auto-commit);
  close and reopen; several resources in one database; indexes made and removed on the way.
- **Check**: in a new process, every revision completely (order, axes, keys, values, hashes, counts, path
  summary), every index by full scan, point and range reads, change files, diffs between random pairs, travel
  through time, and since 14:30 UTC also the columns in the pages and the XML text as another parser reads it.
- **Interrupted writing**: the writer is a child process that is ended with SIGKILL at a random moment and goes
  on afterwards. For a power loss, the writes that were not yet forced are dropped or torn.
- **Damage**: one random bit of a stored page is turned, then everything is read.
- **Small memory**: page caches of a few pages, pages written out in the middle of a transaction.
- **Queries**: aggregates in the past with and without the temporal index, filters, groups and sums over
  columns, and `xn:diff` scripts that are run against the old revision.

### Numbers

Searched from 11:14 to 15:55 UTC, 4.7 hours, with several processes side by side on four cores. The
numbers hold what ended without a failure. A seed that was run again counts again.

| | |
| --- | --- |
| Histories | 3,597 |
| Commits | 399,001 |
| Edits | 832,137 |
| Revisions compared completely | 352,089, with 97.6 million nodes |
| Revisions read while the writer was at work | 388,127 |
| Index checks | 364,467 |
| Diffs between two revisions | 61,579 |
| Change files applied | 15,819; 7,558 more were refused, all of them after a power loss |
| Travels through time | 32,936 |
| Kills | 1,098, in 5,225 lives of a writer |
| Interrupted commits | 1,474 there completely, 2,984 not there at all |
| States after a power loss | 4,072 |
| Aggregate queries | 71,088; 54,548 answered by the index, 14,638 refused |
| Column values compared with their records | 7.7 million in 100,781 columns |
| Queries over columns | 4,223 |
| Scripts of `xn:diff` run | 3,798 in 346 histories; 936 refused, none wrong |
| Bulk imports | 156 |

No acknowledged commit was lost by a kill or a power loss, and no commit was there in part.

Histories by versioning type and window, those of the query search counted as well:

| | 1 | 2 | 3 | 8 | 32 |
| --- | --- | --- | --- | --- | --- |
| Full | 205 | 173 | 199 | 174 | 191 |
| Incremental | 204 | 213 | 182 | 200 | 205 |
| Differential | 184 | 197 | 192 | 225 | 250 |
| Sliding snapshot | 205 | 199 | 145 | 164 | 184 |

Histories by back end: `FILE_CHANNEL` 2,693, `MEMORY_MAPPED` 1,033, `IN_MEMORY` 163. What needs a second
process, a kill, a power loss or a turned bit cannot be done with `IN_MEMORY`.

### Turned bits

28,960 bits, one at a time: 17,611 were reported, after 11,349 every answer was right, and no answer was
wrong. In 81 cases the report was an exception that does not name a damaged page.

"No need" counts turned bits whose whole page could be destroyed as well without changing an answer: no read
needed it, or a copy or a second way gave the answer. This was looked at only in the later runs, so the
number is a lower bound.

| Place | Turned | Reported | Right | of these no need | Wrong |
| --- | --- | --- | --- | --- | --- |
| beacon 1 | 368 | 0 | 368 | 132 | 0 |
| beacon 2 | 344 | 0 | 344 | 110 | 0 |
| data superblock | 345 | 345 | 0 | 0 | 0 |
| index definitions | 295 | 292 | 3 | 0 | 0 |
| settings of the database | 354 | 354 | 0 | 0 | 0 |
| change file | 175 | 0 | 175 | 65 | 0 |
| settings of the resource | 396 | 396 | 0 | 0 | 0 |
| page `changeLog` | 483 | 0 | 483 | 108 | 0 |
| page `deweyId` | 2,173 | 0 | 2,173 | 726 | 0 |
| page `hotIndirect` | 553 | 275 | 278 | 65 | 0 |
| page `hotLeaf` | 2,308 | 1,728 | 580 | 173 | 0 |
| page `indirect` | 695 | 644 | 51 | 8 | 0 |
| page `names` | 2,659 | 2,305 | 354 | 102 | 0 |
| page `nodeHistory` | 1,456 | 480 | 976 | 281 | 0 |
| page `overflow` | 1,835 | 1,282 | 553 | 177 | 0 |
| page `pathIndex` | 2,328 | 734 | 1,594 | 577 | 0 |
| page `pathSummary` | 2,263 | 2,009 | 254 | 85 | 0 |
| page `projection` | 719 | 258 | 461 | 104 | 0 |
| page `records` | 2,736 | 2,156 | 580 | 153 | 0 |
| page `revisionRoot` | 2,262 | 2,068 | 194 | 10 | 0 |
| page `temporalAggregate` | 479 | 0 | 479 | 111 | 0 |
| page `validTime` | 664 | 353 | 311 | 73 | 0 |
| page `valueIndex` | 2,297 | 1,345 | 952 | 352 | 0 |
| revision record, older than the last 16 | 43 | 43 | 0 | 0 | 0 |
| revision record, one of the last 16 | 126 | 27 | 99 | 99 | 0 |
| revision records, earlier runs | 242 | 155 | 87 | 2 | 0 |
| revisions superblock | 362 | 362 | 0 | 0 | 0 |
| all | 28,960 | 17,611 | 11,349 | 3,513 | 0 |

- **Noticed when the page is destroyed, but not when one bit is turned**: 62 times a revision root at
  the beginning of the file. The 23 that were looked at are the root of revision 0, of which other revisions
  read only the envelope. Read as revision 0, each of 167 damaged bytes was
  reported. Once an overflow page of a projection index: all 8,600 bits of three such pages were then turned,
  8,275 were reported and after 325 the content was the same, probably because the compressed form then
  points to another copy of the same bytes.
- **`temporalAggregate`, `changeLog`, `validTime`: these numbers say little.** Most turned bits lie in old
  versions that no query reads. Aimed at the two youngest pages, the index either answered rightly or
  stopped answering and the query found the right answer without it. A page whose damage is not reported is
  only known to have given no wrong answer here.
- **`deweyId`**: every read had a second way to the answer, so no damage was ever reported.
- **Change files** are refused when damaged, and the diff is computed.
- **Revision records**: the last 16 are mended from their copy in the beacons, older ones are reported.

## The second search

Run on the repaired state, on 2 January 2027, in several parts of together about seven and three quarter hours, with up to ten processes on four
cores and new seeds from 20,000,000 on. Nothing that the first search left out was left out here (`-Dloss.avoid=false`): long
compressed XML texts, compressed texts of several threads, arrays among the records of a projection index, names with the
same hash code, and the text columns with a symbol table. It found cases 12, 13, 15, 16 and 17. All are repaired, and their
histories run to the end. Case 14 came from a property test that ran beside it.
The last hour ran with all 17 cases repaired and found nothing more.

What was added, because the first search was short there:

- **Text columns**: `TextColumnSearch`, random histories with and without FSST compression and with and without a
  projection index, queried in every revision: groups, distinct values, filters, order. 1,502 histories and
  141,181 queries, besides 390 histories and 14,524 queries of `ColumnSearch`.
  With the fault of case 11 put back, 2 of 20 histories found it.
- **Change log and valid time in the turned bits**: the bits are aimed at the youngest pages, which queries read.
- **Bulk imports with kills and power losses**: two of five writers import again and again and are killed meanwhile.
- **Two writers on two resources at the same time**: 216 histories in which every resource has a thread of
  its own, 224 with several databases in one process, and a part of the kills and power losses.
- **Names**: 75 histories with up to 1,500 field names (case 12).
- **Released memory** is overwritten in every second history since case 13, and transactions flush in the background after a
  few changed pages instead of several hundred. With the fault of case 13 put back, the fourth history found
  it. The same runs found case 15.
- **Pages that stay in the log**: 222 histories in which a flush cannot write long values (`-Dloss.pin=true`), and 463 of every
  other kind, since case 15. With its fault put back, 4 of 10 found it.
- **Compressed texts, bulk loads and flushes in one history**: 692 histories since case 17, which the mixture above
  met only after about six hours. With its fault put back, one of 12 found it.

| | |
| --- | --- |
| Histories | 8,828 |
| Commits | 473,335 |
| Edits | 1,683,732 |
| Revisions compared completely | 525,450, with 277.3 million nodes |
| Revisions read while the writer was at work | 1,012,761 |
| Index checks | 507,236 |
| Diffs between two revisions | 106,294 |
| Change files applied | 66,857; 27,572 more were refused, after a power loss |
| Kills | 1,885, in 4,994 lives of a writer |
| Interrupted commits | 1,821 there completely, 3,449 not there at all |
| Aggregate queries | 22,002; 43,426 answers by the index, 4,029 refused |
| Column values compared with their records | 185.5 million in 1,390,936 columns |
| Scripts of `xn:diff` run | 5,557 in 500 histories; 1,258 refused, none wrong |
| Bulk imports | 1,532 |

No acknowledged commit was lost, and no commit was there in part. Histories by back end: `FILE_CHANNEL`
4,050, `MEMORY_MAPPED` 1,322, `IN_MEMORY` 257.

Turned bits, no answer was wrong:

| Place | Turned | Reported | Right |
| --- | --- | --- | --- |
| page `changeLog` | 790 | 734 | 56 |
| page `projection` | 5,183 | 4,031 | 1,152 |
| page `temporalAggregate` | 780 | 20 | 760 |
| page `validTime` | 3,266 | 2,358 | 908 |
| everything else | 16,220 | 10,808 | 5,412 |
| all | 26,239 | 17,951 | 8,288 |

## The third search

From 2 January 2027 on. New in the histories, each by its own option, so that the older ones stay as they were:

- `-Dloss.forms=true`: projection indexes of every form, in JSON and XML. Columns of whole numbers, decimals and doubles, texts,
  booleans, days, times and sets of texts, sorted views over one or two fields, indexes that are built while the document is
  loaded, several files imported into one resource before and behind what is there, and subtrees moved and copied from one
  record to another. Every cell is compared with the record, and a cell that a column cannot hold has to be marked. The sorted view
  is compared key by key with one that the test makes from the document.
- `-Dloss.held=N`: a reader keeps its transaction and compares its revision N times while the writer goes on.
- `-Dloss.reverting=N`: one of N steps reverts to an older revision, also between commits in the background.
- `moved`: a finished store goes through a backup that is restored, and in JSON through an export that is imported. Both are
  compared with the model, a writer goes on in them, and they are compared again.
- `-Dloss.ways=true`: documents and fragments come in as text through both parsers, as items and as lines. Each loader has to make
  the nodes that the model says.
- `-Dloss.calls=true`: members written in one call, XML subtrees replaced by a text or by an older subtree, moves to the left,
  several XML changes as one, and the question what became of a commit.
- `PartitionSearch`: files of records as one array, as an array in an object and as lines are cut into partitions and imported by
  several writers at once, with an index made before the last commit. Read one after the other, the parts have to be the file; a
  writer then goes on in each.
- `ResourceLossSearch`: whole resources are replaced, created several at once, given up half way, removed and written to, some with the hidden
  companion that keeps the temporal aggregates. The writer runs below the recorder, and each state that a power loss may leave is
  opened, compared and written to again. What a call did has to be there once it returned; of a call in which the power failed, all or
  nothing (TXN-405, TXN-407). The model of the power loss now moves a directory with all that is in it. One state in
  three lies right after a call returned. Between the calls the database is backed up and the backup restored: both are complete
  once the calls returned, and what a power loss leaves of them is refused or complete (TXN-614). With the barriers on directories taken out, each of three histories failed within 40 states.
- `-Dloss.copies=N`: one of N steps starts a backup, and the writers go on while it copies: with commits, reverts, truncations and new
  indexes. The copy is slowed down after each file. Every backup is restored and compared in full with what was committed at its start,
  and in the last one a writer goes on. With a backup that reads the head of the file late, each of five histories fails.
- In every JSON history, one step in ten tries to give a node the key that a node of a committed revision has or had. The call has to
  be refused, and cursor, keys and revision stay as they were (case 27).
- `XmlUpdateQuerySearch`: updating queries over an XML document, each change made in a plain tree as well; every revision is
  compared, and scans of the value, path and name index are compared with a count in the tree.
- `PeriodSearch`: JSON and XML records with a period of validity. The functions for an instant, in the newest and in old
  revisions, with and without the index, and the temporal aggregates have to say what a plain list says. With `-Dloss.copies=N`
  backups run beside the changes, and what was restored from each has to give the same answers and take more changes.
- A second power loss: `lose` leaves one state of a power loss behind, a new writer goes on with it, and `power` with `-Dloss.base`
  builds the states of the second loss on top of it.

- `HOTTrieSearch`: one index by itself, with raw keys that differ in few bits, and with small leaves. In two of three histories the
  first revision is a tree of a random valid shape, mostly of full nodes, which a store reaches only after many commits. Each
  change goes into a store that was just opened, so that no page is in memory. Every revision is compared with a sorted map. It
  was written after case 28, and found case 29.

The first 50 XML histories with forms found cases 19 and 20.

### Mutants of the repairs of cases 12 to 17

The script of the repository ran PIT over the changed lines. Two runs were needed, since the first one ended after three of eight classes.

| Run | Mutants | Killed | Timed out | Survived | Not covered |
| --- | --- | --- | --- | --- | --- |
| first, three classes | 44 | 32 | 6 | 2 | 4 |
| second, the other classes | 34 | 21 | 0 | 10 | 3 |

- The two survivors of the first run, and two of the second in `KeyValueLeafPage`, were gaps. Tests made from the rules close them
  (`SymbolTableSamplesOfAPageTest` for the page).
- The other eleven of the second run are in `ProjectionIndexChangeListener`. The run did not know the tests of cases 19 and 20. Put in by
  hand, each of the eleven makes at least seven of their tests fail. The list which tells the run about tests names them now.
- The four not covered in the first run are copies, made by the compiler, of one release of a slot in
  `AbstractNodeTrxImpl.runBackgroundPart`. Two are reached when something fails at the very end of a part, and a test does that now
  (`BackgroundCommitTest`). The other two need a failure of the method that catches every failure. Nothing reaches them.

The repairs of cases 27, 28, 30, 31 and 32 got mutants by hand, 23 in all, each run against the tests of its case. 19 were killed at once. Two
showed gaps, which tests made from the rules close now: a companion that has to follow its source back is not copied (case 31), and a
fraction with more zeros than the exponent that is kept (case 32). Two change nothing that can be seen, both in the removal of a
resource: a companion has no companion of its own, and to remove one that does not exist does nothing.

## What the search does not reach

As of the evening of 2 January 2027, sorted by how likely a loss is there. The order follows what the search has shown: nearly every case
came within the first hundred histories of a kind that had never been drawn before, and few from more seeds of an old kind. Cases 28 and 29 are the
exception: one needed 27 commits in a store with every index form, the other some 1,100 histories. So an area that no random history has entered ranks first, and rare shapes of
a structure that is searched already come next. "Random tests" counts the test classes of the project that work with seeds or properties there.

Done since the first version of this list: export, import, backup and restore with a writer that goes on; updating queries over XML; every
way in, also in partitions; periods of validity in queries; the calls that no history made (case 27 came from them); conditional writes
and commits that a hook refuses.

| No. | Not reached | Why a loss is likely there | Random tests | Proposal for the week from 10 January |
| --- | --- | --- | --- | --- |
| 1 | **Whole resources that change, with a power loss in it**: an import in partitions, a backup that is restored, an export that is imported, and a commit of an old reader beside them | Replacing, creating and removing are searched since the evening (`ResourceLossSearch`), and that found case 30 within some 25 histories. The others move whole directories too, and are searched without a power loss only | 1 to 5 each, none for the creation | Must. The same search with these calls, and with a second loss while the next opening cleans up |
| 2 | **Rare shapes of an index tree**: several full nodes above each other, one child alone on its side, a tree of four levels | Cases 28 and 29. `HOTTrieSearch` builds such trees on purpose. It found case 29 after some 1,100 histories, but not case 28 again when that repair was taken out | 13 | Must. One process for the whole week, with more weight on full nodes, until it finds case 28 by itself |
| 3 | **Queries that use an index** in old revisions, in XML beside the scans, and through each function that scans one | The search compares the indexes themselves, and answers only through a few kinds of queries. An XML projection index is read by no query at all | many, with fixed documents | Must. Random queries with and without the index, the answers compared |
| 4 | **Many writers in one process for hours**: several databases, small caches and a small memory limit, each thread checked by its own model | Case 9 came from two threads. The longest run with several threads lasted minutes | 8 | Must. One process does nothing else |
| 5 | **Errors of the disk in the middle of a history**: no space, a failed barrier, a short read | The project tests each place once. In a history they meet caches and commits in the background, where cases 16, 18 and 20 were | some | Should. The preloaded recorder can return errors, too |
| 6 | **Sizes**: more than 2^31 nodes, documents of some GB, over 5,000 revisions, one record page with thousands of versions | The counters have 64 bits in the file, and 32 bits in some arrays in memory. Seed 6300075 with 4,111 commits could not be compared | none | Should, two runs: one document of 20 GB, one resource with 100,000 commits. They need a machine with 64 GB of memory |
| 7 | **A disk that loses power** | Power losses are made from the recorded writes. The recorder takes the order of the system calls, and a real disk may keep less than it says | the simulator | Should. A virtual machine that is switched off, some hundred times. Not possible in this environment |
| 8 | **Switches of the process** (`sirix.*`, 210 names in the code; how many of them change how pages are written has not been counted) | The defaults are searched, and seven others. The project promises the same answers for all of them | few | Should. Draw one switch for each history |
| 9 | **Calls that are still missing**: commits by time, `AfterCommitState.CLOSE`, `truncateTo` between commits in the background, hooks after a commit that write into another resource | Each is one more way to the same code. Most of their neighbours are searched now | 0 to 4 each | May |
| 10 | **Value kinds**: an empty name, names and texts with control characters, numbers beyond the range of a double, 1,000 digits, the same name twice in an object | 44 such documents were stored and read once, with and without FSST and five indexes: all came back or were refused with the reason. The partition search has some of them, no history has changed them | some | May. Added to the values of the histories in an hour |
| 11 | **The split of a period of validity** | Specified, and no operation performs it yet | the layers below it | As soon as it exists: must, with a model of its own |
| 12 | **Vector index, encryption with a change of the key, `LevelOrderAxis`, `xn:diff` with names that hold a dot** | Small areas with few users. Encrypted pages themselves are in the histories with rare settings | 12 for vectors | May |
| 13 | **What lies on top**: REST server, Kotlin API, MCP server, command line, SAX and Jackson adapters | They write through the same calls. A loss there would be a wrong call | few | May. One run of the end-to-end tests per day |
| 14 | **Back ends `IO_URING` and `S3`** | Their modules are not in this repository | 1 each | No, unless 1.0 ships them |

Old revisions cannot be pruned in this version: only the error and the reading of such a record exist. Once there is such an operation, it
belongs beside No. 1, since cases 5 and 7 came from truncation, its nearest relative.

### Proposal for the week

Nos. 1 to 4 have to be in the search before the week starts; each is a day of work or less. A week of more seeds for what is searched today would
mostly repeat what is known. Nos. 5 to 8 should be in it from the third day at the latest, and a fault found in them starts the week again only if
it loses or falsifies data. No. 7 needs another machine, No. 6 a larger one. Nos. 9 to 14 can follow after the release.

- **Share of the time**, for four processes: one for Nos. 1 and 3, one for No. 2, one for No. 4 with small caches, and one for all kinds that
  found cases so far with new seeds, among them the long histories with every index form. This machine writes and compares 90 to 400 histories
  an hour in one process, by kind.
- **What counts as a clean week**: no new case, at least 2,000 histories for each of Nos. 1, 3 and 4, at least 20,000 for No. 2, and at least 500
  for each of the four versioning types in each of them. Of the long histories at least 200 with more than 500 steps, because of case 28. Hours
  alone say little: a kind that fails at once and is skipped also runs for a week.
- **A check of the search itself**: once in the week, five repairs are taken out, one at a time, and the search has to find each of them
  within a day. Case 28 is one of the five.

### Smaller gaps

- **Not compared**: seed 6300075, a history of 4,111 commits. The writer ended without a failure, the comparison ran out of memory and time.
- **Encryption with LZ4** is accepted when a resource is created and refused by the first commit. Nothing is lost, but the refusal
  belongs to the creation.
- **Texts of a column region in string segments** are not resolved by the comparison.
- **Format check**: the formatter of the project could not be loaded, so the style of the new test code was
  not checked with it. Some lines are longer than 120 characters.
