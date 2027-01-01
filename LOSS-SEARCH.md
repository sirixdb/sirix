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
