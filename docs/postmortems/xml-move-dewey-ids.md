# Moving an XML subtree on a resource that stores DeweyIDs

- **Fix / issue:** no issue; the change that adds
  [JAPI-305](../../spec/JAPI-java-api.md#japi-305--stored-deweyids-follow-the-document).
- **Symptom:** a move of an XML subtree failed with "Transaction is already closed!" or with a
  `NullPointerException` in `NodeStorageEngineWriter.prepareRecordPageViaKeyedTrie`. Moves that
  returned normally could store DeweyIDs that were repeated, out of document order or below a wrong
  parent.
- **Trigger:** `useDeweyIDs(true)`, a commit, an automatic commit, a rollback or a `revertTo`, then a
  move of an element with a child, an attribute or a namespace in the same write transaction. The wrong
  DeweyIDs need no boundary: move `<m><x a="1" b="2"/><y a="1" b="2"/></m>`.

## Root causes

1. **A kept writer.** `XmlDeweyIDManager` stored the storage engine writer of its construction. Each
   boundary closes that writer and gives the transaction a new one. The moved node itself was prepared
   through the current writer, everything below it through the closed one.
   Both reported failures are this one fault. The check that a writer is open is a Java `assert`. With
   assertions it reports the closed transaction. Without them the call runs on into the page cache
   fields a closed writer has set to null. Of 40 seeded histories, 32 failed with the first message
   with `-ea`, 32 with the second without it, and none with either after the writer was asked for per
   operation.
2. **Counters without an owner.** The level-order walk counted attributes and namespaces and reset the
   counters at the next structural node. Two neighbours without children follow each other without one,
   so the second element continued the count of the first and derived its DeweyIDs from the element.
3. **A cursor left on a namespace.** On the moved element, the loop over the namespaces asked for
   namespace `i` while standing on namespace `i - 1`. That move does nothing, so the predecessor was
   renumbered twice and the namespace kept its old DeweyID.
4. **A rounding step onto the left bound.** `SirixDeweyID.newBetween` halves the distance and makes an
   even result odd by subtracting one. For an odd left division and a distance of three the result is
   the left division: between `1.17` and `1.20.17` it answered `1.17`. Inserts reach this as well as
   moves, on XML and JSON.
5. **A commit inside a removal.** Found by the same histories, and the same cause as 1. A removal
   between two texts merges them through the public `setValue`, which may commit automatically. The
   removal then went on with a hashing object of the closed writer. Without hashes it published a
   revision whose removed subtree was gone but still linked, and reading that revision failed.

6. **A length nobody checked.** The DeweyID of a node always stays in its page slot, which holds 1,021
   bytes of it. Neither an insert nor a move looked at the length, on XML and JSON. The page noticed at
   the commit: "DeweyID metadata exceeds the side-slot ceiling". By then the transaction could not be
   saved. The fields of a JSON object field share the slot, so their limit is lower and depended on the
   kind of value. A division that overflowed was found as late.
7. **A walk that threw on its way.** The check that a node is not moved below itself walks the cursor up
   to the root and moves it back at the end. When it found the moved node, it threw from there. A move
   to the left is carried out as one behind the left sibling or below the parent, and a refusal left the
   cursor there. A move beside the document root was not refused at all: to the right it unlinked the
   node and then failed on the missing parent.

8. **A record read through offsets it does not have.** Found while the automatic modes were tried, and
   independent of DeweyIDs and of XML. A record in a page has one of two forms: filed under its kind, with
   a table of field offsets, or in the generic form, filed under kind 0. A page that has no room left keeps
   a changed record beside its heap, and the next flush of `KEEP_OPEN_ASYNC_FLUSH` writes it in the
   generic form. `AbstractNodeReadOnlyTrx.bindWritePageSlot`, the cursor of a write transaction, parsed
   the kind of such a record rightly and then read its fields through the missing table. The read
   path, the storage reader and both node factories ask for the kind first; this one place did not. It
   takes many edits of one page: 9 moves of an element with 200 children, or 13 values for each of 480
   texts. The edits seen failed with an `IndexOutOfBoundsException`, and nothing wrong was stored.

## Why tests missed it

`UpdateTest` compares the DeweyIDs after single moves of one small document, each in a transaction
that had not crossed a boundary. The other XML move tests do not read DeweyIDs. No test compared the
stored DeweyIDs with the document over a sequence of edits, and none removed a node between two texts
in an auto-committing transaction. The refused moves were tested for the exception only, not for what
they leave behind, and no test reached a DeweyID of more than a few dozen bytes. No test edited one page
in `KEEP_OPEN_ASYNC_FLUSH` until it was full and then read it through the same transaction.

## Without assertions

The kept writer loses no DeweyID silently. Every case tried failed with the `NullPointerException`, and
the transaction then allows only a rollback. With automatic commits on main, 60 histories each in
`KEEP_OPEN` and `KEEP_OPEN_ASYNC_COMMIT` failed that way, and every stored revision was right.

## Other places that keep what a boundary replaces

| Place | Verdict |
| --- | --- |
| `XmlDeweyIDManager` | faulty, fixed |
| `XmlNodeTrxImpl.remove`: hashing object held across a nested `setValue` | faulty, fixed |
| `WtxBulkRecordSink`, `BulkJsonTreeAssembler`, `ParallelBulkJsonImporter`: writer, node factory and path summary writer held for one import | faulty in a transaction that publishes by count (`KEEP_OPEN`, `KEEP_OPEN_ASYNC_COMMIT`, `CLOSE`), not fixed here |
| `JsonDeweyIDManager` | sound: asks for the writer per operation |
| `InsertPos` | sound: asks per call |
| `AbstractNodeReadOnlyTrx.cachedWriter` | sound: set again with the page transaction |
| `AbstractNodeTrxImpl.freshlyInsertedCursorWriter` | sound: compared by identity only |
| `RecordToRevisionsIndex` | sound: gets the new writer |
| `XmlNodeFactoryImpl`, `JsonNodeFactoryImpl`, `AbstractNodeHashing`, `JsonHashingMutation`, `PathSummaryWriter` | sound: built again at every boundary |
| Index listeners for paths, values, names, valid time and projections, `ProjectionChangeLog` | sound: built again at every boundary |
| `DescendantCountMaintenance` and its path counterpart | sound: take the writer as an argument |
| `RankPassDictionaryAppender` | sound: its boundary callback commits and hands it the new writer |
| `PageBackedVectorStore`, index builders | sound: live for one call that does not commit |

The table comes from reading the code. A walk over the live objects of a write transaction confirms it: from
the transaction and its session it followed about 30,000 objects after a commit, a rollback, a `revertTo`
and automatic commits in each mode, with name, path, CAS, projection and valid-time indexes. On main it
found `XmlDeweyIDManager` and nothing else. Here it found no holder in use. One listener of a passed
revision's index controller remained in the session's cache; it is cleared before that controller is
used again. Vector and temporal aggregate indexes were not walked.

The bulk import is reproduced by `BulkJsonTreeAssembler.assemble` of an array of 200 objects in
`beginNodeTrx(3)`: "Transaction is already closed!". The database's own loader uses
`KEEP_OPEN_ASYNC_FLUSH`, which keeps the writer, and passes. Asking for the current writer would not
be enough: the assembler links a container when it closes, so a revision published in between would
hold unlinked containers. [TXN-905](../../spec/TXN-transactions-durability.md#txn-905--commit-boundaries-inside-an-import)
owns that behaviour.

## Regression tests

`./gradlew :sirix-core:test --tests '*XmlMoveDeweyIdTest' --tests '*XmlDeweyIdHistoryTest' --tests '*XmlDeweyIdHistoryPropertyTest' --tests '*SirixDeweyIDRelationsTest' --tests '*XmlAutoCommitMoveAndImportTest' --tests '*DeweyIdLengthLimitTest' --tests '*RefusedMoveTest' --tests '*WriteCursorOnFullPageTest'`

Each class fails on the code before the fix and passes after it; the runs are recorded in
the historical evidence attached to https://github.com/sirixdb/sirix/pull/1681. `JsonMoveDeweyIdTest` guards the JSON counterpart.

## Lesson

Keep the transaction, not its writer; see [the lessons](../LESSONS.md).

### Integration finding: an extra length scan on every insert

The original guard counted the encoded length and then the factory's encoder counted it again. The
real JSON insert regression observed two counts for the same divisions. A shallow ID fits even at
the largest encoding tier, and a deep successful insert can use the bytes it has already encoded in
the factory. The move path still counts without creating an encoded array. JAPI-305 now states the
work contract, which `DeweyIdLengthLimitTest#anInsertCountsItsNewDeweyIdOnlyOnce` exercises at both
lengths.
