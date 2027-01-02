# Bug: what a failed load had inserted could be committed

- **Fix/issue:** found while #1679 was compared with the state of main. Requirement:
  [TXN-315](../../spec/TXN-transactions-durability.md#txn-315--a-load-that-fails-commits-no-part).
- **Symptom:** `new XmlShredder.Builder(...).build().call()` with the text `<s><t/>` throws. A caller that catches the
  exception and calls `commit()` stored `<s><t/></s>`, a document nobody wrote. `[1,{"a":2},` through a JSON loader was
  stored as `[1,{"a":2}]`. A comment before an element that is refused as a second root element stayed and was
  committed, and so did the first nodes of a subtree copy whose source could not be read to its end.
- **Trigger:** A load through a write transaction that the caller opened, which fails behind its first node.
- **Root cause:** The rule stood in `insertSubtreeAs...` and not in the loaders, although the loaders can be called by
  themselves. The XML loader had it for one case only, a text behind the place of insertion: there a commit would have
  lost that text, and the repair was limited to what had been lost. The requirement said so in as many words: without a
  following text the failure behaviour does not change.
- **Who was affected:** All loaders that take a writer: four for JSON and the JSON difference import, two for XML, the
  streaming loader of the REST server, `XmlDBNode` with a parser, handlers derived from `AbstractShredder`, and the
  subtree copies of both formats. REST requests, the command line, MCP and the query functions open their own writer
  and do not commit it after a failure.
- **Why tests missed it:** The tests of broken content went through `insertSubtreeAs...`, or asked for the exception
  and then closed the writer. None called `commit()` after a loader had failed. The random histories had no step that
  calls a loader by itself.
- **Fix:** Each loader compares the mutation count of the transaction with the one before the load. If it changed, the
  transaction becomes rollback-only and the failure of the load is thrown as it is. A handler that is driven by its
  caller does the same as soon as it has inserted a node. A load that succeeds reads the count once more; nothing is done
  per node.
- **Regression test:** `FailedLoadTest` (42 of 61 cases failed before), `FailedContentOfAnOpenWriterTest` (4 of 12),
  `FailedStreamingLoadTest` (8 of 12), and the steps `SHRED` and `SHRED_BROKEN` of `XmlTopLevelHistoryPropertyTest`.
- **Lesson:** A rule about what may be committed belongs to everything that writes, not to the convenient entry. After a
  test of a failure, commit, and look at what is stored.
