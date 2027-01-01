# A stored XML document with two root elements

- **Fix / issue:** no issue; the change that adds
  [JAPI-304](../../spec/JAPI-java-api.md#japi-304--an-xml-document-has-at-most-one-root-element).
  It takes the change of the difference import from the first version in
  [#1679](https://github.com/sirixdb/sirix/pull/1679).
- **Symptom:** a write transaction, or a node of the query module, inserts or moves an element beside
  the root element, and the commit stores a document with two root elements. Such a document is no
  XML: it cannot be parsed again after serialization.
- **Trigger:** `<r><a/></r>`, then `insertElementAsRightSibling`, `insertElementAsLeftSibling`,
  `insertElementAsFirstChild` on the document node, `moveSubtreeToRightSibling(a)` on `r`,
  `copySubtreeAsFirstChild` on the document node, an import at the first place, `XmlDBNode.append`,
  `prepend`, `insertBefore` or `insertAfter` with an element, or the update expression
  `insert node <s/> into xn:doc(...)`.

## Root causes

1. **The rule was asked of a position, by two callers.** `AbstractShredder.processStartTag` and
   `XmlNodeTrxImpl.copyNode` refused an element when the caller asked for a sibling position and the
   cursor stood at the top level. The first child of the document node was no sibling position, so it
   was not asked, and the single-node inserts and moves never asked. The same rule refused a permitted
   element: one beside a comment in a document without a root element.
2. **A replacement inserted first.** `replaceNode` put the new node beside the old one and removed the
   old one afterwards. For the root element that is a document with two root elements in between. An
   exception between the two steps left that document in a transaction which could be committed.
3. **The difference import copied the new root element beside the stored one** and left the removal of
   the stored one to its delete phase. The edit script that replaced this import does the same, on
   purpose, so that a part which becomes the document keeps its keys. It runs as one change: nothing
   is published in between, and the end of the script asks the rule.
4. **A call kept its writer.** A call on an `XmlDBNode` of a read transaction opens a writer. It closed
   that writer only after a `DocumentException`; after a refusal by the core the writer stayed on the
   session with no owner, and no later write could open one of its own. `append` with a node kind closed the
   writer also after success, with its change still pending, and `prepend` with a node kind used the
   read transaction as a writer and failed with a `ClassCastException`.
5. **A cursor on the wrong node.** `setName` and `setValue` leave the cursor on the record object that
   the writer reuses for every record it prepares. `remove` relinked the parent, which bound that
   object to other nodes, and read the keys of the siblings and the parent from it afterwards. Rename
   an only child and remove it: the cursor ended on the document node, and the next
   `insertElementAsFirstChild` made a second root element. `OverallTest`, a random walk over the API,
   did this on every run and stored two root elements; the new rule made it visible.

## Repair

`remove` reads the three keys before it changes anything
([JAPI-317](../../spec/JAPI-java-api.md#japi-317--the-cursor-after-an-xml-removal)).

The rule stands in the three inserts and in the one move that can put an element at the top level.
It asks the document. Imports and copies insert through these calls and have no rule of their own any
more. A replacement of the root element removes the old element first, inside a publication scope in
which no commit is possible, and marks the transaction rollback-only when the content fails.

## Callers that build documents step by step

All places outside the tests that insert or move a single element were read. The import, the copies,
the update shredder, the examples and the benchmarks insert one root element into an empty document
and go on below it. Three callers needed a second element at the top level for a moment: both forms of
`replaceNode`, `XmlDBNode.replaceWith` and the difference import. `ModificationVisitor` inserted an
element beside whatever node its random choice met, the root element included; it now leaves the top
level alone. An element below another node costs one comparison of a parent key the insert read
before, too.

## Cost, compared with 266721b057

Allocated bytes per operation on the calling thread, the lowest of 14 passes of 256 operations, on a
resource with a path summary and without indexes. "Before" is 266721b057; "after" is the state with
the replacement of [JAPI-314](xml-replacement.md) and the joined texts of
[JAPI-316](xml-joined-text-index.md).

| Operation, below the root element | Rolling hashes: before | after | No hashes: before | after |
|---|---:|---:|---:|---:|
| `insertElementAsFirstChild` | 504 | 504 | 696 | 696 |
| `insertElementAsLeftSibling` | 528 | 528 | 720 | 720 |
| `insertElementAsRightSibling` | 528 | 528 | 720 | 720 |
| `insertTextAsFirstChild`, then `remove` | 648 | 464 | 920 | 736 |
| `insertCommentAsRightSibling`, then `remove` | 832 | 472 | 1072 | 712 |
| `insertElementAsRightSibling`, then `remove` | 816 | 816 | 1200 | 1200 |
| two texts and an element, `remove` of all | 3208 | 3024 | 3952 | 3768 |
| `moveSubtreeToRightSibling` | 1072 | 1072 | 1568 | 1568 |
| `setName` | 1207 | 1207 | 1316 | 1316 |
| `replaceNode` of an element by `<n/>` from a reader | 54096 | 53297 | 54272 | 53523 |

An import of 20,001 nodes allocates 1133 bytes per node, opening a reader 2824 bytes and a scan of
these nodes 4784 bytes in all, before and after. The stored bytes after an import and after 20 small
commits are equal in all four versioning types, with and without hashes, for example 118,243 and
174,872 more with `SLIDING_SNAPSHOT` and rolling hashes. A removal without a value index and without
path statistics no longer decodes the value it removes, which is where the smaller numbers come from.
`XmlRootElementGuardBudgetTest` keeps the edits below the root element free of the rule: the same
bytes and the same page lookups beside 0 and beside 300 top-level comments. Time was not measured.

## Why tests missed it

The refusals of the import and the copy were tested at the two sibling positions only, beside a root
element that had no neighbours. No test counted the root elements of a stored document, and no test
let a call on a read node fail with anything but a `DocumentException`. One test of the REST module
added a second document to an existing resource and expected success, and `AttributeAxisTest`
inserted a second root element by itself. The cursor after a removal was tested only for nodes that
the transaction had not changed.

The first revision-acquisition tests checked only mocked calls, so they could not detect lost
contents or a writer retained by a real resource. `XmlDBNodeRootElementTest` now checks literal
serialized documents before and after reopening the store, and commits an edit with a real writer
after a refused acquisition. Only the reader's revision number is substituted to exercise an
unavailable revision; acquisition, refusal, cleanup and the next writer use the real engine.
Committed rootless documents are also serialized through `XmlSerializer`.

Review counterfactual checks on 2026-12-31 used the two replacement tests independently.
Reverting the newest reader's edit target to the preceding revision made
`aCallOnTheNewestRevisionPreservesItsContents` fail: the expected document was
`<!--c--><r><a><s/></a><late/></r><?q y?>`, but the committed document lacked `<late/>`.
Skipping `release` in the acquisition failure handler made
`aWriterThatCannotShowTheRevisionOfTheNodeIsReleased` fail because the real session still
had a running writer. Each Gradle run exited 1. Both deliberate changes were restored;
the complete `XmlDBNodeRootElementTest` class passed with unchanged product code.
The focused command was `./gradlew :sirix-query:test --tests
io.sirix.query.node.XmlDBNodeRootElementTest`; unrelated allocation, translator-threshold
and generic temporal-reader dependency test tasks were excluded from the final runs.

- **Regression test:** `XmlSingleRootElementTest`, `FMSERootElementTest`, `XmlRemoveCursorTest`,
  `XmlRootElementGuardBudgetTest` and `XmlDBNodeRootElementTest`, for example
  `./gradlew :sirix-core:test --tests 'io.sirix.access.node.xml.XmlSingleRootElementTest'`. On
  266721b057, 14 of the 19 cases of the first class failed.
- **Lesson:** put a rule about a document where the node is linked, and ask the document, not the
  position a caller names. See [LESSONS](../LESSONS.md).
