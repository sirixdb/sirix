# Bug: DeweyIDs of a moved XML subtree

- Fix / issue: found while reviewing [#1680](https://github.com/sirixdb/sirix/pull/1680);
  [JAPI-114](../../spec/JAPI-java-api.md#japi-114--deweyid-of-a-cursor-position), clause 1.
- Symptom: Two faults on XML resources that store DeweyIDs. Moving a subtree after a commit of the
  same transaction failed with `Transaction is already closed!`. Moving an element that declares two
  or more namespaces gave the first namespace the DeweyID of a later one and left the later one its
  old DeweyID, so that two nodes could share one and a namespace did not lie below its element.
- Trigger: `useDeweyIDs(true)`; `moveSubtreeTo…` after `commit()`; `moveSubtreeTo…` of an element with
  several namespaces.
- Root cause: `XmlDeweyIDManager` kept the storage engine writer its transaction began with, which a
  commit replaces. Its JSON counterpart asks for the current one. The loop over the namespaces of the
  moved element read the DeweyID of the previous namespace and then asked for the next one while the
  cursor was still on the previous one. A namespace has no namespaces, so the move failed, nobody
  looked at its result, and the new DeweyID went to the node the cursor had stayed on. The loop over
  the attributes returns to the element first.
- Fix: the manager asks for the engine with every move, and returns to the element between namespaces.
- Why tests missed it: Moves were tested in a transaction of their own and with one namespace each.
- Regression test: `CursorDeweyIdTest.aSubtreeThatMovesGetsNewDeweyIdsAtEveryPosition` and
  `CursorDeweyIdTest.anElementThatMovesRenumbersEveryAttributeAndNamespaceOfItsSubtree`; both fail before
  the fix. The second one requires all DeweyIDs of the document to be distinct and every node to lie
  below its parent.
- Not repaired by the fix: DeweyIDs that such a move stored earlier. Moving the element again
  renumbers them.
- Lesson: see [LESSONS.md](../LESSONS.md).
