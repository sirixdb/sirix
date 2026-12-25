# Bug: A node taken from a write transaction changed later

- Fix / issue: found while reviewing [#1680](https://github.com/sirixdb/sirix/pull/1680);
  [JAPI-114](../../spec/JAPI-java-api.md#japi-114--deweyid-of-a-cursor-position), clause 2.
- Symptom: A node returned by `getNode()`, `getNameNode()` or `getValueNode()` of a write transaction
  could become another node. After `setValue` on one text node, a node taken there had the node key,
  the DeweyID and the value of the next text node that was edited.
- Trigger: a resource without hashes (the default); edit a node, call `getNode()`, edit a second node
  of the same kind, read the first node. With rolling hashes, moving a subtree did it.
- Root cause: `getNode()` returned the node the cursor holds. That is a copy while the cursor only
  reads, but an edit leaves the object it worked on under the cursor. That object is the one reused
  for every record of its kind the transaction prepares for modification, or the record the page
  keeps on the heap. A node taken before an edit had the mirrored fault: the edit changed the very
  copy that had been handed out. Since the cursor leaves the DeweyID on the page, such a node could
  in addition read its DeweyID from a page that was released by then.
- Sibling: `getKind()` of the node taken from a JSON object returned `ARRAY`, and from the JSON
  document node `XML_DOCUMENT`: constants in two immutable wrappers.
- Fix: in a write transaction these three methods return a copy nothing else refers to. A read
  transaction changes nothing and returns the node of the cursor as before. The wrappers return the
  kind of their node.
- Why tests missed it: The tests took nodes from positions the cursor had only moved to, and compared
  the DeweyID alone.
- Regression test: `CursorDeweyIdTest.aNodeTakenAfterAnEditStaysAsItWas`,
  `CursorDeweyIdTest.aTakenNodeHasTheKindOfItsPosition` and `CursorDeweyIdPropertyTest`, which compares
  every taken node with what the cursor said when it was taken, over random edits of both models.
  Page frames are wiped when they are released, so a stale read is not right by chance. All three fail
  before the fix.
- Lesson: An object that escapes from a cursor is a copy no edit can reach; see
  [LESSONS.md](../LESSONS.md).
