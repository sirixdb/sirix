# Bug: arrays of different revisions and documents were equal, two readings of one object were not

- Fix / issue: the commit that adds this file.
- Symptom: `equals` of a stored array compared the node key only, so the arrays with the same key in two revisions, two
  resources or two databases were equal, and a slice was equal to every other slice of the array. A stored object was
  equal to itself as a Java object only. The engine gathers the pending updates of one array or object in a hash table:
  updates of two arrays were taken for updates of one, those of one object for updates of several. An object that was
  read before an update showed the new value of the field afterwards, although it is an item of the older revision.
- Trigger: a query that updates arrays of two documents of the same shape; a context item that two queries update.
- Root cause: a node key is unique within a resource only. The new value was written to the memo of field values, which
  otherwise holds what was read from the item's revision.
- Why tests missed it: no engine version before compared stored items, and no test read an item after its update except
  one, whose expected value held the fault.
- Regression test: `StoredItemIdentityTest` (7 of 10 cases failed before).
- Lesson: an identity names everything that the key is relative to ([lesson](../lessons.d/stored-item-identity.md)).
