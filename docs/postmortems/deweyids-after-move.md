# Bug: DeweyIDs after a move

- Fix / issue: [TXN-921](../../spec/TXN-transactions-durability.md#txn-921--a-value-is-stored-exactly-or-the-call-fails)
- Symptom: with `useDeweyIDs(true)` a move after a commit of the same XML writer threw a `NullPointerException`. Without
  a commit it returned, and nodes of the moved subtree had IDs of the old place, IDs out of document order, or the ID of
  another node.
- Trigger: any move after a commit; and a moved element with attributes, namespaces or several children.
- Root cause: three. `XmlDeweyIDManager` kept the storage writer of the transaction it was made in, which a commit
  closes. It numbered attributes and namespaces with counters over a walk by levels, so that those of different elements
  shared a count. It took the node visited before for the left sibling, which it is only among the children of one
  parent, and read the second namespace of an element from the first.
- Why tests missed it: the tests moved elements without attributes and once per writer.
- Regression test: `XmlMovedSubtreeDeweyIDsTest`, `XmlFidelityPropertyTest`.
- Lesson: see [the lesson](../LESSONS.md). The other holders of a storage writer were read; all of them are renewed after
  a commit, a rollback and a revert.
