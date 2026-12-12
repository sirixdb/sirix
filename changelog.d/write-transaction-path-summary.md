---
section: Changed
---
- **A write transaction reads its path summary once, not once per commit.** Every commit used to
  replace the transaction's path summary by one that decoded every path node again on its next path
  operation, and on a JSON resource that stores update diffs the commit decoded the summary of the
  new revision once more. A long-lived writer paid work in proportion to the number of paths on
  each commit, however small its change. The transaction now keeps the summary it holds over its
  own commits and lends it to the update diff for the new revision's paths. A diff that reports
  deletions still reads the previous revision's own summary, once for the whole diff rather than
  once per deleted node. Nothing a reader observes changes: update diffs, path summaries and
  revisions are byte for byte what they were. A revision import, a rollback and a revert read the
  summary from the storage as before.
  No measured figure is quoted for the saving yet: the write-path acceptance of
  [TXN-908](spec/TXN-transactions-durability.md#txn-908--write-path-timed-acceptance) is pending a
  dedicated timing run.
- **Maintaining descendant counts allocates nothing per operation.** The count maintenance of an
  insert or a delete no longer fetches the changed record a second time, no longer creates a
  closure when a count field changes its encoded width, and installs the path node the summary
  already holds instead of decoding its record.
