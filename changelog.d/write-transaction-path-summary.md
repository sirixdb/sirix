---
section: Changed
---
- **A write transaction reads its path summary once, not once per commit.** Every commit used to
  replace the transaction's path summary by one that decoded every path node again on its next path
  operation, and on a JSON resource that stores update diffs the commit decoded the summary of the
  new and of the previous revision once more. A long-lived writer paid work in proportion to the
  number of paths on each commit, however small its change. The transaction now keeps the summary
  it holds over its own commits, lends it to the update diff for the new revision's paths, and
  works the previous revision's paths out from the path nodes it removed and renamed since. Nothing
  a reader observes changes: update diffs, path summaries and revisions are byte for byte what they
  were. A revision import, a rollback and a revert read the summary from the storage as before.
  Allocation of one committed subtree deletion in the write benchmark drops from 11.5 MB to 2.9 MB
  on JSON and from 1.07 MB to 0.94 MB on XML; a single committed insert on JSON drops by 6 %.
- **Maintaining descendant counts allocates nothing per operation.** The count maintenance of an
  insert or a delete no longer fetches the changed record a second time, no longer creates a
  closure when a count field changes its encoded width, and installs the path node the summary
  already holds instead of decoding its record.
