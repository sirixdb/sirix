---
section: Fixed
---
- **The history of a node is complete after a revert.** `getRecordChangeRevisions`,
  `scanRecordHistory`, `scanValueRuns`, `RecordRevisionsLookup`, `PreparedLongReader`,
  `sdb:item-history` and `jn:last-existing` read the stored record-to-revisions entry, which after
  a revert omits the revisions between the revert's target and the revert, and the revert itself.
  The reader now completes it from the last-revert revisions
  ([VER-207](spec/VER-versioning-bitemporal.md#ver-207--node-history-across-reverts)); nothing
  stored changes, and a history without a revert, or of a node created after the last one, costs one
  lookup as before. `jn:last-existing` of a node in the newest revision opens that revision only, and
  `jn:all-times` opens no revision from before the node was created. Also fixed: a commit
  that wrote a node twice listed its revision twice, and the history scans of an XML resource
  created with `storeNodeHistory` visited nothing. `sdb:item-history` on a resource without a stored
  history (XML, and JSON with `storeNodeHistory` off) omitted the revisions a revert changed; it now
  reports them. `sdb:is-deleted` opens one revision instead of two.
