---
section: Changed
---
- **A commit no longer writes a container page that did not change.** The path-summary, name, CAS,
  path, DeweyID, vector, projection, valid-time, temporal-aggregate and change-log containers of a
  revision root were written by a commit whenever the transaction had touched them, also when the
  image was byte-identical to the one the previous revision stored: the path-summary container by
  every commit of a resource with a path summary (64 bytes), the DeweyID container by every commit
  of a resource that stores DeweyIDs (40 bytes), the name container by every commit whose
  transaction read a name (136 bytes), and a CAS container by every commit that consulted the index
  without changing it (48 bytes). The commit now compares the image it would write with the stored
  one and, when they are equal, lets the new revision root reference the stored page
  ([TXN-312](spec/TXN-transactions-durability.md#txn-312--a-commit-writes-no-unchanged-page)).
  Counted on a JSON resource of 64 small objects with one value changed per commit and one
  transaction per commit (sliding snapshot, window 3): a commit went from 5 page frames and 1,104
  bytes to 3 frames and 904 bytes; with DeweyIDs from 6 frames and 1,152 bytes to 3 frames and 912
  bytes; a commit without a change from 3 frames and 504 bytes to 1 frame and 304 bytes. A resource
  without a path summary is unchanged at 3 frames and 904 bytes. The decision reads no
  page: the transaction keeps the stored container it copied. A transaction on a resource with a
  path summary or DeweyIDs serializes these one or two small containers once more when it starts. The format and the content of every revision are unchanged.
