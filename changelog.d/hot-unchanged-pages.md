---
section: Fixed
---
- **A commit no longer stores HOT index pages it did not change.** An insert copied the whole route
  to the leaf its search ended at before it had decided where the key belongs. When the key got a
  leaf of its own, that leaf and the nodes below the change went to disk again with nothing new in
  them: as a full image under every versioning type, and with a fragment chain one entry longer. The
  path, name, CAS, valid-time, projection, temporal aggregate and change log indexes now find the
  place of the key first and copy only what the operation changes. Putting an equal value or a
  posting the index already holds copies nothing. In a series of 40 commits of 4 inserts each the
  index pages take 7 to 48 percent fewer bytes, depending on the index and the versioning type. The
  on-disk format, every query result and the public API are the same; stores written before stay
  readable. A leaf that takes the slot of one the same transaction merged away is stored whole;
  before, its unchanged entries could be missing from the new revision. An insert searches its
  leaf once instead of twice, and so does the rebuild of a path or name leaf from its fragments. New
  spec requirement TXN-313 defines what counts as a change and what each versioning type stores for it.
