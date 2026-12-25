---
section: Fixed
---
- **Writes are no longer lost when a page of records is full.** With string compression (FSST) a commit
  could store wrong texts for most strings of a page that held many long ones. In XML documents the new
  prefix of a renamed element could be lost, and hashes could be wrong after a move, an insert or an
  import. None of these reported an error. Resources written by an affected version keep the wrong
  values; write them again from the source.
- **`setBooleanValue` works on array elements in every revision.** From revision 64 on it could fail with
  a `NullPointerException`.
- **Replacing a member's value and moving JSON records work across an automatic flush.** With
  `KEEP_OPEN_ASYNC_FLUSH`, `replaceObjectRecordValue` could fail with a `ClassCastException`, and a move
  could link the wrong records.
