---
section: Fixed
---
- **XML names and hashes are no longer lost when a page of records is full.** The new prefix of a
  renamed element could be lost, and hashes could be wrong after a move, an insert or an import. A move
  could also change the hashes of a resource that stores no child counts. None of these reported an
  error. Resources written by an affected version keep the wrong values; write them again from the
  source.
- **`setBooleanValue` works on array elements in every revision.** From revision 64 on it could fail with
  a `NullPointerException`.
- **Replacing a member's value and moving JSON records work across an automatic flush.** With
  `KEEP_OPEN_ASYNC_FLUSH`, `replaceObjectRecordValue` could fail with a `ClassCastException`, and a move
  could link the wrong records.
- **Moves and XML renames work when they make a page grow.** They could, rarely, read their record from
  memory that already held another page. A JSON or XML move then linked wrong records or failed
  half-way, and `setName` failed half-way.
