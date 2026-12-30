---
section: Fixed
---
- **Names with the same hash stay apart in every reader.** Name counts, axis filters, aggregate queries over a field and
  the metadata prefix of printed XML revisions could take one name for another, such as `BB` for `Aa` (TXN-921).
