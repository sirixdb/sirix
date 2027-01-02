---
section: Fixed
---
- **A name keeps one key when a name with the same hash is removed.** With `Aa` and `BB` in a document, removing
  every `Aa` and inserting `BB` again gave `BB` a second key, and lookups found only one part of the records. The
  dictionary now keeps the entry of a removed name while another entry stands directly behind it (FMT-503).
