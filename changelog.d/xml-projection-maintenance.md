---
section: Fixed
---
- **A projection index on an XML resource follows every edit.** Renaming the only record or an element
  above the records, and a date in another form, no longer fail the edit. Renaming an attribute, inserting
  an element in a field and records inside records give the right rows. Texts such as `1d` or `0x1p3` are no
  longer numbers, and an index can be created before the document has a record (TXN-916, FMT-312).
