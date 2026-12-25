---
kind: row
---
| A record that grew out of its full page was kept as a copy; the object the caller went on changing no longer reached it, and texts, hashes and names were lost without an error. | Store a record after every change that can resize it, before the next change of the same object. Test each writing operation in a full page and compare every record with a model. | [Writes lost in a full page](postmortems/2026-12-25-writes-lost-in-a-full-page.md), `FullPageWriteTest`, `FullPageWritePropertyTest` (TXN-912) |
| A JSON move read its record before the point where the transaction may flush, although the same fault had been repaired for XML. | Repair a fault in every data model that has the operation, and give both the same test. A check for a changed epoch must notice each kind of epoch; reading again needs no check. | [Writes lost in a full page](postmortems/2026-12-25-writes-lost-in-a-full-page.md), `JsonAutoCommitMoveTest` (TXN-912) |
