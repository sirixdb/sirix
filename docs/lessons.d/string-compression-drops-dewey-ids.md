---
kind: row
---
| A pass that rewrites records at commit lost the DeweyID behind each record, because no test combined compression with stored DeweyIDs. | Test a feature that rewrites records together with every option that stores something beside the record, and assert that the rewrite took place. | [Compressed strings](postmortems/string-compression-drops-dewey-ids.md), `CursorDeweyIdTest` |
