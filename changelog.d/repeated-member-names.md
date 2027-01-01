---
section: Fixed
---
- **Repeated member names.** If an object has a name twice, as in `[{"a":1,"a":2}]`, every query sees the first member. So
  did a query without an index; `sum(for $r in D[] return $r.a)`, a filter, a group, a projection index and a lookup by a PATH
  or NAME index also counted the later ones. The path summary now records which names are repeated, and a query over such a
  name is left to the scan ([QRY-940](spec/QRY-query-execution.md#qry-940--an-index-gives-what-the-scan-gives),
  [FMT-506](spec/FMT-disk-format.md#fmt-506--the-flag-of-a-repeated-member-name)).
