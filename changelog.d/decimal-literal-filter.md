---
section: Fixed
---
- **Filters with a decimal literal select the numbers the comparison selects.** `$r.x ne 2.5` selected
  no integer, with and without a projection index. A count with `$r.x ne 3` failed with
  `bit:BIDY0300` when the field also held decimals or doubles. A disjunction with `eq` and a literal
  very close to an integer selected that integer, and one whose bounds had decimals but no double
  between them selected nothing
  ([QRY-904](spec/QRY-query-execution.md#qry-904--a-filter-decided-by-columns-compares-as-the-language-does),
  [write-up](docs/postmortems/2026-12-decimal-literal-filter.md)).
