---
section: Fixed
---
- **Grouping and distinct values of mixed numbers.** `group by` and `count(distinct-values(…))` over a field with
  integers and doubles from 2^53 on, such as `1e21` beside `0`, failed with `BIDY0300`; so did a stored `-0.0`.
