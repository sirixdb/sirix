---
section: Fixed
---
- **Queries with an index.** A CAS, PATH or NAME index gives the same items as the query without it. Wrong before were
  filters over two or more names (`[?$$.c.b eq 1]` gave `c` and not the item), arrays in arrays, `ne`, variables of a
  `for`, a single result that is an array, and texts compared with `lt` or `le` when a field is null. An order
  comparison with a truth value does not use the index.
