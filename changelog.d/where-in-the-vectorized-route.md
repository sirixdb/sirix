---
section: Fixed
---
- **`where` gives the same answer on every route
  ([QRY-208](spec/QRY-query-execution.md#qry-208--the-vectorized-route-decides-where-as-the-interpreter-does)).** The
  vectorized executor counted nothing for `where $r.n` over numbers, everything for `where not($r.n)`, and gave an answer
  where a comparison of a text with a number, or of an array with anything, is an error. `ne` between a text and a
  number is an error now, as the language asks, and a stored decimal between -1 and 1 is true as a condition.
