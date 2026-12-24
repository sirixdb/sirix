---
section: Fixed
---
- **Filters with a double literal, and filters at zero over stored negative zeros, select the same
  rows with and without column scans.** A filtered count such as `$r.x gt 9007199254740992e0`
  compared integers and decimals with the exact value of the literal; XQuery compares two doubles.
  Integers above 2^53, and decimals that share one double with the literal, were counted wrongly. A
  stored `-0.0` was treated as `0`, although it orders below it. Single comparisons, conjunctions,
  disjunctions, negations, filters over several fields and filtered group counts were affected
  ([write-up](docs/postmortems/2026-12-column-filter-double-literal.md)).
