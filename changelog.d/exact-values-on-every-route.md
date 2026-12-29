---
section: Fixed
---
- **Queries, imports, HTTP and MCP store the number they are given.** A query update stores integers beyond 32 bits,
  stored items, dates and URIs, which it cut to 32 bits or dropped; an array or object that holds a large double, and
  `jn:import` of a computed value, keep the double. A query prints a stored double or float so that it reads back as
  the same number (`1e10` was printed as `1.0E1`). `PUT` keeps decimals instead of rounding them to a double, and
  answers 400 instead of 500 for a body that is not JSON. The MCP tool `sirix_update` takes only JSON numbers, `true`
  and `false`. NaN and the infinities are refused, because JSON has no text for them (TXN-921).
