---
section: Fixed
---
- **Repeated member names.** A lookup by a PATH or NAME index gives the member of a name that an object has twice once,
  the first one, as a query without the index does. `D[].a` over `[{"a":1,"a":2}]` gave both
  ([QRY-940](spec/QRY-query-execution.md#qry-940--an-index-gives-what-the-scan-gives) lists what is still open).
