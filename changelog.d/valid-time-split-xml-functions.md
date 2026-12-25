---
section: Added
---
- **Queries can change or delete XML records for a part of their valid time.** `xn:update-valid-time-portion($records, $from, $to, $patch)` and `xn:delete-valid-time-portion($records, $from, $to)` do for the elements of an XML resource what the `jn:` functions do for JSON records, and return the same JSON object with the pieces of every record. The paths of the patch name child elements and attributes, such as `address/city` or `@status`. At the instant of a split `xn:valid-at` returns both neighbours; use `xn:open-bitemporal` for exactly one.
