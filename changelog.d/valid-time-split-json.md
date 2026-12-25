---
section: Added
---
- **Embedded Java programs can change or delete JSON records for a part of their valid time.** `ValidTimeSplit.update` and `ValidTimeSplit.delete` take a writer, the node keys of the records and a half-open range, and keep what each record says before and after that range as records of its own. All records of a call become visible in one revision or not at all, an updated record keeps its node key, and the result names the pieces of every record that was split. The writer must have no pending change, and the caller commits. See [the specification](spec/VTP-valid-time-split.md).
