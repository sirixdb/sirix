---
section: Added
---
- **Send the new version of a JSON document and see what changed, in one call and without a query:**
  `JsonNewVersion.store(session, document)` commits the text as the next revision and returns the
  difference. Text that is not exactly one JSON value is refused and changes nothing. It is the
  import of `jn:import`, which now uses the same code
  ([JAPI-118](spec/JAPI-java-api.md#japi-118--a-new-version-in-one-call)).
