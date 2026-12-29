---
section: Fixed
---
- **After an import a changed field is one `update`, and its history goes on.** `jn:import` matched
  old and new nodes by similarity only and counted each plain field twice, so one changed field was
  enough to replace the whole object around it in an array, under new node keys. The count is right
  now, and the members of a matched object are matched by name and JSON type first
  ([JAPI-308](spec/JAPI-java-api.md#japi-308--a-new-version-keeps-the-identity-of-its-fields),
  [write-up](docs/postmortems/import-counted-a-field-twice.md)).
