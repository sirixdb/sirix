---
section: Changed
---
- **After an import a changed field is one `update`, and its history goes on.** `jn:import` matched
  old and new nodes by similarity only: a field whose text changed much, or a nested object of which
  half or more changed, was deleted and inserted again under a new node key. A field that keeps its
  name, its place and its JSON type now keeps its node key
  ([JAPI-308](spec/JAPI-java-api.md#japi-308--a-new-version-keeps-the-identity-of-its-fields)).
