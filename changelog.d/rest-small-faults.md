---
section: Fixed
---
- `DELETE` of a node records `commitMessage` and `commitTimestamp`; `plan=true` returns the plan
  for a windowed query too; `POST /logout` accepts the object `POST /token` returned; the
  serializers and the command line refuse a start node the revision does not hold instead of
  writing the whole document
  ([JAPI-313](spec/JAPI-java-api.md#japi-313--a-serializer-starts-at-the-node-it-is-given)).
