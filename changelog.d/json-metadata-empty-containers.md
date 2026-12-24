---
section: Fixed
---
- **An empty object is `{}` in every JSON resource read.** With `withMetaData` and without
  `maxLevel`, `maxChildren` or `numberOfNodes`, the empty object of an object member was written
  `[{}]`. It now reads `{}`, over REST, on record pages and in the CLI, and the `openapi.yaml` no
  longer admits `[{}]`. The schema now also documents the `{"value":[]}` the server answers for a
  record page whose cursor is the subtree root. Which nodes a limited read holds is unchanged and
  now specified ([REST-224](spec/REST-api.md#rest-224--value-and-extent-of-a-json-resource-read),
  [#1634](https://github.com/sirixdb/sirix/issues/1634)).
