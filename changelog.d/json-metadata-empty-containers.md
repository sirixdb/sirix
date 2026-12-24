---
section: Fixed
---
- **Every JSON resource read is valid JSON, and an empty object is `{}`.** With `withMetaData`, the
  empty object of an object member was written `[{}]`, and a `numberOfNodes` limit that fell right
  after the start of an object produced malformed JSON such as
  `{"metadata":{"nodeKey":1},"value":[{]}`. Both now read `{}`, over REST, on record pages and in the
  CLI, and the `openapi.yaml` no longer admits `[{}]`. It now documents the `{"value":[]}` the server
  answers for a record page whose cursor is the subtree root. Which nodes a limited read holds is unchanged
  and now specified
  ([REST-224](spec/REST-api.md#rest-224--value-and-extent-of-a-json-resource-read),
  [#1634](https://github.com/sirixdb/sirix/issues/1634),
  [#1615](https://github.com/sirixdb/sirix/issues/1615)).
