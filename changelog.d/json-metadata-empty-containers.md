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
- **A `maxLevel` or `maxChildren` above 32 bits limits nothing.** The two were cut to 32 bits, so
  `maxLevel=4294967297` answered as `maxLevel=1`. They now apply at their whole value, over REST and
  in the CLI (REST-224).
- **Pretty-printed metadata reads are indented by depth.** With `withMetaData` and `prettyPrint` each
  empty or cut-off container of an object member moved every later line two spaces to the right, so
  the answer grew with the square of the record count when each record had such a member: 4,000 records
  `{"a":{},"b":[]}` took 1.09 GB and now take 3.4 MB. A plain read with
  `prettyPrint` now writes an object that `numberOfNodes` emptied as `{}` instead of over three lines,
  and an empty member read by its `nodeId` over three lines like any other. White space only; the
  values are unchanged (REST-224).
