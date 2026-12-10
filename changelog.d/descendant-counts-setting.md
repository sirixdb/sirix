---
section: Added
---
- **Descendant counts are a resource setting of their own, on by default** (breaking, format) —
  resource settings carry a required boolean `descendantCounts`. With it, every container record
  (JSON objects and arrays, XML elements, the document root) and every path-summary node stores
  the exact number of records below it, whether or not the resource stores node hashes. Before,
  counts existed only on hashed resources, and `NONE` is the default hash kind. Counts are
  maintained on insertion, removal, move, replacement and copy, never on a value update, and
  every committed revision holds exact counts. `ROLLING` requires counts: `ROLLING` with
  `descendantCounts` false is refused before anything is created, naming both settings, and is
  never accepted by turning counts on. The value cannot change after creation, and settings
  without the member are refused on read: 1.0 has no reader for stores written before it.
  The setting is exposed, under that name and with that default and refusal, by
  `ResourceConfiguration.Builder.descendantCounts(boolean)` (read back with
  `hasDescendantCounts()`), the `BasicJsonDBStore` and `BasicXmlDBStore` builders, the
  `descendantCounts` option of `jn:store`/`jn:load` and `xn:store`/`xn:load` (the boolean `true()`
  or `false()`), the REST `descendantCounts` creation parameter (`true` or `false`, 400 otherwise),
  and `--descendant-counts true|false` on the CLI `create` and `create-resource` commands.
  On a resource created with `descendantCounts` false, a count read is refused, never answered
  with 0: `getDescendantCount()` throws `UnsupportedOperationException` naming the resource and
  the setting, `sdb:descendant-count` raises `sdb:SIRIXDBF0007`, and REST metadata omits
  `descendantCount`. The planner's size estimates use the stored counts wherever a resource has
  them and fall back to the node-key frontier where it has none
  ([CONF-110](spec/CONF-configuration.md#conf-110--descendant-count-setting),
  [FMT-501](spec/FMT-disk-format.md#fmt-501--descendant-count-field-of-container-records),
  [TXN-901](spec/TXN-transactions-durability.md#txn-901--descendant-count-definition-and-exactness),
  [JAPI-112](spec/JAPI-java-api.md#japi-112--descendant-count-option-and-honest-refusal),
  [REST-214](spec/REST-api.md#rest-214--descendant-count-creation-parameter)).

  On upgrade, a full-metadata read changes shape, because the field now follows the resource's
  setting instead of the node's hash. On the default settings — no node hashes, counts on — every
  container in a `withMetaData=true` response carries `descendantCount` where the response carried
  none before: the field used to be emitted only beside a nonzero node hash, and a resource without
  hashes has none. With `hashKind` ROLLING the field is gone from leaves: the wrapper metadata of a
  paginated read (`nextTopLevelNodes`, `startNodeKey`) carried `"descendantCount":0` for a leaf and
  now carries it on containers only, as the unbounded and the `maxLevel`/`maxChildren` reads already
  did. With `descendantCounts` false no read carries the field, at either hash kind
  ([REST-215](spec/REST-api.md#rest-215--descendant-counts-in-serialized-metadata),
  [docs/API_COMPATIBILITY.md](docs/API_COMPATIBILITY.md)).
