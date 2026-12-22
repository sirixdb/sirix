---
section: Changed
---
- **Turning node hashes on has one name, `hashType`** (breaking, Java API) —
  `ResourceConfiguration.Builder.hashKind(HashType)` is renamed to `hashType(HashType)`, without a
  deprecated alias. Replace the call; hashes stay off by default (`NONE`), the persisted settings
  member is still `hashKind`, and existing resources open as before. The `toString()` of
  `ResourceConfiguration` and of its builder now prints `hashType=` where it printed `HashKind=`.
  The CLI `create` and `create-resource` commands gain `--hash-type NONE|ROLLING`, which takes
  precedence over the `sirix.hashType` JVM property and refuses any other value before anything is
  created.
  The builder documentation and the CLI help state the default, NONE unless `sirix.hashType`
  names another type
  ([CONF-111](spec/CONF-configuration.md#conf-111--supported-hash-kinds),
  [JAPI-113](spec/JAPI-java-api.md#japi-113--hash-kind-api-domain)).
