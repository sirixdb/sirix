---
section: Removed
---
- **The `POSTORDER` hash kind is gone** (breaking) — 1.0 has two node-hash kinds, `NONE` (the
  default) and `ROLLING`. `HashType.POSTORDER` no longer exists, and `HashType.fromString` refuses
  the name like any unknown one, with a message naming the rejected value and the two supported
  kinds. Every creation surface refuses an unsupported kind before it creates or changes anything,
  and never substitutes a default: the `hashType` option of `jn:store`/`jn:load` and `xn:store`/`xn:load`, the REST
  `hashType` parameter (400 naming the parameter, the value and the supported values, on `PUT
  /{database}/{resource}` and the multipart `POST /{database}`), the `sirix.hashType` and legacy
  `hashType` process properties, and the CLI `create` and `create-resource` commands. Resource
  settings that carry another kind are refused on read, naming `hashKind` and the value, and are
  left unchanged; 1.0 has no reader for them. The OpenAPI `hashType` enum is `[NONE, ROLLING]`.
  **Migration:** create the resource with `ROLLING` (or without hashes) and fill it by export and
  import
  ([CONF-111](spec/CONF-configuration.md#conf-111--supported-hash-kinds),
  [JAPI-113](spec/JAPI-java-api.md#japi-113--hash-kind-api-domain),
  [REST-216](spec/REST-api.md#rest-216--supported-hash-kind-creation-parameter)).
